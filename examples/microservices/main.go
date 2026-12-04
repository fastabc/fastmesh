// microservices demonstrates a three-process multi-protocol mesh (HTTP + gRPC)
// using only fastmesh's public APIs: controller, backend, and gateway.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"github.com/fastabc/fastmesh/store/file"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func main() {
	role := flag.String("role", "gateway", "setup, controller, backend or gateway")
	dir := flag.String("state", "microservices-state", "setup output root; otherwise this process deployment directory")
	address := flag.String("controller", "127.0.0.1:19190", "controller listen/dial address")
	listen := flag.String("listen", "127.0.0.1:0", "backend mesh listen address")
	advertise := flag.String("advertise", "", "backend reachable IP:port (empty uses listener)")
	mode := flag.String("mode", "all", "gateway mode: all, http, or grpc")
	requestPath := flag.String("path", "/pay/order-1", "gateway HTTP request path")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, *role, *dir, *address, *listen, *advertise, *mode, *requestPath); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, role, dir, address, listen, advertise, mode, requestPath string) error {
	if role == "setup" {
		return setup(dir)
	}
	source := fileIdentity{dir: dir, role: role}
	if role == "controller" {
		return runController(ctx, dir, address, source)
	}
	if role != "backend" && role != "gateway" {
		return errors.New("role must be setup, controller, backend or gateway")
	}

	opts := []node.Option{
		node.WithController(address, id("controller").String()),
		node.WithRegistrationTokenFile(filepath.Join(dir, "join-token")),
		node.WithStateDir(filepath.Join(dir, "state")),
		node.WithTimeouts(2*time.Second, 2*time.Second, time.Second),
	}
	if role == "backend" {
		opts = append(opts, node.WithListenAddr(listen), node.WithAdvertiseAddr(advertise))
	}
	n, err := node.Open(ctx, source, opts...)
	if err != nil {
		return err
	}
	defer n.Close()

	httpRef := node.ServiceRef{Service: "payments", Port: "http"}
	grpcRef := node.ServiceRef{Service: "payments", Port: "grpc"}

	if role == "backend" {
		httpLis, err := n.ServeHTTP(ctx, httpRef, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "paid\n")
		}))
		if err != nil {
			return err
		}
		defer httpLis.Close()

		grpcServer, grpcLis, err := n.ServeGRPC(ctx, grpcRef, func(s *grpc.Server) {
			healthpb.RegisterHealthServer(s, health.NewServer())
		})
		if err != nil {
			return err
		}
		defer grpcLis.Close()
		defer grpcServer.Stop()

		fmt.Println("backend-ready")
		<-ctx.Done()
		return nil
	}

	return runGateway(ctx, n, httpRef, grpcRef, mode, requestPath)
}

func runController(ctx context.Context, dir, address string, source fileIdentity) error {
	backing, err := file.Open(filepath.Join(dir, "controller-store.json"))
	if err != nil {
		return err
	}
	defer backing.Close()

	c, err := controller.New(controller.Config{
		ID:          "microservices-controller",
		Objects:     backing,
		Leases:      backing,
		Identity:    source,
		TrustDomain: domain,
	})
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- c.Serve(ctx, listener) }()
	for !c.Active() {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			return nil
		case <-time.After(time.Millisecond):
		}
	}

	if err := c.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{{
			Name:       "payments",
			RequiresL7: true,
			Ports: []model.ServicePort{
				{Name: "http", Number: 8443, Protocol: model.ProtocolHTTP},
				{Name: "grpc", Number: 9443, Protocol: model.ProtocolGRPC},
			},
			Providers: []string{id("backend").String()},
			Allow: []controller.AllowRule{
				{
					Name:       "gateway-http-pay",
					From:       id("gateway").String(),
					Port:       "http",
					Method:     http.MethodGet,
					PathPrefix: "/pay",
				},
				{
					Name:   "gateway-grpc-health-check",
					From:   id("gateway").String(),
					Port:   "grpc",
					Method: http.MethodPost,
					Path:   healthpb.Health_Check_FullMethodName,
				},
			},
		}},
	}); err != nil {
		return err
	}

	token, err := c.CreateRegistrationToken(ctx, enrollment.CreateRequest{Tenant: model.DefaultTenant, TTL: time.Hour})
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "join-token"), []byte(token.Raw), 0600); err != nil {
		return err
	}
	fmt.Println("controller-ready")
	return <-done
}

func runGateway(ctx context.Context, n *node.Node, httpRef, grpcRef node.ServiceRef, mode, requestPath string) error {
	requestCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if mode != "all" && mode != "http" && mode != "grpc" {
		return errors.New("mode must be all, http, or grpc")
	}
	if mode == "all" || mode == "http" {
		if err := callHTTP(requestCtx, n, httpRef, requestPath); err != nil {
			return err
		}
	}
	if mode == "all" || mode == "grpc" {
		if err := callGRPC(requestCtx, n, grpcRef); err != nil {
			return err
		}
	}
	return nil
}

func callHTTP(ctx context.Context, n *node.Node, ref node.ServiceRef, requestPath string) error {
	if err := n.WaitService(ctx, ref); err != nil {
		return err
	}
	client := n.HTTPClient(ref, node.WithHTTPVersion(node.HTTP1))
	defer client.CloseIdleConnections()

	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://payments"+requestPath, nil)
		if err != nil {
			return err
		}
		resp, err := client.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				return readErr
			}
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("payments status: %d", resp.StatusCode)
			}
			fmt.Printf("http: %s\n", strings.TrimSpace(string(body)))
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func callGRPC(ctx context.Context, n *node.Node, ref node.ServiceRef) error {
	if err := n.WaitService(ctx, ref); err != nil {
		return err
	}
	conn, err := grpc.NewClient("passthrough:///payments", n.GRPCDialOptions(ref)...)
	if err != nil {
		return err
	}
	defer conn.Close()

	client := healthpb.NewHealthClient(conn)
	for {
		resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
		if err == nil {
			fmt.Println("grpc-health:", resp.Status)
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}

	stream, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.PermissionDenied {
		return fmt.Errorf("expected Watch denial, got %v", err)
	}
	fmt.Println("grpc-watch:", status.Code(err))
	return nil
}
