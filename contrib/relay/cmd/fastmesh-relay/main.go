// Command fastmesh-relay runs a standalone stateless HTTP/2 SPIFFE mTLS blind
// relay for cross-NAT and cross-cell FastMesh workloads.
package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/fastabc/fastmesh/contrib/relay"
	"github.com/fastabc/fastmesh/identity/spiffe/workloadapi"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func main() {
	var (
		listenAddr   = flag.String("listen", ":443", "TCP listen address for H2 mTLS relay")
		trustDomain  = flag.String("trust-domain", "", "SPIFFE trust domain (required)")
		socketPath   = flag.String("spiffe-socket", "", "SPIFFE Workload API socket path (defaults to SPIFFE_ENDPOINT_SOCKET)")
		drainTimeout = flag.Duration("drain-timeout", 15*time.Second, "Graceful GOAWAY drain timeout")
	)
	flag.Parse()

	if *trustDomain == "" {
		slog.Error("fastmesh-relay: --trust-domain is required")
		os.Exit(2)
	}
	td, err := spiffeid.TrustDomainFromString(*trustDomain)
	if err != nil {
		slog.Error("fastmesh-relay: invalid --trust-domain", "error", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	src := &workloadapi.SPIRESource{
		Addr:        *socketPath,
		TrustDomain: td,
	}
	if err := src.Start(ctx); err != nil {
		slog.Error("fastmesh-relay: failed to initialize workload API identity", "error", err)
		os.Exit(1)
	}
	defer src.Close()

	srv, err := relay.NewServer(relay.ServerConfig{
		Identity:     src,
		TrustDomain:  *trustDomain,
		DrainTimeout: *drainTimeout,
	})
	if err != nil {
		slog.Error("fastmesh-relay: failed to create server", "error", err)
		os.Exit(1)
	}

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		slog.Error("fastmesh-relay: listen failed", "addr", *listenAddr, "error", err)
		os.Exit(1)
	}
	slog.Info("fastmesh-relay: listening", "addr", ln.Addr().String(), "trust_domain", *trustDomain)
	if err := srv.Serve(ctx, ln); err != nil {
		slog.Error("fastmesh-relay: serve exited with error", "error", err)
		os.Exit(1)
	}
}
