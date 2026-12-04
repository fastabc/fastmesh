// managed-enrollment demonstrates zero-preprovisioned node onboarding and full
// credential lifecycle using only fastmesh's public APIs:
//   - spiffe.X509Issuer + controller.WithEnrollment + EnrollmentHandler (HTTPS)
//   - CreateEnrollmentToken + node.Enroll (CSR signing & local key generation)
//   - Offline reload via node.Enroll(StateDir-only)
//   - Certificate rotation via node.RenewEnrollment (no token required)
//   - Real-time revocation via RevokeNode + policy update draining live traffic
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const trustDomain = "example.test"

type staticSource struct{ svid spiffe.SVID }

func (s staticSource) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	workDir, err := os.MkdirTemp("", "fastmesh-managed-enrollment-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(workDir)

	// 1. Create an ephemeral mesh CA and spiffe.X509Issuer.
	caCert, caKey, err := newCA()
	if err != nil {
		return err
	}
	issuer := spiffe.X509Issuer{
		Chain: []*x509.Certificate{caCert},
		Key:   caKey,
		TTL:   30 * time.Minute,
	}

	controlID := spiffeid.RequireFromString("spiffe://" + trustDomain + "/controller")
	echoID := spiffeid.RequireFromString("spiffe://" + trustDomain + "/workload/echo")
	workerID := spiffeid.RequireFromString("spiffe://" + trustDomain + "/workload/worker")

	ctrlSource, err := issueControllerIdentity(ctx, issuer, controlID)
	if err != nil {
		return err
	}

	// 2. Start the Controller with managed enrollment enabled.
	meshLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	backing := memory.New()
	ctrl, err := controller.New(controller.Config{
		ID:                "managed-enrollment-controller",
		Objects:           backing,
		Leases:            backing,
		Identity:          ctrlSource,
		TrustDomain:       trustDomain,
		ControllerAddrs:   []string{meshLis.Addr().String()},
		EndpointTTL:       5 * time.Second,
		PlanValidity:      30 * time.Second,
		ReconcileInterval: 50 * time.Millisecond,
	}, controller.WithEnrollment(controller.EnrollmentConfig{Issuer: issuer}))
	if err != nil {
		_ = meshLis.Close()
		return err
	}

	serveCtx, stopCtrl := context.WithCancel(ctx)
	ctrlDone := make(chan error, 1)
	go func() { ctrlDone <- ctrl.Serve(serveCtx, meshLis) }()
	defer func() {
		stopCtrl()
		<-ctrlDone
	}()
	for !ctrl.Active() {
		select {
		case err := <-ctrlDone:
			return err
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}

	// 3. Mount EnrollmentHandler on a host HTTPS server (RequestClientCert enables mTLS renewal).
	enrollURL, serverRoots, stopHTTPS, err := startEnrollmentHTTPS(ctrl.EnrollmentHandler())
	if err != nil {
		return err
	}
	defer stopHTTPS()
	fmt.Printf("controller-ready mesh=%s enroll=%s\n", meshLis.Addr(), enrollURL)

	// 4. Publish topology allowing worker -> echo TCP traffic.
	if err := ctrl.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{{
			Name:      "echo",
			Ports:     []model.ServicePort{{Name: "tcp", Number: 9000, Protocol: model.ProtocolTCP}},
			Providers: []string{echoID.String()},
			Allow: []controller.AllowRule{{
				Name: "worker-echo",
				From: workerID.String(),
				Port: "tcp",
			}},
		}},
	}); err != nil {
		return err
	}

	// 5. Mint single-use managed enrollment tokens and enroll both nodes via node.Enroll.
	echoToken, err := ctrl.CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest{
		Tenant:     model.DefaultTenant,
		NodeName:   "echo-1",
		WorkloadID: echoID.String(),
	})
	if err != nil {
		return err
	}
	workerToken, err := ctrl.CreateEnrollmentToken(ctx, controller.EnrollmentTokenRequest{
		Tenant:     model.DefaultTenant,
		NodeName:   "worker-1",
		WorkloadID: workerID.String(),
	})
	if err != nil {
		return err
	}

	echoStateDir := filepath.Join(workDir, "echo-state")
	workerStateDir := filepath.Join(workDir, "worker-state")

	// Start the echo provider in a single call using node.OpenEnrolled with
	// automatic background SVID renewal enabled via node.WithAutoRenew.
	echoNode, err := node.OpenEnrolled(ctx, node.EnrollmentOptions{
		URL:         enrollURL,
		Token:       echoToken.Raw,
		StateDir:    echoStateDir,
		ServerRoots: serverRoots,
	},
		node.WithTimeouts(2*time.Second, 2*time.Second, time.Second),
		node.WithAutoRenew(node.AutoRenewConfig{}),
	)
	if err != nil {
		return fmt.Errorf("open enrolled echo: %w", err)
	}
	defer echoNode.Close()

	workerCfg, err := node.Enroll(ctx, node.EnrollmentOptions{
		URL:         enrollURL,
		Token:       workerToken.Raw,
		StateDir:    workerStateDir,
		ServerRoots: serverRoots,
		Labels:      map[string]string{"role": "worker"},
	})
	if err != nil {
		return fmt.Errorf("enroll worker: %w", err)
	}
	initialSVID, err := workerCfg.Identity.GetSVID(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("joined workload=%s\n", initialSVID.ID)

	// 6. Reload worker configuration offline using only StateDir (no URL, no token).
	reloadedCfg, err := node.Enroll(ctx, node.EnrollmentOptions{StateDir: workerStateDir})
	if err != nil {
		return fmt.Errorf("offline reload: %w", err)
	}
	reloadedSVID, err := reloadedCfg.Identity.GetSVID(ctx)
	if err != nil {
		return err
	}
	if !bytes.Equal(reloadedSVID.CertChain[0], initialSVID.CertChain[0]) {
		return errors.New("offline reload returned different certificate")
	}
	fmt.Printf("reloaded-offline workload=%s\n", reloadedSVID.ID)

	// 7. Start worker node and establish a live mTLS TCP connection.
	reloadedCfg.ConnectTimeout = 2 * time.Second
	reloadedCfg.DialTimeout = 2 * time.Second
	reloadedCfg.DrainTimeout = time.Second
	workerNode, err := node.New(reloadedCfg)
	if err != nil {
		return err
	}
	defer workerNode.Close()
	if err := workerNode.Start(ctx); err != nil {
		return err
	}

	ref := node.ServiceRef{Service: "echo", Port: "tcp"}
	lis, err := echoNode.Listen(ctx, ref)
	if err != nil {
		return err
	}
	defer lis.Close()
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()

	if err := workerNode.WaitService(ctx, ref); err != nil {
		return err
	}
	conn, err := workerNode.Dial(ctx, ref)
	if err != nil {
		return err
	}
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return err
	}
	if _, err := conn.Write([]byte("ping\n")); err != nil {
		return err
	}
	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return err
	}
	fmt.Printf("connected reply=%s\n", strings.TrimSpace(reply))

	// 8. Renew worker SVID using mTLS client authentication (no enrollment token).
	if err := node.RenewEnrollment(ctx, node.EnrollmentOptions{
		URL:         enrollURL,
		StateDir:    workerStateDir,
		ServerRoots: serverRoots,
	}); err != nil {
		return fmt.Errorf("renew enrollment: %w", err)
	}
	renewedSVID, err := reloadedCfg.Identity.GetSVID(ctx)
	if err != nil {
		return err
	}
	if bytes.Equal(renewedSVID.CertChain[0], initialSVID.CertChain[0]) {
		return errors.New("renewal did not rotate certificate")
	}
	fmt.Printf("renewed workload=%s\n", renewedSVID.ID)

	// 9. Revoke the worker node and remove its authorization policy; verify active
	//    connection disconnects immediately and subsequent renewals are rejected.
	workerNodeID := workerNode.Status().NodeID
	if err := ctrl.RevokeNode(ctx, workerNodeID); err != nil {
		return fmt.Errorf("revoke node: %w", err)
	}
	if err := ctrl.Apply(ctx, controller.MeshSpec{
		Services: []controller.ServiceSpec{{
			Name:      "echo",
			Ports:     []model.ServicePort{{Name: "tcp", Number: 9000, Protocol: model.ProtocolTCP}},
			Providers: []string{echoID.String()},
		}},
	}); err != nil {
		return fmt.Errorf("revoke authorization policy: %w", err)
	}

	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return err
	}
	var buf [1]byte
	if _, err := conn.Read(buf[:]); err == nil {
		return errors.New("established connection stayed open after revocation")
	}
	if err := node.RenewEnrollment(ctx, node.EnrollmentOptions{
		URL:         enrollURL,
		StateDir:    workerStateDir,
		ServerRoots: serverRoots,
	}); err == nil || !strings.Contains(err.Error(), "403") {
		return fmt.Errorf("expected 403 renewal rejection after RevokeNode, got %v", err)
	}
	fmt.Printf("revoked-disconnected node_id=%s\n", workerNodeID)
	return nil
}

func newCA() (*x509.Certificate, ed25519.PrivateKey, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	return cert, key, nil
}

func issueControllerIdentity(ctx context.Context, issuer spiffe.X509Issuer, id spiffeid.ID) (spiffe.Source, error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	chain, err := issuer.IssueSVID(ctx, id, pub)
	if err != nil {
		return nil, err
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		return nil, err
	}
	return staticSource{svid: spiffe.SVID{
		ID:        id,
		NotBefore: leaf.NotBefore,
		NotAfter:  leaf.NotAfter,
		CertChain: chain,
		Bundle:    [][]byte{issuer.Chain[0].Raw},
		Key:       key,
	}}, nil
}

func startEnrollmentHTTPS(handler http.Handler) (string, *x509.CertPool, func(), error) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", nil, nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(100),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		return "", nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return "", nil, nil, err
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)

	rawLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, nil, err
	}
	tlsLis := tls.NewListener(rawLis, &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ClientAuth:   tls.RequestClientCert,
	})
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 3 * time.Second}
	go func() { _ = srv.Serve(tlsLis) }()

	endpoint := (&url.URL{Scheme: "https", Host: rawLis.Addr().String(), Path: "/enroll"}).String()
	stop := func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}
	return endpoint, roots, stop, nil
}
