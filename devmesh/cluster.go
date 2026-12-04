// Package devmesh provides a one-line in-memory FastMesh cluster for local
// development and integration tests, with automatic ephemeral SPIFFE CA,
// controller startup, join token issuance, and node lifecycle management.
package devmesh

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/node"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const DefaultTrustDomain = "devmesh.local"

// TB is the minimal testing.TB subset required by NewCluster, avoiding a
// dependency on the testing package in non-test binaries.
type TB interface {
	Helper()
	TempDir() string
	Fatalf(format string, args ...any)
	Cleanup(func())
}

type staticSource struct {
	svid spiffe.SVID
}

func (s staticSource) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

// Cluster owns an in-memory controller, ephemeral SPIFFE CA, and any nodes
// opened through it.
type Cluster struct {
	TrustDomain  string
	Controller   *controller.Controller
	ControllerID spiffeid.ID
	Addr         string

	caCert     *x509.Certificate
	caKey      ed25519.PrivateKey
	nextSerial atomic.Int64
	cancel     context.CancelFunc
	serveDone  chan error
	rootDir    string
	ownRootDir bool

	mu     sync.Mutex
	nodes  []*node.Node
	closed bool
}

// Option customizes an in-memory devmesh Cluster.
type Option func(*startConfig)

type startConfig struct {
	controllerObserver controller.Observer
}

// WithControllerObserver attaches a controller.Observer to the in-memory
// cluster's Controller.
func WithControllerObserver(obs controller.Observer) Option {
	return func(cfg *startConfig) {
		cfg.controllerObserver = obs
	}
}

// NewCluster starts an in-memory Cluster bound to tb and registers automatic
// cleanup on test completion.
func NewCluster(tb TB, opts ...Option) *Cluster {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := start(ctx, tb.TempDir(), false, opts...)
	if err != nil {
		tb.Fatalf("devmesh.NewCluster: %v", err)
	}
	tb.Cleanup(func() { _ = c.Close() })
	return c
}

// Start launches a standalone in-memory Cluster for local development tools.
// Call Close to stop the controller and clean up temporary state directories.
func Start(ctx context.Context, opts ...Option) (*Cluster, error) {
	dir, err := os.MkdirTemp("", "fastmesh-devmesh-*")
	if err != nil {
		return nil, err
	}
	c, err := start(ctx, dir, true, opts...)
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	return c, nil
}

func start(ctx context.Context, rootDir string, ownRootDir bool, opts ...Option) (*Cluster, error) {
	var cfg startConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	pub, caKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, pub, caKey)
	if err != nil {
		return nil, err
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, err
	}

	c := &Cluster{
		TrustDomain: DefaultTrustDomain,
		caCert:      caCert,
		caKey:       caKey,
		rootDir:     rootDir,
		ownRootDir:  ownRootDir,
	}
	c.nextSerial.Store(1)

	ctrlSource, err := c.issue("controller", "main")
	if err != nil {
		return nil, err
	}
	c.ControllerID = ctrlSource.svid.ID

	backing := memory.New()
	ctrl, err := controller.New(controller.Config{
		ID:                "devmesh-controller",
		Objects:           backing,
		Leases:            backing,
		Identity:          ctrlSource,
		TrustDomain:       c.TrustDomain,
		EndpointTTL:       5 * time.Second,
		PlanValidity:      30 * time.Second,
		ReconcileInterval: 50 * time.Millisecond,
		Observer:          cfg.controllerObserver,
	})
	if err != nil {
		return nil, err
	}
	c.Controller = ctrl

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	c.Addr = lis.Addr().String()

	serveCtx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.serveDone = make(chan error, 1)
	go func() { c.serveDone <- ctrl.Serve(serveCtx, lis) }()

	for !ctrl.Active() {
		select {
		case err := <-c.serveDone:
			return nil, fmt.Errorf("devmesh: controller exited early: %w", err)
		case <-ctx.Done():
			_ = c.Close()
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return c, nil
}

// WorkloadID returns the SPIFFE ID assigned to a named workload in this cluster.
func (c *Cluster) WorkloadID(name string) spiffeid.ID {
	td := spiffeid.RequireTrustDomainFromString(c.TrustDomain)
	id, err := spiffeid.FromSegments(td, workloadSegments(name)...)
	if err != nil {
		panic(err)
	}
	return id
}

// Identity issues a fresh SPIFFE SVID Source for the named workload.
func (c *Cluster) Identity(name string) (spiffe.Source, error) {
	return c.issue(workloadSegments(name)...)
}

// Apply reconciles a declarative MeshSpec against the cluster's controller.
func (c *Cluster) Apply(ctx context.Context, spec controller.MeshSpec) error {
	return c.Controller.Apply(ctx, spec)
}

// OpenNode issues an identity and join token for workloadName, starts a ready
// Node with an isolated temporary state directory, and tracks it for Close.
func (c *Cluster) OpenNode(ctx context.Context, workloadName string, opts ...node.Option) (*node.Node, error) {
	src, err := c.Identity(workloadName)
	if err != nil {
		return nil, err
	}
	probe := node.Config{Tenant: model.DefaultTenant}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(&probe); err != nil {
			return nil, err
		}
	}
	tenant := probe.Tenant
	if tenant == "" {
		tenant = model.DefaultTenant
	}
	token, err := c.Controller.CreateRegistrationToken(ctx, enrollment.CreateRequest{
		Tenant: tenant,
		TTL:    time.Hour,
	})
	if err != nil {
		return nil, err
	}
	stateDir, err := os.MkdirTemp(c.rootDir, sanitizeDirPrefix(workloadName)+"-*")
	if err != nil {
		return nil, err
	}
	baseOpts := []node.Option{
		node.WithController(c.Addr, c.ControllerID.String()),
		node.WithStateDir(stateDir),
		node.WithRegistrationToken(token.Raw),
		node.WithTimeouts(2*time.Second, 2*time.Second, 2*time.Second),
	}
	n, err := node.Open(ctx, src, append(baseOpts, opts...)...)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		_ = n.Close()
		return nil, errors.New("devmesh: cluster closed")
	}
	c.nodes = append(c.nodes, n)
	c.mu.Unlock()
	return n, nil
}

// Close shuts down all opened nodes, stops the controller, and removes owned
// temporary directories.
func (c *Cluster) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	nodes := append([]*node.Node(nil), c.nodes...)
	c.nodes = nil
	c.mu.Unlock()

	var errs []error
	for i := len(nodes) - 1; i >= 0; i-- {
		if err := nodes[i].Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if c.cancel != nil {
		c.cancel()
	}
	if c.serveDone != nil {
		if err := <-c.serveDone; err != nil {
			errs = append(errs, err)
		}
	}
	if c.ownRootDir && c.rootDir != "" {
		if err := os.RemoveAll(c.rootDir); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func workloadSegments(name string) []string {
	trimmed := strings.Trim(name, "/")
	if trimmed == "" {
		return []string{"workload", ""}
	}
	return append([]string{"workload"}, strings.Split(trimmed, "/")...)
}

func sanitizeDirPrefix(name string) string {
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		ch := name[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('_')
		}
	}
	s := strings.Trim(b.String(), ".")
	if s == "" {
		return "workload"
	}
	return s
}

func (c *Cluster) issue(segments ...string) (staticSource, error) {
	pub, leafKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return staticSource{}, err
	}
	td, err := spiffeid.TrustDomainFromString(c.TrustDomain)
	if err != nil {
		return staticSource{}, err
	}
	id, err := spiffeid.FromSegments(td, segments...)
	if err != nil {
		return staticSource{}, err
	}
	uri := id.URL()
	serial := c.nextSerial.Add(1)
	leaf := &x509.Certificate{
		SerialNumber: big.NewInt(serial),
		NotBefore:    c.caCert.NotBefore,
		NotAfter:     c.caCert.NotAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		URIs:         []*url.URL{uri},
	}
	der, err := x509.CreateCertificate(rand.Reader, leaf, c.caCert, pub, c.caKey)
	if err != nil {
		return staticSource{}, err
	}
	return staticSource{
		svid: spiffe.SVID{
			ID:        id,
			NotBefore: leaf.NotBefore,
			NotAfter:  leaf.NotAfter,
			CertChain: [][]byte{der},
			Bundle:    [][]byte{c.caCert.Raw},
			Key:       leafKey,
		},
	}, nil
}
