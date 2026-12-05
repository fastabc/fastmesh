package control

import (
	"context"
	"sync/atomic"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"google.golang.org/grpc"
)

// PlanReceiver verifies and applies full signed discovery responses for one TypeURL.
type PlanReceiver interface {
	CurrentTopologyHash() string
	AcceptFull(ctx context.Context, resp *discoveryv1.DiscoveryResponse) error
}

type Config struct {
	TypeURL        string
	Receiver       PlanReceiver
	Node           func() *discoveryv1.Node
	DialOptions    func(context.Context) ([]grpc.DialOption, error)
	// Conn optionally supplies an existing shared ControlConn instead of
	// dialing a new gRPC client connection per stream.
	Conn           grpc.ClientConnInterface
	Backoff        time.Duration
	ControlContact func(string, error)
	AfterApply     func(context.Context, string, *discoveryv1.Node, error) error
}

type Client struct {
	cfg       Config
	contacted atomic.Bool
	address   string
}

func New(cfg Config) *Client {
	if cfg.Backoff <= 0 {
		cfg.Backoff = 500 * time.Millisecond
	}
	return &Client{cfg: cfg}
}

func (c *Client) currentTopologyHash() string {
	if c.cfg.Receiver == nil {
		return ""
	}
	return c.cfg.Receiver.CurrentTopologyHash()
}

func (c *Client) responseType(typeURL string) string {
	if typeURL == "" {
		return c.cfg.TypeURL
	}
	return typeURL
}
