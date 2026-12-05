package control

import (
	"context"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/internal/backoff"
	"github.com/fastabc/fastmesh/internal/node/pipeline"
	"google.golang.org/grpc"
)

// Run rotates through controllers after retryable stream failures. It returns
// on cancellation, missing addresses, a dial configuration error, a caller-selected
// terminal error, or an apply decision that requires local recovery.
func (c *Client) Run(ctx context.Context, addrs []string) error {
	if len(addrs) == 0 {
		return errors.New("control: no controller addresses")
	}
	retryBackoff := backoff.Jittered{Base: c.cfg.Backoff, Max: 30 * time.Second}
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.address = addrs[i%len(addrs)]
		err := c.connectAndStream(ctx, c.address)
		if c.cfg.ControlContact != nil {
			c.cfg.ControlContact(c.address, err)
		}
		var cfgErr *dialConfigError
		if errors.As(err, &cfgErr) {
			return cfgErr.Unwrap()
		}
		if errors.Is(err, pipeline.ErrRecoveryRequired) {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if c.contacted.Swap(false) {
			retryBackoff.Reset()
		}
		if err := retryBackoff.Wait(ctx); err != nil {
			return err
		}
	}
}

func (c *Client) connectAndStream(ctx context.Context, addr string) error {
	if c.cfg.Conn != nil {
		return c.Session(ctx, c.cfg.Conn)
	}
	opts, err := c.cfg.DialOptions(ctx)
	if err != nil {
		return &dialConfigError{err: err}
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return err
	}
	defer conn.Close()
	return c.Session(ctx, conn)
}

type dialConfigError struct {
	err error
}

func (e *dialConfigError) Error() string { return e.err.Error() }

func (e *dialConfigError) Unwrap() error { return e.err }
