package dataplane

import (
	"errors"
	"net"
	"sync"
)

// compositeListener multiplexes connections from multiple underlying listeners
// (for example direct TCP + relay slot) into a single net.Listener so all
// inbound streams share the same SPIFFE mTLS handshake and authorization loop.
type compositeListener struct {
	listeners []net.Listener
	addr      net.Addr
	acceptCh  chan net.Conn
	errCh     chan error
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func newCompositeListener(listeners ...net.Listener) *compositeListener {
	cl := &compositeListener{
		listeners: listeners,
		addr:      listeners[0].Addr(),
		acceptCh:  make(chan net.Conn, MaxPendingHandshakes),
		errCh:     make(chan error, len(listeners)),
		done:      make(chan struct{}),
	}
	for _, ln := range listeners {
		cl.wg.Add(1)
		go func(l net.Listener) {
			defer cl.wg.Done()
			for {
				c, err := l.Accept()
				if err != nil {
					select {
					case cl.errCh <- err:
					default:
					}
					return
				}
				select {
				case cl.acceptCh <- c:
				case <-cl.done:
					_ = c.Close()
					return
				}
			}
		}(ln)
	}
	return cl
}

func (cl *compositeListener) Accept() (net.Conn, error) {
	select {
	case c := <-cl.acceptCh:
		return c, nil
	case <-cl.done:
		return nil, net.ErrClosed
	}
}

func (cl *compositeListener) Close() error {
	var errs []error
	cl.closeOnce.Do(func() {
		close(cl.done)
		for _, ln := range cl.listeners {
			if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				errs = append(errs, err)
			}
		}
		cl.wg.Wait()
		for {
			select {
			case c := <-cl.acceptCh:
				_ = c.Close()
			default:
				return
			}
		}
	})
	return errors.Join(errs...)
}

func (cl *compositeListener) Addr() net.Addr { return cl.addr }
