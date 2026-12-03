package discovery

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	dv "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/model"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
)

type coalesceStream struct {
	grpc.ServerStream
	ctx       context.Context
	requests  chan *dv.DiscoveryRequest
	responses chan *dv.DiscoveryResponse
}

func (s *coalesceStream) Context() context.Context { return s.ctx }
func (s *coalesceStream) Recv() (*dv.DiscoveryRequest, error) {
	select {
	case req := <-s.requests:
		return req, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}
func (s *coalesceStream) Send(resp *dv.DiscoveryResponse) error {
	select {
	case s.responses <- resp:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func TestContinuousChangesReachStreamsAndPreservePendingAck(t *testing.T) {
	for _, nack := range []bool{false, true} {
		t.Run(fmt.Sprintf("full/nack=%v", nack), func(t *testing.T) {
			checkCoalesceStream(t, &dv.DiscoveryRequest{Node: &dv.Node{Id: "n"}}, func(r *dv.DiscoveryResponse) *dv.DiscoveryRequest {
				ack := &dv.DiscoveryRequest{ResponseNonce: r.Nonce, VersionInfo: r.VersionInfo}
				if nack {
					ack.ErrorDetail = &rpcstatus.Status{Message: "rejected"}
				}
				return ack
			})
		})
	}
}

func checkCoalesceStream(t *testing.T, first *dv.DiscoveryRequest, ack func(*dv.DiscoveryResponse) *dv.DiscoveryRequest) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream := &coalesceStream{ctx: ctx, requests: make(chan *dv.DiscoveryRequest, 2), responses: make(chan *dv.DiscoveryResponse, 8)}
		changes := make(chan struct{}, 1)
		var revision atomic.Int64
		s := New(Config{HeartbeatInterval: time.Hour, CoalesceWindow: 50 * time.Millisecond,
			Authorize: func(context.Context, string, string) (Session, error) {
				return Session{Identity: model.NodeIdentity{Tenant: "default", NodeID: "n"}, Node: &dv.Node{Id: "n"}}, nil
			},
			Watch: func(context.Context, Session, string) (<-chan struct{}, error) { return changes, nil },
			Builder: BuilderFunc(func(context.Context, BuildRequest) (Artifact, error) {
				return Artifact{Revision: fmt.Sprint(revision.Load())}, nil
			}),
		})
		stream.requests <- first
		done := make(chan error, 1)
		go func() { done <- s.runFullSession(stream) }()
		initial := <-stream.responses
		stream.requests <- ack(initial)
		go func() {
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
					revision.Add(1)
					select {
					case changes <- struct{}{}:
					case <-ctx.Done():
						return
					}
				}
			}
		}()
		time.Sleep(70 * time.Millisecond)
		synctest.Wait()
		var next *dv.DiscoveryResponse
		select {
		case next = <-stream.responses:
		default:
			t.Fatal("continuous churn postponed first window")
		}
		// Multiple subsequent windows become dirty while this response is pending.
		time.Sleep(120 * time.Millisecond)
		synctest.Wait()
		select {
		case <-stream.responses:
			t.Fatal("sent past pending ACK")
		default:
		}
		stream.requests <- ack(next)
		synctest.Wait()
		select {
		case <-stream.responses:
		default:
			t.Fatal("dirty revision not sent after ACK/NACK")
		}
		cancel()
		<-done
	})
}
