package relay

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type staticSource struct{ svid spiffe.SVID }

func (s staticSource) GetSVID(context.Context) (spiffe.SVID, error) { return s.svid, nil }

type limitQuotaHook struct {
	limit    int64
	consumed atomic.Int64
}

func (q *limitQuotaHook) ConsumeBytes(_ context.Context, _, _ spiffeid.ID, n int64) error {
	if q.consumed.Add(n) > q.limit {
		return errors.New("quota exceeded")
	}
	return nil
}

func TestParseRelayTargetAndCopyHalfDuplexQuota(t *testing.T) {
	owner, slot, addrs, err := ParseRelayTarget("relay://payments/http/inst-1?owner=spiffe%3A%2F%2Fexample.org%2Fapi&relay=gw1%3A443&relay=gw2%3A443")
	if err != nil {
		t.Fatalf("ParseRelayTarget = %v", err)
	}
	if owner != "spiffe://example.org/api" || slot != "payments/http/inst-1" || len(addrs) != 2 {
		t.Fatalf("unexpected parsed target: owner=%q slot=%q addrs=%v", owner, slot, addrs)
	}

	consumer := spiffeid.RequireFromString("spiffe://example.org/consumer")
	provider := spiffeid.RequireFromString("spiffe://example.org/provider")
	quota := &limitQuotaHook{limit: 10}
	var dst bytes.Buffer

	// Under quota succeeds.
	n, err := copyHalfDuplex(context.Background(), &dst, nil, bytes.NewReader([]byte("hello")), consumer, provider, quota)
	if err != nil || n != 5 || dst.String() != "hello" {
		t.Fatalf("copyHalfDuplex under quota = (%d, %v, %q)", n, err, dst.String())
	}

	// Exceeding quota terminates immediately.
	_, err = copyHalfDuplex(context.Background(), &dst, nil, bytes.NewReader([]byte("0123456789")), consumer, provider, quota)
	if err == nil {
		t.Fatal("expected quota exceeded error")
	}
}

func TestServerRejectsUnauthenticatedAndDraining(t *testing.T) {
	srv, err := NewServer(ServerConfig{
		Identity:    staticSource{},
		TrustDomain: "example.org",
	})
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	// Unauthenticated request (no TLS) must return 401.
	req := httptest.NewRequest(http.MethodPost, PathListen, io.NopCloser(bytes.NewReader(nil)))
	req.Header.Set(HeaderSlot, "payments/http/inst-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /listen status = %d, want 401", rec.Code)
	}

	// Shutdown marks draining cleanly.
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown = %v", err)
	}
}

func TestRelayConnReadDeadlineInterruptsBlockedRead(t *testing.T) {
	pr, pw := io.Pipe()
	defer pw.Close()
	_, wPipe := io.Pipe()
	_, cancel := context.WithCancel(context.Background())
	conn := newRelayConn(pr, wPipe, cancel, relayAddrVal("local"), relayAddrVal("remote"))
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	started := time.Now()
	buf := make([]byte, 16)
	_, err := conn.Read(buf)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read err = %v, want os.ErrDeadlineExceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("Read deadline took too long: %v", elapsed)
	}
}

func TestRelayHealthOrderingAndDrainingCooldown(t *testing.T) {
	tr, err := NewTransport(TransportConfig{
		Identity:    staticSource{},
		TrustDomain: "example.org",
		RelayAddrs:  []string{"r1:443", "r2:443", "r3:443"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()

	tr.healthFor("r1:443").recordSuccess(50 * time.Millisecond)
	tr.healthFor("r2:443").recordSuccess(10 * time.Millisecond)
	tr.healthFor("r3:443").recordFailure(true)

	ordered := tr.orderedRelayAddrs([]string{"r1:443", "r2:443", "r3:443"})
	if len(ordered) != 3 || ordered[0] != "r2:443" || ordered[2] != "r3:443" {
		t.Fatalf("unexpected relay ordering: %v", ordered)
	}
}
