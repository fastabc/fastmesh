package snapshot

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

type staticSource struct {
	svid spiffe.SVID
}

func (s staticSource) GetSVID(context.Context) (spiffe.SVID, error) {
	return s.svid, nil
}

func TestSignPayloadChecksNotBeforeAndNotAfter(t *testing.T) {
	t.Parallel()

	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	src := staticSource{
		svid: spiffe.SVID{
			ID:        spiffeid.RequireFromString("spiffe://example.org/controller/a"),
			NotBefore: base,
			NotAfter:  base.Add(time.Hour),
			CertChain: [][]byte{{1, 2, 3}},
			Key:       key,
		},
	}

	if _, err := SignPayload(context.Background(), src, []byte("payload"), func() time.Time {
		return base.Add(-time.Second)
	}); err == nil || !strings.Contains(err.Error(), "not yet valid") {
		t.Fatalf("SignPayload before NotBefore = %v, want not-yet-valid error", err)
	}

	if _, err := SignPayload(context.Background(), src, []byte("payload"), func() time.Time {
		return base.Add(time.Hour + time.Second)
	}); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("SignPayload after NotAfter = %v, want expired error", err)
	}

	sig, err := SignPayload(context.Background(), src, []byte("payload"), func() time.Time {
		return base.Add(time.Minute)
	})
	if err != nil {
		t.Fatalf("SignPayload within validity window: %v", err)
	}
	if sig.Algorithm != "spiffe-x509-ed25519" || len(sig.Value) == 0 {
		t.Fatalf("unexpected signature: %+v", sig)
	}
}
