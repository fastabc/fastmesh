package enrollment_test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller/enrollment"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestManagedTokenEphemeralAndPruneExpired(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Now().UTC()
	st := memory.New()
	mgr := enrollment.New(st, enrollment.WithClock(func() time.Time { return now }))

	created, err := mgr.CreateManaged(ctx, enrollment.ManagedTokenRequest{
		Tenant:     "acme",
		NodeName:   "worker-1",
		WorkloadID: "spiffe://test/worker",
		TTL:        time.Minute,
		Ephemeral:  true,
	}, "us-west")
	if err != nil {
		t.Fatalf("CreateManaged: %v", err)
	}
	if !created.Token.Ephemeral {
		t.Fatal("CreateManaged did not preserve Ephemeral=true on token")
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		t.Fatal(err)
	}
	csr, err := x509.ParseCertificateRequest(csrDER)
	if err != nil {
		t.Fatal(err)
	}

	node, _, err := mgr.RegisterManaged(ctx, created.Raw, "us-west", csr,
		func(tok enrollment.Token, identity enrollment.ManagedIdentity) (model.Node, error) {
			return model.Node{
				ID:        "node-ephemeral-1",
				Name:      identity.NodeName,
				Tenant:    tok.Tenant,
				Workload:  spiffeid.RequireFromString(identity.WorkloadID),
				Ephemeral: tok.Ephemeral,
				Intent:    model.IntentActive,
			}, nil
		},
		func(context.Context, string, crypto.PublicKey) ([][]byte, error) {
			return [][]byte{{1, 2, 3}}, nil
		},
	)
	if err != nil {
		t.Fatalf("RegisterManaged: %v", err)
	}
	if !node.Ephemeral {
		t.Fatal("registered node did not preserve Ephemeral=true")
	}

	// Before expiry, PruneExpired keeps both token and registration.
	if err := mgr.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired before expiry: %v", err)
	}
	if _, err := mgr.Get(ctx, created.Token.ID); err != nil {
		t.Fatalf("token pruned before expiry: %v", err)
	}

	// After expiry, PruneExpired removes both JoinToken and NodeRegistration.
	now = now.Add(2 * time.Minute)
	if err := mgr.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired after expiry: %v", err)
	}
	if _, err := mgr.Get(ctx, created.Token.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expired token still present: err=%v", err)
	}
	regs, err := st.ListObjects(ctx, model.SystemTenant, enrollment.KindRegistration)
	if err != nil {
		t.Fatal(err)
	}
	if len(regs) != 0 {
		t.Fatalf("expected expired NodeRegistration to be pruned, got %d", len(regs))
	}
}
