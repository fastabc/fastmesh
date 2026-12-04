package onboarding

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	filestore "github.com/fastabc/fastmesh/store/file"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestManagerCreateRegisterRevokeWithMemoryStore(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	m := New(memory.New(), WithClock(func() time.Time { return now }))

	created, err := m.CreateRegistration(context.Background(), RegistrationTokenRequest{Tenant: "default", TTL: time.Hour})
	if err != nil {
		t.Fatalf("CreateRegistration returned error: %v", err)
	}
	if !strings.HasPrefix(created.Raw, "fmreg.") {
		t.Fatalf("raw token %q missing prefix", created.Raw)
	}
	build := func(tok Token) (model.Node, error) {
		return model.Node{ID: "node-1", Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
	}
	if _, err := m.Register(context.Background(), created.Raw, "spiffe://test/app", "", build); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("Register empty requestID err=%v want ErrInvalidToken", err)
	}
	node, err := m.Register(context.Background(), created.Raw, "spiffe://test/app", "0123456789abcdef0123456789abcdef", build)
	if err != nil {
		t.Fatalf("Register returned error: %v", err)
	}
	if node.ID != "node-1" {
		t.Fatalf("registered node id=%q want node-1", node.ID)
	}
	if err := m.RevokeRegistration(context.Background(), created.Token.ID); err != nil {
		t.Fatalf("RevokeRegistration returned error: %v", err)
	}
	if _, err := m.Register(context.Background(), created.Raw, "spiffe://test/app", "fedcba9876543210fedcba9876543210", build); !errors.Is(err, ErrRevokedToken) {
		t.Fatalf("Register revoked err=%v want ErrRevokedToken", err)
	}
}

func TestManagerRejectsExpiredToken(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	m := New(memory.New(), WithClock(func() time.Time { return now }))
	created, err := m.CreateRegistration(context.Background(), RegistrationTokenRequest{TTL: time.Second})
	if err != nil {
		t.Fatalf("CreateRegistration returned error: %v", err)
	}

	now = now.Add(2 * time.Second)
	build := func(tok Token) (model.Node, error) {
		return model.Node{ID: "node-1", Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
	}
	if _, err := m.Register(context.Background(), created.Raw, "spiffe://test/app", "0123456789abcdef0123456789abcdef", build); !errors.Is(err, ErrExpiredToken) {
		t.Fatalf("Register expired err=%v want ErrExpiredToken", err)
	}
}

func TestManagerDoesNotStoreRawSecret(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	backend, err := filestore.Open(path)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	m := New(backend)
	created, err := m.CreateRegistration(context.Background(), RegistrationTokenRequest{})
	if err != nil {
		t.Fatalf("CreateRegistration returned error: %v", err)
	}

	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile returned error: %v", err)
	}
	parts := strings.Split(created.Raw, ".")
	if len(parts) != 3 {
		t.Fatalf("raw token has unexpected format: %q", created.Raw)
	}
	if bytes.Contains(onDisk, []byte(parts[2])) {
		t.Fatal("file store contains raw token secret")
	}
}

func TestManagerPersistsTokensWithFileStore(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "state.json")
	backend, err := filestore.Open(path)
	if err != nil {
		t.Fatalf("Open returned error: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	created, err := New(backend).CreateRegistration(context.Background(), RegistrationTokenRequest{Description: "node registration"})
	if err != nil {
		t.Fatalf("CreateRegistration returned error: %v", err)
	}

	if err := backend.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := filestore.Open(path)
	if err != nil {
		t.Fatalf("reopen returned error: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, err := New(reopened).Get(context.Background(), created.Token.ID)
	if err != nil {
		t.Fatalf("Get returned error: %v", err)
	}
	if got.Description != "node registration" {
		t.Fatalf("description=%q want node registration", got.Description)
	}
}

func TestEnrollmentTokenEphemeralAndPruneExpired(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Now().UTC()
	st := memory.New()
	mgr := New(st, WithClock(func() time.Time { return now }))

	created, err := mgr.CreateEnrollment(ctx, EnrollmentTokenRequest{
		Tenant:     "acme",
		NodeName:   "worker-1",
		WorkloadID: "spiffe://test/worker",
		TTL:        time.Minute,
		Ephemeral:  true,
	}, "us-west")
	if err != nil {
		t.Fatalf("CreateEnrollment: %v", err)
	}
	if !created.Token.Ephemeral {
		t.Fatal("CreateEnrollment did not preserve Ephemeral=true on token")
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

	node, _, err := mgr.Enroll(ctx, created.Raw, "us-west", csr,
		func(tok Token, identity EnrollmentIdentity) (model.Node, error) {
			return model.Node{
				ID:         "node-ephemeral-1",
				Name:       identity.NodeName,
				Tenant:     tok.Tenant,
				WorkloadID: spiffeid.RequireFromString(identity.WorkloadID),
				Ephemeral:  tok.Ephemeral,
				Intent:     model.IntentActive,
			}, nil
		},
		func(context.Context, string, crypto.PublicKey) ([][]byte, error) {
			return [][]byte{{1, 2, 3}}, nil
		},
	)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}
	if !node.Ephemeral {
		t.Fatal("enrolled node did not preserve Ephemeral=true")
	}

	// Before expiry, PruneExpired keeps both token and onboarding result.
	if err := mgr.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired before expiry: %v", err)
	}
	if _, err := mgr.Get(ctx, created.Token.ID); err != nil {
		t.Fatalf("token pruned before expiry: %v", err)
	}

	// After expiry, PruneExpired removes both EnrollmentToken and OnboardingResult.
	now = now.Add(2 * time.Minute)
	if err := mgr.PruneExpired(ctx); err != nil {
		t.Fatalf("PruneExpired after expiry: %v", err)
	}
	if _, err := mgr.Get(ctx, created.Token.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expired token still present: err=%v", err)
	}
	results, err := st.ListObjects(ctx, model.SystemTenant, KindOnboardingResult)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 0 {
		t.Fatalf("expected expired OnboardingResult to be pruned, got %d", len(results))
	}
}

func TestOnboardingResultKindSharedByBothPaths(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := memory.New()
	mgr := New(st)

	if KindOnboardingResult != "OnboardingResult" {
		t.Fatalf("KindOnboardingResult = %q, want OnboardingResult", KindOnboardingResult)
	}

	// Path 1: pre-provisioned Registration writes OnboardingResult.
	regTok, err := mgr.CreateRegistration(ctx, RegistrationTokenRequest{
		Tenant:  "acme",
		MaxUses: 1,
		TTL:     time.Hour,
	})
	if err != nil {
		t.Fatalf("CreateRegistration: %v", err)
	}
	if !strings.HasPrefix(regTok.Raw, "fmreg.") {
		t.Fatalf("registration token %q missing fmreg. prefix", regTok.Raw)
	}
	regNode, err := mgr.Register(ctx, regTok.Raw, "spiffe://test/reg-app", "0123456789abcdef0123456789abcdef", func(tok Token) (model.Node, error) {
		return model.Node{
			ID:         "node-reg-1",
			Tenant:     tok.Tenant,
			WorkloadID: spiffeid.RequireFromString("spiffe://test/reg-app"),
			Intent:     model.IntentActive,
		}, nil
	})
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	afterReg, err := st.ListObjects(ctx, model.SystemTenant, KindOnboardingResult)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterReg) != 1 {
		t.Fatalf("OnboardingResult count after Register = %d, want 1", len(afterReg))
	}

	// Path 2: managed HTTPS CSR Enrollment also writes OnboardingResult.
	enrollTok, err := mgr.CreateEnrollment(ctx, EnrollmentTokenRequest{
		Tenant:     "acme",
		NodeName:   "enroll-worker",
		WorkloadID: "spiffe://test/enroll-app",
		TTL:        time.Minute,
	}, "cell-a")
	if err != nil {
		t.Fatalf("CreateEnrollment: %v", err)
	}
	if !strings.HasPrefix(enrollTok.Raw, "fmenroll.") {
		t.Fatalf("enrollment token %q missing fmenroll. prefix", enrollTok.Raw)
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
	enrollNode, _, err := mgr.Enroll(ctx, enrollTok.Raw, "cell-a", csr,
		func(tok Token, identity EnrollmentIdentity) (model.Node, error) {
			return model.Node{
				ID:         "node-enroll-1",
				Name:       identity.NodeName,
				Tenant:     tok.Tenant,
				WorkloadID: spiffeid.RequireFromString(identity.WorkloadID),
				Intent:     model.IntentActive,
			}, nil
		},
		func(context.Context, string, crypto.PublicKey) ([][]byte, error) {
			return [][]byte{{1, 2, 3}}, nil
		},
	)
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}

	afterBoth, err := st.ListObjects(ctx, model.SystemTenant, KindOnboardingResult)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterBoth) != 2 {
		t.Fatalf("OnboardingResult count after both paths = %d, want 2", len(afterBoth))
	}
	seen := map[string]onboardingRecord{}
	for _, obj := range afterBoth {
		rec, err := decodeOnboardingRecord(obj.Data)
		if err != nil {
			t.Fatalf("decodeOnboardingRecord(%s): %v", obj.Key.Name, err)
		}
		seen[rec.NodeID] = rec
	}
	if _, ok := seen[regNode.ID]; !ok {
		t.Fatalf("missing Registration node %q in OnboardingResult records: %+v", regNode.ID, seen)
	}
	if rec, ok := seen[enrollNode.ID]; !ok || len(rec.Chain) == 0 {
		t.Fatalf("missing Enrollment node %q (with chain) in OnboardingResult records: %+v", enrollNode.ID, seen)
	}
}

func TestMaxUsesConcurrentConsumption(t *testing.T) {
	s := memory.New()
	a, b := New(s), New(s)
	token, err := a.CreateRegistration(context.Background(), RegistrationTokenRequest{MaxUses: 3, Ephemeral: true})
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := a
			if i%2 == 1 {
				m = b
			}
			node, err := m.Register(context.Background(), token.Raw, "spiffe://test/app", fmt.Sprintf("%032x", i+1), func(tok Token) (model.Node, error) {
				return model.Node{
					ID:         fmt.Sprintf("node-%d", i),
					Tenant:     tok.Tenant,
					WorkloadID: spiffeid.RequireFromString("spiffe://test/app"),
					Ephemeral:  tok.Ephemeral,
					Intent:     model.IntentActive,
				}, nil
			})
			if err == nil {
				accepted.Add(1)
				if !node.Ephemeral {
					t.Error("lost ephemeral bit")
				}
			} else if !errors.Is(err, ErrExhaustedToken) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 3 {
		t.Fatalf("accepted=%d", accepted.Load())
	}
	build := func(tok Token) (model.Node, error) {
		return model.Node{ID: "node-extra", Tenant: tok.Tenant, WorkloadID: spiffeid.RequireFromString("spiffe://test/app"), Intent: model.IntentActive}, nil
	}
	if _, err := a.Register(context.Background(), token.Raw, "spiffe://test/app", fmt.Sprintf("%032x", 100), build); !errors.Is(err, ErrExhaustedToken) {
		t.Fatalf("exhausted token registered: %v", err)
	}
	if err := a.RevokeRegistration(context.Background(), token.Token.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Register(context.Background(), token.Raw, "spiffe://test/app", fmt.Sprintf("%032x", 101), build); !errors.Is(err, ErrRevokedToken) {
		t.Fatalf("revoked token registered: %v", err)
	}
}
