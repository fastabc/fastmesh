package controller

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestOnboardingTokenRequestMetadataRoundTrip(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	issuer := spiffe.X509Issuer{Chain: []*x509.Certificate{ca}, Key: key, TTL: 30 * time.Minute}

	ctrlPub, ctrlKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	controlID := spiffeid.RequireFromString("spiffe://test/controller")
	chain, err := issuer.IssueSVID(t.Context(), controlID, ctrlPub)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(chain[0])
	if err != nil {
		t.Fatal(err)
	}
	ctrlSource := lifecycleIdentity{svid: spiffe.SVID{
		ID:        controlID,
		NotBefore: leaf.NotBefore,
		NotAfter:  leaf.NotAfter,
		CertChain: chain,
		Bundle:    [][]byte{ca.Raw},
		Key:       ctrlKey,
	}}

	backing := memory.New()
	c, err := New(Config{
		ID:          "onboarding-test",
		Objects:     backing,
		Leases:      backing,
		Identity:    ctrlSource,
		TrustDomain: "test",
	}, WithEnrollment(EnrollmentConfig{Issuer: issuer}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if _, err := c.elector.TryAcquire(ctx); err != nil {
		t.Fatal(err)
	}

	reg, err := c.CreateRegistrationToken(ctx, RegistrationTokenRequest{
		Tenant:      "acme",
		Description: "preprovisioned-reg",
		Labels:      map[string]string{"env": "staging"},
		TTL:         10 * time.Minute,
		MaxUses:     3,
		Ephemeral:   true,
	})
	if err != nil {
		t.Fatalf("CreateRegistrationToken: %v", err)
	}
	if !strings.HasPrefix(reg.Raw, "fmreg.") {
		t.Fatalf("registration raw token %q missing fmreg. prefix", reg.Raw)
	}
	if reg.Token.ID == "" || reg.Token.Tenant != "acme" || reg.Token.Description != "preprovisioned-reg" ||
		reg.Token.Labels["env"] != "staging" || reg.Token.MaxUses != 3 || !reg.Token.Ephemeral ||
		reg.Token.CreatedAt.IsZero() || reg.Token.ExpiresAt.IsZero() {
		t.Fatalf("unexpected registration TokenInfo: %+v", reg.Token)
	}
	if err := c.RevokeRegistrationToken(ctx, reg.Token.ID); err != nil {
		t.Fatalf("RevokeRegistrationToken: %v", err)
	}

	enroll, err := c.CreateEnrollmentToken(ctx, EnrollmentTokenRequest{
		Tenant:      "acme",
		NodeName:    "worker-1",
		WorkloadID:  "spiffe://test/workload/worker",
		Description: "managed-enroll",
		TTL:         5 * time.Minute,
		Ephemeral:   true,
	})
	if err != nil {
		t.Fatalf("CreateEnrollmentToken: %v", err)
	}
	if !strings.HasPrefix(enroll.Raw, "fmenroll.") {
		t.Fatalf("enrollment raw token %q missing fmenroll. prefix", enroll.Raw)
	}
	if enroll.Token.ID == "" || enroll.Token.Tenant != "acme" || enroll.Token.Description != "managed-enroll" ||
		enroll.Token.MaxUses != 1 || !enroll.Token.Ephemeral || enroll.Token.CreatedAt.IsZero() || enroll.Token.ExpiresAt.IsZero() {
		t.Fatalf("unexpected enrollment TokenInfo: %+v", enroll.Token)
	}
	if err := c.RevokeEnrollmentToken(ctx, enroll.Token.ID); err != nil {
		t.Fatalf("RevokeEnrollmentToken: %v", err)
	}
}

func TestPutAndDeletePrincipalGroup(t *testing.T) {
	c, backing, ctx := startTestController(t, "principal-group-test")

	member := spiffeid.RequireFromString("spiffe://test/workload/orders")
	group := model.PrincipalGroup{
		Tenant:  "acme",
		Name:    "checkout",
		Members: []spiffeid.ID{member},
	}
	if err := c.PutPrincipalGroup(ctx, group); err != nil {
		t.Fatalf("PutPrincipalGroup: %v", err)
	}
	key := store.ObjectKey{Tenant: "acme", Kind: model.PrincipalGroupKind, Name: "checkout"}
	if _, err := backing.GetObject(ctx, key); err != nil {
		t.Fatalf("GetObject(%+v): %v", key, err)
	}
	if err := c.DeletePrincipalGroup(ctx, "acme", "checkout"); err != nil {
		t.Fatalf("DeletePrincipalGroup: %v", err)
	}
	if _, err := backing.GetObject(ctx, key); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("deleted PrincipalGroup still present: err=%v", err)
	}
}

func TestRegistrationTokenMutationsRequireLeader(t *testing.T) {
	backing := memory.New()
	ctx := t.Context()

	leader, err := New(Config{ID: "leader", Objects: backing, Leases: backing, DevInsecure: true})
	if err != nil {
		t.Fatal(err)
	}
	leader.elector.SetAdvertise("leader:9443")
	if active, err := leader.elector.TryAcquire(ctx); err != nil || !active {
		t.Fatalf("leader TryAcquire active=%v err=%v", active, err)
	}
	created, err := leader.CreateRegistrationToken(ctx, RegistrationTokenRequest{Tenant: "default"})
	if err != nil {
		t.Fatalf("leader CreateRegistrationToken: %v", err)
	}

	standby, err := New(Config{ID: "standby", Objects: backing, Leases: backing, DevInsecure: true})
	if err != nil {
		t.Fatal(err)
	}
	if active, err := standby.elector.TryAcquire(ctx); err != nil || active {
		t.Fatalf("standby TryAcquire active=%v err=%v", active, err)
	}

	if _, err := standby.CreateRegistrationToken(ctx, RegistrationTokenRequest{Tenant: "default"}); status.Code(err) != codes.Unavailable || !strings.Contains(status.Convert(err).Message(), "leader:9443") {
		t.Fatalf("standby CreateRegistrationToken err=%v, want Unavailable with leader hint", err)
	}
	if err := standby.RevokeRegistrationToken(ctx, created.Token.ID); status.Code(err) != codes.Unavailable || !strings.Contains(status.Convert(err).Message(), "leader:9443") {
		t.Fatalf("standby RevokeRegistrationToken err=%v, want Unavailable with leader hint", err)
	}
}
