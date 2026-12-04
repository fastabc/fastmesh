package sessionauth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"math/big"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/protocol/enrollment"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func TestRecordLastContactKeepsNewerStoredContact(t *testing.T) {
	ctx := context.Background()
	objects := memory.New()
	key := storekeys.Node("node-1")
	recent := time.Now().UTC().Add(10 * time.Second)
	data, err := json.Marshal(model.Node{ID: key.Name, Status: model.NodeStatus{LastContact: recent}})
	if err != nil {
		t.Fatal(err)
	}
	saved, err := objects.PutObject(ctx, store.Object{Key: key, Data: data})
	if err != nil {
		t.Fatal(err)
	}
	a := &Authenticator{Objects: objects}
	if err := a.recordLastContact(ctx, key.Name, recent.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	current, err := objects.GetObject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if current.ResourceVersion != saved.ResourceVersion {
		t.Fatal("a stale contact rewrote the newer persisted contact")
	}
}

type failingGetStore struct {
	store.ObjectStore
	err error
}

func (s failingGetStore) GetObject(context.Context, store.ObjectKey) (store.Object, error) {
	return store.Object{}, s.err
}

type countingGetStore struct {
	store.ObjectStore
	gets atomic.Int32
}

func (s *countingGetStore) GetObject(ctx context.Context, key store.ObjectKey) (store.Object, error) {
	s.gets.Add(1)
	return s.ObjectStore.GetObject(ctx, key)
}

func peerContextAndCert(t *testing.T, spiffeURI string) (context.Context, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(spiffeURI)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		URIs:         []*url.URL{u},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{State: tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}},
	}), cert
}

func peerContextWithSVID(t *testing.T, spiffeURI string) context.Context {
	t.Helper()
	ctx, _ := peerContextAndCert(t, spiffeURI)
	return ctx
}

func TestAuthorizeSessionPreservesTransientStoreErrorsForHAFailover(t *testing.T) {
	t.Parallel()

	ctx := peerContextWithSVID(t, "spiffe://test/orders")
	tests := []struct {
		name     string
		storeErr error
		wantCode codes.Code
	}{
		{name: "not found is permission denied", storeErr: store.ErrNotFound, wantCode: codes.PermissionDenied},
		{name: "deadline exceeded preserved", storeErr: context.DeadlineExceeded, wantCode: codes.DeadlineExceeded},
		{name: "canceled preserved", storeErr: context.Canceled, wantCode: codes.Canceled},
		{name: "transient io is unavailable", storeErr: errors.New("etcd dial timeout"), wantCode: codes.Unavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := &Authenticator{Objects: failingGetStore{ObjectStore: memory.New(), err: tc.storeErr}}
			_, err := a.AuthorizeSession(ctx, "node-1", "default")
			if status.Code(err) != tc.wantCode {
				t.Fatalf("AuthorizeSession(%v) code=%v err=%v, want %v", tc.storeErr, status.Code(err), err, tc.wantCode)
			}
		})
	}
}

func TestDevInsecureHonorsRequestedTenantAndCell(t *testing.T) {
	t.Parallel()

	a := &Authenticator{
		Objects:     memory.New(),
		DevInsecure: true,
		Cell:        "us-west",
	}
	node, err := a.AuthorizeSession(context.Background(), "dev-node", "acme")
	if err != nil {
		t.Fatalf("DevInsecure AuthorizeSession returned error: %v", err)
	}
	if node.Tenant != "acme" {
		t.Fatalf("node.Tenant=%q, want acme", node.Tenant)
	}
	if node.ManagedLabels[model.CellLabel] != "us-west" {
		t.Fatalf("node.ManagedLabels=%v, want cell us-west", node.ManagedLabels)
	}
}

func marshalNodeObject(t *testing.T, node model.Node) store.Object {
	t.Helper()
	data, err := json.Marshal(node)
	if err != nil {
		t.Fatal(err)
	}
	return store.Object{Key: storekeys.Node(node.ID), Data: data}
}

func TestAuthorizeSessionFallsBackToStoreOnStaleCachedEnrollmentKey(t *testing.T) {
	t.Parallel()

	const spiffeURI = "spiffe://test/orders"
	workloadID := spiffeid.RequireFromString(spiffeURI)
	oldCtx, oldCert := peerContextAndCert(t, spiffeURI)
	newCtx, newCert := peerContextAndCert(t, spiffeURI)
	wrongCtx, _ := peerContextAndCert(t, spiffeURI)

	oldKey := enrollment.KeyID(oldCert.RawSubjectPublicKeyInfo)
	newKey := enrollment.KeyID(newCert.RawSubjectPublicKeyInfo)

	cachedObj := marshalNodeObject(t, model.Node{
		ID:            "node-1",
		Tenant:        "default",
		WorkloadID:    workloadID,
		EnrollmentKey: oldKey,
		Intent:        model.IntentActive,
	})
	freshObj := marshalNodeObject(t, model.Node{
		ID:            "node-1",
		Tenant:        "default",
		WorkloadID:    workloadID,
		EnrollmentKey: newKey,
		Intent:        model.IntentActive,
	})

	backing := memory.New()
	if _, err := backing.PutObject(context.Background(), freshObj); err != nil {
		t.Fatal(err)
	}
	counted := &countingGetStore{ObjectStore: backing}
	a := &Authenticator{
		Objects: counted,
		NodeObject: func(nodeID string) (store.Object, bool) {
			if nodeID == "node-1" {
				return cachedObj, true
			}
			return store.Object{}, false
		},
	}

	// Rotated key misses the stale cached enrollment key, falls back to store, and succeeds.
	got, err := a.AuthorizeSession(newCtx, "node-1", "default")
	if err != nil {
		t.Fatalf("AuthorizeSession with rotated key failed: %v", err)
	}
	if got.EnrollmentKey != newKey {
		t.Fatalf("returned EnrollmentKey=%q, want %q", got.EnrollmentKey, newKey)
	}
	if counted.gets.Load() != 1 {
		t.Fatalf("authoritative store reads=%d, want 1", counted.gets.Load())
	}

	// Cache-hit allow still stays on the hot path with zero store reads.
	counted.gets.Store(0)
	if _, err := a.AuthorizeSession(oldCtx, "node-1", "default"); err != nil {
		t.Fatalf("AuthorizeSession matching cache failed: %v", err)
	}
	if counted.gets.Load() != 0 {
		t.Fatalf("hot-path cache hit performed %d store reads, want 0", counted.gets.Load())
	}

	// Unknown key rejects even after authoritative fallback.
	counted.gets.Store(0)
	if _, err := a.AuthorizeSession(wrongCtx, "node-1", "default"); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("AuthorizeSession with wrong key code=%v err=%v, want PermissionDenied", status.Code(err), err)
	}
	if counted.gets.Load() != 1 {
		t.Fatalf("rejected fallback store reads=%d, want 1", counted.gets.Load())
	}

	// Transient store error during fallback is preserved instead of returning stale PermissionDenied.
	transientAuth := &Authenticator{
		Objects: failingGetStore{ObjectStore: memory.New(), err: errors.New("etcd dial timeout")},
		NodeObject: func(string) (store.Object, bool) {
			return cachedObj, true
		},
	}
	if _, err := transientAuth.AuthorizeSession(newCtx, "node-1", "default"); status.Code(err) != codes.Unavailable {
		t.Fatalf("fallback transient store error code=%v err=%v, want Unavailable", status.Code(err), err)
	}
}

func TestAuthorizeSessionFallsBackToStoreOnStaleCachedDisabledAndIdentity(t *testing.T) {
	t.Parallel()

	peerCtx, _ := peerContextAndCert(t, "spiffe://test/orders")
	ordersID := spiffeid.RequireFromString("spiffe://test/orders")
	staleID := spiffeid.RequireFromString("spiffe://test/stale-orders")

	t.Run("re-enabled node allowed via store fallback", func(t *testing.T) {
		backing := memory.New()
		cached := marshalNodeObject(t, model.Node{
			ID:         "node-1",
			Tenant:     "default",
			WorkloadID: ordersID,
			Intent:     model.IntentDisabled,
		})
		fresh := marshalNodeObject(t, model.Node{
			ID:         "node-1",
			Tenant:     "default",
			WorkloadID: ordersID,
			Intent:     model.IntentActive,
		})
		if _, err := backing.PutObject(context.Background(), fresh); err != nil {
			t.Fatal(err)
		}
		counted := &countingGetStore{ObjectStore: backing}
		a := &Authenticator{
			Objects: counted,
			NodeObject: func(string) (store.Object, bool) {
				return cached, true
			},
		}
		if _, err := a.AuthorizeSession(peerCtx, "node-1", "default"); err != nil {
			t.Fatalf("AuthorizeSession failed on re-enabled node: %v", err)
		}
		if counted.gets.Load() != 1 {
			t.Fatalf("store reads=%d, want 1", counted.gets.Load())
		}
	})

	t.Run("genuinely disabled node still denied", func(t *testing.T) {
		backing := memory.New()
		disabled := marshalNodeObject(t, model.Node{
			ID:         "node-1",
			Tenant:     "default",
			WorkloadID: ordersID,
			Intent:     model.IntentDisabled,
		})
		if _, err := backing.PutObject(context.Background(), disabled); err != nil {
			t.Fatal(err)
		}
		counted := &countingGetStore{ObjectStore: backing}
		a := &Authenticator{
			Objects: counted,
			NodeObject: func(string) (store.Object, bool) {
				return disabled, true
			},
		}
		_, err := a.AuthorizeSession(peerCtx, "node-1", "default")
		if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "disabled") {
			t.Fatalf("AuthorizeSession err=%v, want PermissionDenied disabled", err)
		}
		if counted.gets.Load() != 1 {
			t.Fatalf("store reads=%d, want 1", counted.gets.Load())
		}
	})

	t.Run("stale cached identity falls back to store", func(t *testing.T) {
		backing := memory.New()
		cached := marshalNodeObject(t, model.Node{
			ID:         "node-1",
			Tenant:     "default",
			WorkloadID: staleID,
			Intent:     model.IntentActive,
		})
		fresh := marshalNodeObject(t, model.Node{
			ID:         "node-1",
			Tenant:     "default",
			WorkloadID: ordersID,
			Intent:     model.IntentActive,
		})
		if _, err := backing.PutObject(context.Background(), fresh); err != nil {
			t.Fatal(err)
		}
		counted := &countingGetStore{ObjectStore: backing}
		a := &Authenticator{
			Objects: counted,
			NodeObject: func(string) (store.Object, bool) {
				return cached, true
			},
		}
		if _, err := a.AuthorizeSession(peerCtx, "node-1", "default"); err != nil {
			t.Fatalf("AuthorizeSession failed on stale identity fallback: %v", err)
		}
		if counted.gets.Load() != 1 {
			t.Fatalf("store reads=%d, want 1", counted.gets.Load())
		}
	})

	t.Run("stale cached node absent in store returns not enrolled", func(t *testing.T) {
		backing := memory.New()
		cached := marshalNodeObject(t, model.Node{
			ID:         "node-1",
			Tenant:     "default",
			WorkloadID: staleID,
			Intent:     model.IntentActive,
		})
		a := &Authenticator{
			Objects: backing,
			NodeObject: func(string) (store.Object, bool) {
				return cached, true
			},
		}
		_, err := a.AuthorizeSession(peerCtx, "node-1", "default")
		if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "not enrolled") {
			t.Fatalf("AuthorizeSession err=%v, want PermissionDenied not enrolled", err)
		}
	})
}
