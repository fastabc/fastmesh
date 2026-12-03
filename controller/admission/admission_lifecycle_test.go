package admission_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net/url"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/controller/admission"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type failingGetStore struct {
	store.ObjectStore
	err error
}

func (s failingGetStore) GetObject(context.Context, store.ObjectKey) (store.Object, error) {
	return store.Object{}, s.err
}

func peerContextWithSVID(t *testing.T, spiffeURI string) context.Context {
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
	})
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
			a := &admission.Admission{Objects: failingGetStore{ObjectStore: memory.New(), err: tc.storeErr}}
			_, err := a.AuthorizeSession(ctx, "node-1", "default")
			if status.Code(err) != tc.wantCode {
				t.Fatalf("AuthorizeSession(%v) code=%v err=%v, want %v", tc.storeErr, status.Code(err), err, tc.wantCode)
			}
		})
	}
}

func TestDevInsecureHonorsRequestedTenantAndRegion(t *testing.T) {
	t.Parallel()

	a := &admission.Admission{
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
		t.Fatalf("node.ManagedLabels=%v, want region us-west", node.ManagedLabels)
	}
}
