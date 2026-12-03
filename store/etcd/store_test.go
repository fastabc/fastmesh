package etcd

import (
	"context"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/store"
	"github.com/fastabc/fastmesh/store/storetest"
	"github.com/fastabc/fastmesh/test/fixture"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestWatchConformance(t *testing.T) {
	storetest.RunWatchConformance(t, func(t *testing.T) store.WatchableStore {
		t.Helper()
		return openEtcd(t)
	})
}

func TestObjectVersionConformance(t *testing.T) {
	storetest.RunObjectVersionConformance(t, func(t *testing.T) store.ObjectStore {
		t.Helper()
		return openEtcd(t)
	})
}

func TestObjectCASConflict(t *testing.T) {
	t.Parallel()

	st := openEtcd(t)
	key := store.ObjectKey{Tenant: store.DefaultTenant, Kind: "Route", Name: "home"}
	first, err := st.PutObject(context.Background(), store.Object{Key: key, Data: []byte(`{"path":"/"}`)})
	if err != nil {
		t.Fatalf("PutObject first returned error: %v", err)
	}
	if _, err := st.PutObject(context.Background(), store.Object{
		Key:             key,
		ResourceVersion: first.ResourceVersion,
		Data:            []byte(`{"path":"/new"}`),
	}); err != nil {
		t.Fatalf("PutObject update returned error: %v", err)
	}
	if _, err := st.PutObject(context.Background(), store.Object{
		Key:             key,
		ResourceVersion: first.ResourceVersion,
		Data:            []byte(`{"path":"/stale"}`),
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale PutObject err=%v want ErrConflict", err)
	}
}

func TestLeaseAcquireRenewRelease(t *testing.T) {
	t.Parallel()

	st := openEtcd(t)
	now := time.Now().UTC()
	lease, ok, err := st.AcquireLease(context.Background(), store.LeaseRequest{
		Name:   "controller",
		Holder: "a",
		TTL:    5 * time.Second,
		Now:    now,
	})
	if err != nil || !ok {
		t.Fatalf("AcquireLease ok=%v err=%v, want acquired", ok, err)
	}
	if lease.Token == 0 {
		t.Fatal("lease token=0 want etcd lease id")
	}

	contender, ok, err := st.AcquireLease(context.Background(), store.LeaseRequest{
		Name:   "controller",
		Holder: "b",
		TTL:    5 * time.Second,
		Now:    now,
	})
	if err != nil {
		t.Fatalf("AcquireLease contender err=%v", err)
	}
	if ok {
		t.Fatal("contender acquired unexpired lease")
	}
	if contender.Holder != "a" {
		t.Fatalf("contender saw holder=%q want a", contender.Holder)
	}

	renewed, ok, err := st.RenewLease(context.Background(), store.LeaseRequest{
		Name:   "controller",
		Holder: "a",
		Token:  lease.Token,
		TTL:    5 * time.Second,
		Now:    now.Add(time.Second),
	})
	if err != nil || !ok {
		t.Fatalf("RenewLease ok=%v err=%v, want renewed", ok, err)
	}
	if !renewed.ExpiresAt.After(lease.ExpiresAt) {
		t.Fatalf("renewed expiry %v did not extend %v", renewed.ExpiresAt, lease.ExpiresAt)
	}

	if err := st.ReleaseLease(context.Background(), store.LeaseRequest{Name: "controller", Holder: "a", Token: lease.Token}); err != nil {
		t.Fatalf("ReleaseLease returned error: %v", err)
	}
	if _, err := st.GetLease(context.Background(), "controller"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetLease deleted err=%v want ErrNotFound", err)
	}
}

func openEtcd(t *testing.T) *Store {
	t.Helper()
	raw := fixture.EtcdEndpoints(t)
	if raw == "" {
		t.Skip("set FASTMESH_ETCD_ENDPOINTS to run etcd integration tests")
	}
	client, err := clientv3.New(clientv3.Config{
		Endpoints:   splitEndpoints(raw),
		DialTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("etcd client: %v", err)
	}
	// Wall-clock nanoseconds can collide between parallel conformance cases.
	prefix := "/example-test/" + rand.Text()
	t.Cleanup(func() {
		_, _ = client.Delete(context.Background(), prefix, clientv3.WithPrefix())
		_ = client.Close()
	})
	return New(client, prefix)
}

func splitEndpoints(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func TestDefaultPrefixBelongsToMesh(t *testing.T) {
	if got := New(nil, "").Prefix(); got != "/fastmesh/v1" {
		t.Fatalf("default prefix = %q", got)
	}
	if got := New(nil, "/application/v1/").Prefix(); got != "/application/v1" {
		t.Fatalf("explicit prefix = %q", got)
	}
}

func TestLeaseExpiryConformance(t *testing.T) {
	storetest.RunLeaseExpiryConformance(t, func(t *testing.T) store.LeaseStore { return openEtcd(t) })
}

func TestExpiredServerLeaseCannotRenew(t *testing.T) {
	s := openEtcd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	lease, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: "server-expiry", Holder: "old", TTL: time.Second})
	if err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	for {
		_, err = s.GetLease(ctx, lease.Name)
		if errors.Is(err, store.ErrNotFound) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("server lease did not expire")
		case <-time.After(50 * time.Millisecond):
		}
	}
	if _, ok, err := s.RenewLease(ctx, store.LeaseRequest{Name: lease.Name, Holder: lease.Holder, Token: lease.Token, TTL: time.Second}); ok || !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("renew deleted server lease: %v %v", ok, err)
	}
}

func transactionBackend(t *testing.T) store.ObjectStore { return openEtcd(t) }
func TestTransactionConformance(t *testing.T) {
	storetest.RunTransactionConformance(t, transactionBackend)
}
func TestConcurrentTransactionView(t *testing.T) {
	storetest.RunConcurrentTransactionView(t, transactionBackend)
}
func TestLargeTransactionConformance(t *testing.T) {
	storetest.RunLargeTransactionConformance(t, transactionBackend)
}

type fenceMetrics map[string]int

func (m fenceMetrics) RecordStoreOperation(op, result string, _ time.Duration) {
	m[op+"/"+result]++
}

func TestMeteredEtcdKeepsNativeFence(t *testing.T) {
	s := openEtcd(t)
	ctx := context.Background()
	lease, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: "controller", Holder: "active", TTL: time.Minute})
	if err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	metrics := fenceMetrics{}
	for _, rec := range []store.OperationRecorder{nil, metrics} {
		writer := store.Fenced(store.NewMetered(s, rec), s, lease.Name, lease.Holder, lease.Token)
		metered, ok := writer.(*store.MeteredStore)
		if !ok {
			t.Fatalf("fenced writer = %T", writer)
		}
		if _, ok := metered.Unwrap().(fencedObjectStore); !ok {
			t.Fatalf("backend writer = %T", metered.Unwrap())
		}
		obj, err := store.CreateObject(ctx, writer, store.Object{Key: store.ObjectKey{Tenant: "default", Kind: "test", Name: "one"}})
		if err != nil {
			t.Fatal(err)
		}
		obj, err = writer.PutObject(ctx, obj)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.DeleteObjectIfVersion(ctx, writer, obj.Key, obj.ResourceVersion); err != nil {
			t.Fatal(err)
		}
		if err := store.ApplyObjects(ctx, writer, []store.ObjectChange{{Object: store.Object{Key: obj.Key}}}); err != nil {
			t.Fatal(err)
		}
		if n, err := store.DeleteObjects(ctx, writer, []store.ObjectKey{obj.Key}); err != nil || n != 1 {
			t.Fatalf("removed=%d err=%v", n, err)
		}
	}
	for _, op := range []string{"create", "put", "delete_if_version", "apply_objects", "delete_objects"} {
		if metrics[op+"/ok"] != 1 {
			t.Errorf("%s: metrics=%v", op, metrics)
		}
	}

	if err := s.ReleaseLease(ctx, store.LeaseRequest{Name: lease.Name, Holder: lease.Holder, Token: lease.Token}); err != nil {
		t.Fatal(err)
	}
	next, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: lease.Name, Holder: "next", TTL: time.Minute})
	if err != nil || !ok {
		t.Fatalf("handoff: %v %v", ok, err)
	}
	current := store.Fenced(s, s, next.Name, next.Holder, next.Token)
	obj, err := current.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: "default", Kind: "test", Name: "survivor"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, backend := range []store.ObjectStore{s, store.NewMetered(s, metrics)} {
		stale := store.Fenced(backend, s, lease.Name, lease.Holder, lease.Token)
		if n, err := store.DeleteObjects(ctx, stale, []store.ObjectKey{obj.Key}); n != 0 || !errors.Is(err, store.ErrConflict) {
			t.Errorf("%T after handoff: removed=%d err=%v", backend, n, err)
		}
	}
	got, err := s.GetObject(ctx, obj.Key)
	if err != nil || got.ResourceVersion != obj.ResourceVersion {
		t.Fatalf("object after stale writes: version=%d err=%v", got.ResourceVersion, err)
	}
}

func TestViewConformance(t *testing.T) {
	storetest.RunViewConformance(t, func(t *testing.T) store.ObjectStore { return openEtcd(t) })
}

// Count logical Range requests issued to a real etcd backend.
type countingKV struct {
	clientv3.KV
	reads int
}

func (c *countingKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	c.reads++
	return c.KV.Get(ctx, key, opts...)
}

func TestViewReadsSharedPrefixOnce(t *testing.T) {
	s := openEtcd(t)
	ctx := context.Background()
	for _, tenant := range []string{"beta", "alpha"} {
		_, err := s.PutObject(ctx, store.Object{Key: store.ObjectKey{Tenant: tenant, Kind: "Service", Name: "one"}, Data: []byte("original"), Labels: map[string]string{"tag": "original"}})
		if err != nil {
			t.Fatal(err)
		}
	}
	counter := &countingKV{KV: s.client.KV}
	s.client.KV = counter
	ranges := []store.Range{{Kind: "Service"}, {Kind: "Access"}, {Kind: "Group"}, {Kind: "Bind"}, {Kind: "Endpoint"}, {Kind: "Node"}}
	v, err := s.View(ctx, ranges)
	if err != nil || counter.reads != 1 || len(v.Objects) != 6 {
		t.Fatalf("six ranges: reads=%d result=%d err=%v", counter.reads, len(v.Objects), err)
	}
	all := store.Range{}
	services := ranges[0]
	v, err = s.View(ctx, []store.Range{all, services, services})
	if err != nil {
		t.Fatal(err)
	}
	if objects := v.Objects[services]; len(objects) != 2 || objects[0].Key.Tenant != "alpha" || objects[1].Key.Tenant != "beta" {
		t.Fatalf("unexpected order or duplicate range: %v", objects)
	}
	v.Objects[all][0].Data[0] = 'X'
	v.Objects[all][0].Labels["tag"] = "changed"
	if obj := v.Objects[services][0]; string(obj.Data) != "original" || obj.Labels["tag"] != "original" {
		t.Fatal("overlapping ranges share object storage")
	}
}

// Simulate compaction between two distinct prefix reads without compacting
// the shared integration server.
type compactedViewKV struct {
	clientv3.KV
	revision  int64
	requested int64
}

func (k *compactedViewKV) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if k.revision != 0 {
		op := clientv3.OpGet(key, opts...)
		k.requested = op.Rev()
		return nil, rpctypes.ErrCompacted
	}
	resp, err := k.KV.Get(ctx, key, opts...)
	if err == nil {
		k.revision = resp.Header.Revision
	}
	return resp, err
}

func TestViewDiscardsPartialResultOnCompaction(t *testing.T) {
	s := openEtcd(t)
	kv := &compactedViewKV{KV: s.client.KV}
	s.client.KV = kv
	v, err := s.View(context.Background(), []store.Range{{Tenant: "alpha"}, {Tenant: "beta"}})
	if !errors.Is(err, rpctypes.ErrCompacted) || kv.revision == 0 || kv.requested != kv.revision || v.Revision != 0 || v.Objects != nil {
		t.Fatalf("revision=%d requested=%d view=%+v err=%v", kv.revision, kv.requested, v, err)
	}
}

func TestLoadTLSConfigUsesExplicitCAAndTLS12Floor(t *testing.T) {
	t.Parallel()
	server := httptest.NewTLSServer(nil)
	defer server.Close()
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := loadTLSConfig(caFile, "", "")
	if err != nil {
		t.Fatalf("loadTLSConfig: %v", err)
	}
	if config.RootCAs == nil || config.MinVersion == 0 {
		t.Fatalf("TLS config=%+v want explicit roots and minimum version", config)
	}
}

func TestLoadTLSConfigRejectsPartialClientIdentity(t *testing.T) {
	t.Parallel()
	if _, err := loadTLSConfig("ca.pem", "client.pem", ""); err == nil {
		t.Fatal("loadTLSConfig accepted certificate without key")
	}
}

func TestEtcdStoreImplementsBulkObjectDeleter(t *testing.T) {
	t.Parallel()

	if _, ok := any((*Store)(nil)).(store.BulkObjectDeleter); !ok {
		t.Error("etcd store does not implement store.BulkObjectDeleter")
	}
}

func TestDeleteObjectsRemovesOnlyTheKeysGiven(t *testing.T) {
	s := openEtcd(t)
	ctx := context.Background()

	keep := store.ObjectKey{Tenant: "default", Kind: "Route", Name: "keep"}
	var doomed []store.ObjectKey
	for i := range 3 {
		doomed = append(doomed, store.ObjectKey{Tenant: "default", Kind: "Route", Name: fmt.Sprintf("drop-%d", i)})
	}
	for _, key := range append([]store.ObjectKey{keep}, doomed...) {
		if _, err := s.PutObject(ctx, store.Object{Key: key, Data: []byte(`{}`)}); err != nil {
			t.Fatalf("seed %s: %v", key.Name, err)
		}
	}

	removed, err := s.DeleteObjects(ctx, doomed)
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != len(doomed) {
		t.Errorf("removed = %d, want %d", removed, len(doomed))
	}
	for _, key := range doomed {
		if _, err := s.GetObject(ctx, key); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("%s survived the delete: %v", key.Name, err)
		}
	}
	if _, err := s.GetObject(ctx, keep); err != nil {
		t.Errorf("keep was removed but was not asked for: %v", err)
	}
}

// etcd caps the number of operations in one transaction, so a prune of a large
// store has to be split. Every batch must still land, and keys already gone
// from an earlier interrupted run must not fail the run that follows.
func TestDeleteObjectsSpansMoreKeysThanOneTransactionHolds(t *testing.T) {
	s := openEtcd(t)
	ctx := context.Background()

	const count = txnOpLimit + 17
	keys := make([]store.ObjectKey, 0, count)
	for i := range count {
		key := store.ObjectKey{Tenant: "default", Kind: "Route", Name: fmt.Sprintf("bulk-%03d", i)}
		if _, err := s.PutObject(ctx, store.Object{Key: key, Data: []byte(`{}`)}); err != nil {
			t.Fatalf("seed %s: %v", key.Name, err)
		}
		keys = append(keys, key)
	}
	keys = append(keys, store.ObjectKey{Tenant: "default", Kind: "Route", Name: "never-existed"})

	removed, err := s.DeleteObjects(ctx, keys)
	if err != nil {
		t.Fatalf("delete objects: %v", err)
	}
	if removed != count {
		t.Errorf("removed = %d, want %d (absent keys must not be counted)", removed, count)
	}
	left, err := s.ListObjects(ctx, "default", "Route")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(left) != 0 {
		t.Errorf("%d Route objects survived the bulk delete", len(left))
	}
}

func TestFencedBulkDeleteUsesOneTerm(t *testing.T) {
	s := openEtcd(t)
	ctx := context.Background()
	lease, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: "controller", Holder: "active", TTL: time.Minute})
	if err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	calls := 0
	writer := store.FencedFunc(s, s, func() store.FenceToken {
		calls++
		return store.FenceToken{Name: lease.Name, Holder: lease.Holder, Token: lease.Token}
	})
	if n, err := store.DeleteObjects(ctx, writer, nil); n != 0 || err != nil || calls != 0 {
		t.Fatalf("empty batch: removed=%d calls=%d err=%v", n, calls, err)
	}
	key := store.ObjectKey{Tenant: "default", Kind: "test", Name: "one"}
	if _, err := s.PutObject(ctx, store.Object{Key: key}); err != nil {
		t.Fatal(err)
	}
	if n, err := store.DeleteObjects(ctx, writer, []store.ObjectKey{key, key}); err != nil || n != 1 || calls != 1 {
		t.Fatalf("removed=%d calls=%d err=%v", n, calls, err)
	}
	if err := s.ReleaseLease(ctx, store.LeaseRequest{Name: lease.Name, Holder: lease.Holder, Token: lease.Token}); err != nil {
		t.Fatal(err)
	}
	if n, err := store.DeleteObjects(ctx, writer, []store.ObjectKey{key}); n != 0 || !errors.Is(err, store.ErrConflict) {
		t.Fatalf("expired term: removed=%d err=%v", n, err)
	}
}

// Cancel after the first delete was confirmed, before a second can commit.
type cancelSecondTxn struct {
	clientv3.KV
	cancel context.CancelFunc
	calls  int
}

func (kv *cancelSecondTxn) Txn(ctx context.Context) clientv3.Txn {
	kv.calls++
	if kv.calls == 2 {
		kv.cancel()
	}
	return kv.KV.Txn(ctx)
}

func TestFencedBulkDeleteReturnsConfirmedCount(t *testing.T) {
	s := openEtcd(t)
	ctx := context.Background()
	lease, ok, err := s.AcquireLease(ctx, store.LeaseRequest{Name: "leader", Holder: "one", TTL: time.Minute})
	if err != nil || !ok {
		t.Fatalf("acquire: %v %v", ok, err)
	}
	writer := store.Fenced(s, s, lease.Name, lease.Holder, lease.Token)
	batchSize := s.MaxTransactionChanges()
	keys := make([]store.ObjectKey, batchSize+1)
	for i := range keys {
		keys[i] = store.ObjectKey{Tenant: "default", Kind: "test", Name: fmt.Sprintf("k-%03d", i)}
		if _, err := writer.PutObject(ctx, store.Object{Key: keys[i]}); err != nil {
			t.Fatal(err)
		}
	}
	deleteCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.client.KV = &cancelSecondTxn{KV: s.client.KV, cancel: cancel}
	if n, err := store.DeleteObjects(deleteCtx, writer, keys); n != batchSize || !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted batch: removed=%d want=%d err=%v", n, batchSize, err)
	}
	if n, err := store.DeleteObjects(ctx, writer, keys); n != 1 || err != nil {
		t.Fatalf("retry: removed=%d err=%v", n, err)
	}
}

func TestEtcdRevisionWatchBackpressure(t *testing.T) {
	s := openEtcd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	batches, err := s.WatchRevisions(ctx, "default", "Burst")
	if err != nil {
		t.Fatal(err)
	}
	const total = revisionWatchBuffer + 40
	writeDone := make(chan error, 1)
	go func() {
		for i := range total {
			if _, err := s.PutObject(ctx, store.Object{
				Key:  store.ObjectKey{Tenant: "default", Kind: "Burst", Name: fmt.Sprintf("b-%03d", i)},
				Data: []byte("v"),
			}); err != nil {
				writeDone <- err
				return
			}
		}
		writeDone <- nil
	}()
	// Pause consumer so the channel fills and applies backpressure without dropping.
	time.Sleep(300 * time.Millisecond)
	received := 0
	for received < total {
		select {
		case _, ok := <-batches:
			if !ok {
				t.Fatalf("watch closed early after %d/%d batches", received, total)
			}
			received++
		case <-ctx.Done():
			t.Fatalf("timed out after %d/%d batches", received, total)
		}
	}
	if err := <-writeDone; err != nil {
		t.Fatalf("writer error: %v", err)
	}
}
