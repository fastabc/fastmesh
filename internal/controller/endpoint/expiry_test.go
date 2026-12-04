package endpoint_test

import (
	"context"
	"encoding/json"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"testing"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/compiler"
	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/store/memory"
)

func TestExpireObjectPreservesTombstoneNodeID(t *testing.T) {
	t.Parallel()

	s := memory.New()
	session, req := seed(t, s)
	now := time.Now().UTC()
	m := endpoint.Manager{
		Objects: s,
		CanBind: testCanBindFromViewer(s),
		TTL:     time.Second,
		Now:     func() time.Time { return now },
	}
	if _, err := m.Register(context.Background(), session, req); err != nil {
		t.Fatal(err)
	}
	key := storekeys.Endpoint(session.Tenant, req.Service, session.WorkloadID, req.InstanceID)
	obj, err := s.GetObject(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}

	now = now.Add(2 * time.Second)
	if err := m.ExpireObject(context.Background(), obj); err != nil {
		t.Fatalf("ExpireObject: %v", err)
	}
	after, err := s.GetObject(context.Background(), key)
	if err != nil {
		t.Fatalf("GetObject after expiry: %v", err)
	}
	var record compiler.EndpointRecord
	if err := json.Unmarshal(after.Data, &record); err != nil {
		t.Fatal(err)
	}
	if record.RemovedAt.IsZero() {
		t.Fatal("expected tombstone RemovedAt to be set")
	}
	if record.NodeID != session.NodeID {
		t.Fatalf("tombstone NodeID=%q, want %q", record.NodeID, session.NodeID)
	}
}
