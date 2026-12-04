package controller

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/internal/controller/endpoint"
	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

func (c *Controller) DisableNode(ctx context.Context, id string) error {
	unchanged := errors.New("node already disabled")
	_, err := store.UpdateJSON(ctx, c.objects, storekeys.Node(id), 32, func(n *model.Node, exists bool) error {
		if !exists {
			return store.ErrNotFound
		}
		if n.Intent == model.IntentDisabled {
			return unchanged
		}
		*n = model.ApplyNodeIntent(*n, model.IntentDisabled, nil)
		return nil
	})
	if errors.Is(err, unchanged) {
		return nil
	}
	return err
}

// RevokeNode first disables the node's control-plane sessions, then removes its endpoints and node.
// Retrying after a partial cleanup is safe. Other nodes of the same workload
// keep their independently registered endpoints.
func (c *Controller) RevokeNode(ctx context.Context, id string) error {
	if err := c.DisableNode(ctx, id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	for range 8 {
		obj, err := c.objects.GetObject(ctx, storekeys.Node(id))
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		var n model.Node
		if err = json.Unmarshal(obj.Data, &n); err != nil {
			return err
		}
		if n.Tenant == "" {
			n.Tenant = model.DefaultTenant
		}
		if err = c.removeNodeEndpoints(ctx, n); err != nil {
			return err
		}
		err = store.DeleteObjectIfVersion(ctx, c.objects, obj.Key, obj.ResourceVersion)
		if err == nil || errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if !errors.Is(err, store.ErrConflict) {
			return err
		}
		if _, fenced := store.LeaderHint(err); fenced {
			return err
		}
	}
	return store.ErrConflict
}
func (c *Controller) removeNodeEndpoints(ctx context.Context, n model.Node) error {
	objects, err := c.objects.ListObjects(ctx, n.Tenant, model.EndpointKind)
	if err != nil {
		return err
	}
	for _, obj := range objects {
		var r endpoint.Record
		if json.Unmarshal(obj.Data, &r) != nil || r.NodeID != n.ID {
			continue
		}
		if err := deleteObjectIfMatches(ctx, c.objects, obj.Key, obj.ResourceVersion, func(latest store.Object) bool {
			var latestRec endpoint.Record
			return json.Unmarshal(latest.Data, &latestRec) == nil && latestRec.NodeID == n.ID
		}); err != nil {
			return err
		}
	}
	return nil
}

func deleteObjectIfMatches(
	ctx context.Context,
	objects store.ObjectStore,
	key store.ObjectKey,
	version int64,
	match func(store.Object) bool,
) error {
	for range 8 {
		err := store.DeleteObjectIfVersion(ctx, objects, key, version)
		if err == nil || errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if !errors.Is(err, store.ErrConflict) {
			return err
		}
		if _, fenced := store.LeaderHint(err); fenced {
			return err
		}
		latest, getErr := objects.GetObject(ctx, key)
		if errors.Is(getErr, store.ErrNotFound) {
			return nil
		}
		if getErr != nil {
			return getErr
		}
		if !match(latest) {
			return nil
		}
		version = latest.ResourceVersion
	}
	return store.ErrConflict
}
func (c *Controller) expireNode(ctx context.Context, obj store.Object) error {
	var n model.Node
	if err := json.Unmarshal(obj.Data, &n); err != nil {
		return err
	}
	if !n.Ephemeral {
		return nil
	}
	last := n.Status.LastContact
	if last.IsZero() {
		last = n.Status.OnboardedAt
	}
	if last.IsZero() || time.Since(last) < c.cfg.EphemeralTTL {
		return nil
	}
	// Atomically disable only the expired version. A newer authenticated contact
	// or operator update supersedes this scheduled task.
	if n.Intent != model.IntentDisabled {
		n = model.ApplyNodeIntent(n, model.IntentDisabled, nil)
		var err error
		obj.Data, err = json.Marshal(n)
		if err != nil {
			return err
		}
		if _, err = c.objects.PutObject(ctx, obj); err != nil {
			return err
		}
	}
	return c.RevokeNode(ctx, n.ID)
}
