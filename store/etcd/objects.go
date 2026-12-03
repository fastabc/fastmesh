package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/fastabc/fastmesh/internal/storeutil"
	"github.com/fastabc/fastmesh/store"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// GetObject satisfies store.ObjectStore.
func (s *Store) GetObject(ctx context.Context, key store.ObjectKey) (store.Object, error) {
	key = storeutil.NormalizeObjectKey(key)
	resp, err := s.client.Get(ctx, s.objectKey(key))
	if err != nil {
		return store.Object{}, err
	}
	if len(resp.Kvs) == 0 {
		return store.Object{}, store.ErrNotFound
	}
	return decodeObjectKV(resp.Kvs[0])
}

// ListObjects satisfies store.ObjectStore.
func (s *Store) ListObjects(ctx context.Context, tenantName, kind string) ([]store.Object, error) {
	prefix := s.objectListPrefix(tenantName, kind)
	resp, err := s.client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, err
	}
	scope := store.Range{Tenant: tenantName, Kind: kind}
	out := make([]store.Object, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		obj, err := decodeObjectKV(kv)
		if err != nil {
			return nil, err
		}
		if !scope.Matches(obj.Key) {
			continue
		}
		out = append(out, obj)
	}
	storeutil.SortObjects(out)
	return out, nil
}

// PutObject satisfies store.ObjectStore.
func (s *Store) PutObject(ctx context.Context, obj store.Object) (store.Object, error) {
	obj.Key = storeutil.NormalizeObjectKey(obj.Key)
	obj.UpdatedAt = time.Now().UTC()
	value, err := json.Marshal(storedObject{
		UpdatedAt: obj.UpdatedAt,
		Labels:    obj.Labels,
		Data:      obj.Data,
	})
	if err != nil {
		return store.Object{}, err
	}
	key := s.objectKey(obj.Key)
	var revision int64
	if obj.ResourceVersion != 0 {
		txn, err := s.client.Txn(ctx).
			If(clientv3.Compare(clientv3.ModRevision(key), "=", obj.ResourceVersion)).
			Then(clientv3.OpPut(key, string(value))).
			Commit()
		if err != nil {
			return store.Object{}, err
		}
		if !txn.Succeeded {
			return store.Object{}, store.ErrConflict
		}
		revision = txn.Header.Revision
	} else {
		resp, err := s.client.Put(ctx, key, string(value))
		if err != nil {
			return store.Object{}, err
		}
		revision = resp.Header.Revision
	}
	obj.ResourceVersion = revision
	return storeutil.CloneObject(obj), nil
}

// CreateObject satisfies store.AtomicObjectCreator.
func (s *Store) CreateObject(ctx context.Context, obj store.Object) (store.Object, error) {
	if obj.ResourceVersion != 0 {
		return store.Object{}, store.ErrConflict
	}
	obj.Key = storeutil.NormalizeObjectKey(obj.Key)
	obj.UpdatedAt = time.Now().UTC()
	value, err := json.Marshal(storedObject{
		UpdatedAt: obj.UpdatedAt,
		Labels:    obj.Labels,
		Data:      obj.Data,
	})
	if err != nil {
		return store.Object{}, err
	}
	key := s.objectKey(obj.Key)
	txn, err := s.client.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(value))).
		Commit()
	if err != nil {
		return store.Object{}, err
	}
	if !txn.Succeeded {
		return store.Object{}, store.ErrConflict
	}
	obj.ResourceVersion = txn.Header.Revision
	return storeutil.CloneObject(obj), nil
}

func (s fencedObjectStore) PutObject(ctx context.Context, obj store.Object) (store.Object, error) {
	token, err := s.fenceToken(ctx)
	if err != nil {
		return store.Object{}, err
	}
	obj.Key = storeutil.NormalizeObjectKey(obj.Key)
	obj.UpdatedAt = time.Now().UTC()
	value, err := json.Marshal(storedObject{
		UpdatedAt: obj.UpdatedAt,
		Labels:    obj.Labels,
		Data:      obj.Data,
	})
	if err != nil {
		return store.Object{}, err
	}
	key := s.objectKey(obj.Key)
	cmps := []clientv3.Cmp{
		clientv3.Compare(clientv3.LeaseValue(s.leaseKey(token.Name)), "=", token.Token),
	}
	if obj.ResourceVersion != 0 {
		cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(key), "=", obj.ResourceVersion))
	}
	txn, err := s.client.Txn(ctx).
		If(cmps...).
		Then(clientv3.OpPut(key, string(value))).
		Commit()
	if err != nil {
		return store.Object{}, err
	}
	if !txn.Succeeded {
		return store.Object{}, s.conflictError(ctx, token)
	}
	obj.ResourceVersion = txn.Header.Revision
	return storeutil.CloneObject(obj), nil
}

func (s fencedObjectStore) CreateObject(ctx context.Context, obj store.Object) (store.Object, error) {
	token, err := s.fenceToken(ctx)
	if err != nil {
		return store.Object{}, err
	}
	if obj.ResourceVersion != 0 {
		return store.Object{}, store.ErrConflict
	}
	obj.Key = storeutil.NormalizeObjectKey(obj.Key)
	obj.UpdatedAt = time.Now().UTC()
	value, err := json.Marshal(storedObject{
		UpdatedAt: obj.UpdatedAt,
		Labels:    obj.Labels,
		Data:      obj.Data,
	})
	if err != nil {
		return store.Object{}, err
	}
	key := s.objectKey(obj.Key)
	txn, err := s.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.LeaseValue(s.leaseKey(token.Name)), "=", token.Token),
			clientv3.Compare(clientv3.CreateRevision(key), "=", 0),
		).
		Then(clientv3.OpPut(key, string(value))).
		Commit()
	if err != nil {
		return store.Object{}, err
	}
	if !txn.Succeeded {
		return store.Object{}, s.conflictError(ctx, token)
	}
	obj.ResourceVersion = txn.Header.Revision
	return storeutil.CloneObject(obj), nil
}

// DeleteObject satisfies store.ObjectStore.
func (s *Store) DeleteObject(ctx context.Context, key store.ObjectKey) error {
	key = storeutil.NormalizeObjectKey(key)
	resp, err := s.client.Delete(ctx, s.objectKey(key))
	if err != nil {
		return err
	}
	if resp.Deleted == 0 {
		return store.ErrNotFound
	}
	return nil
}

// DeleteObjects satisfies store.BulkObjectDeleter.
//
// Batches are transactions only to save round trips - the deletes are
// independent and idempotent, so a run interrupted between batches is resumed
// by repeating it. Keys that are not present are skipped rather than reported.
func (s *Store) DeleteObjects(ctx context.Context, keys []store.ObjectKey) (int, error) {
	removed, batch := 0, s.deleteBatchSize()
	for start := 0; start < len(keys); start += batch {
		end := min(start+batch, len(keys))
		ops := make([]clientv3.Op, 0, end-start)
		for _, key := range keys[start:end] {
			ops = append(ops, clientv3.OpDelete(s.objectKey(storeutil.NormalizeObjectKey(key))))
		}
		txn, err := s.client.Txn(ctx).Then(ops...).Commit()
		if err != nil {
			return removed, err
		}
		for _, resp := range txn.Responses {
			removed += int(resp.GetResponseDeleteRange().GetDeleted())
		}
	}
	return removed, nil
}

// DeleteObjectIfVersion satisfies store.ConditionalObjectDeleter.
func (s *Store) DeleteObjectIfVersion(ctx context.Context, key store.ObjectKey, resourceVersion int64) error {
	if resourceVersion <= 0 {
		return store.ErrConflict
	}
	key = storeutil.NormalizeObjectKey(key)
	objectKey := s.objectKey(key)
	txn, err := s.client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(objectKey), "=", resourceVersion)).
		Then(clientv3.OpDelete(objectKey)).
		Else(clientv3.OpGet(objectKey)).
		Commit()
	if err != nil {
		return err
	}
	if !txn.Succeeded {
		if len(txn.Responses) > 0 && len(txn.Responses[0].GetResponseRange().GetKvs()) == 0 {
			return store.ErrNotFound
		}
		return store.ErrConflict
	}
	if len(txn.Responses) == 0 || txn.Responses[0].GetResponseDeleteRange().GetDeleted() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func (s fencedObjectStore) DeleteObject(ctx context.Context, key store.ObjectKey) error {
	token, err := s.fenceToken(ctx)
	if err != nil {
		return err
	}
	return s.deleteObjectWithToken(ctx, key, token)
}

// Hold one term across the entire operation, even if the elector is promoted again.
func (s fencedObjectStore) DeleteObjects(ctx context.Context, keys []store.ObjectKey) (int, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	token, err := s.fenceToken(ctx)
	if err != nil {
		return 0, err
	}
	fence := clientv3.Compare(clientv3.LeaseValue(s.leaseKey(token.Name)), "=", token.Token)
	removed, batch := 0, s.MaxTransactionChanges()
	for start := 0; start < len(keys); start += batch {
		end := min(start+batch, len(keys))
		ops := make([]clientv3.Op, 0, end-start)
		for _, key := range keys[start:end] {
			ops = append(ops, clientv3.OpDelete(s.objectKey(storeutil.NormalizeObjectKey(key))))
		}
		txn, err := s.client.Txn(ctx).If(fence).Then(ops...).Commit()
		if err != nil {
			return removed, err
		}
		if !txn.Succeeded {
			return removed, s.conflictError(ctx, token)
		}
		for _, resp := range txn.Responses {
			removed += int(resp.GetResponseDeleteRange().GetDeleted())
		}
	}
	return removed, nil
}

func (s fencedObjectStore) deleteObjectWithToken(ctx context.Context, key store.ObjectKey, token store.FenceToken) error {
	key = storeutil.NormalizeObjectKey(key)
	txn, err := s.client.Txn(ctx).
		If(clientv3.Compare(clientv3.LeaseValue(s.leaseKey(token.Name)), "=", token.Token)).
		Then(clientv3.OpDelete(s.objectKey(key))).
		Commit()
	if err != nil {
		return err
	}
	if !txn.Succeeded {
		return s.conflictError(ctx, token)
	}
	if len(txn.Responses) == 0 || txn.Responses[0].GetResponseDeleteRange().GetDeleted() == 0 {
		return store.ErrNotFound
	}
	return nil
}

func (s fencedObjectStore) DeleteObjectIfVersion(ctx context.Context, key store.ObjectKey, resourceVersion int64) error {
	if resourceVersion <= 0 {
		return store.ErrConflict
	}
	token, err := s.fenceToken(ctx)
	if err != nil {
		return err
	}
	key = storeutil.NormalizeObjectKey(key)
	objectKey := s.objectKey(key)
	txn, err := s.client.Txn(ctx).
		If(
			clientv3.Compare(clientv3.LeaseValue(s.leaseKey(token.Name)), "=", token.Token),
			clientv3.Compare(clientv3.ModRevision(objectKey), "=", resourceVersion),
		).
		Then(clientv3.OpDelete(objectKey)).
		Else(clientv3.OpGet(objectKey)).
		Commit()
	if err != nil {
		return err
	}
	if !txn.Succeeded {
		err := s.conflictError(ctx, token)
		var notLeader *store.NotLeaderError
		if errors.As(err, &notLeader) {
			return notLeader
		}
		if len(txn.Responses) > 0 && len(txn.Responses[0].GetResponseRange().GetKvs()) == 0 {
			return store.ErrNotFound
		}
		return err
	}
	if len(txn.Responses) == 0 || txn.Responses[0].GetResponseDeleteRange().GetDeleted() == 0 {
		return store.ErrNotFound
	}
	return nil
}
