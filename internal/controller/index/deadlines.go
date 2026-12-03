package index

import (
	"maps"
	"time"

	"github.com/fastabc/fastmesh/store"
)

// deadlineShards is an immutable, per-service copy-on-write deadline index.
type deadlineShards map[string]map[store.ObjectKey]time.Time

func (d deadlineShards) get(service string, key store.ObjectKey) (time.Time, bool) {
	if len(d) == 0 {
		return time.Time{}, false
	}
	t, ok := d[service][key]
	return t, ok
}

// withUpdates returns a new index sharing every untouched service shard.
func (d deadlineShards) withUpdates(updates map[string]map[store.ObjectKey]time.Time) deadlineShards {
	if len(updates) == 0 {
		return d
	}
	next := make(deadlineShards, len(d)+len(updates))
	maps.Copy(next, d)
	for service, changed := range updates {
		shard := make(map[store.ObjectKey]time.Time, len(d[service])+len(changed))
		maps.Copy(shard, d[service])
		maps.Copy(shard, changed)
		next[service] = shard
	}
	return next
}

// withChanges applies per-service updates and deletions while sharing untouched shards.
func (d deadlineShards) withChanges(updates map[string]map[store.ObjectKey]time.Time, deletes map[string][]store.ObjectKey) deadlineShards {
	if len(updates) == 0 && len(deletes) == 0 {
		return d
	}
	next := make(deadlineShards, len(d)+len(updates))
	maps.Copy(next, d)
	touched := make(map[string]struct{}, len(updates)+len(deletes))
	for service := range updates {
		touched[service] = struct{}{}
	}
	for service := range deletes {
		touched[service] = struct{}{}
	}
	for service := range touched {
		shard := make(map[store.ObjectKey]time.Time, len(d[service])+len(updates[service]))
		maps.Copy(shard, d[service])
		for _, key := range deletes[service] {
			delete(shard, key)
		}
		maps.Copy(shard, updates[service])
		if len(shard) == 0 {
			delete(next, service)
		} else {
			next[service] = shard
		}
	}
	return next
}
