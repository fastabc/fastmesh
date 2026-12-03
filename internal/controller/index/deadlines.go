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

// withChanges applies ordered per-service deadline mutations (zero time deletes)
// while sharing untouched shards.
func (d deadlineShards) withChanges(changes map[string]map[store.ObjectKey]time.Time) deadlineShards {
	if len(changes) == 0 {
		return d
	}
	next := make(deadlineShards, len(d)+len(changes))
	maps.Copy(next, d)
	for service, mutated := range changes {
		shard := make(map[store.ObjectKey]time.Time, len(d[service])+len(mutated))
		maps.Copy(shard, d[service])
		for key, deadline := range mutated {
			if deadline.IsZero() {
				delete(shard, key)
			} else {
				shard[key] = deadline
			}
		}
		if len(shard) == 0 {
			delete(next, service)
		} else {
			next[service] = shard
		}
	}
	return next
}
