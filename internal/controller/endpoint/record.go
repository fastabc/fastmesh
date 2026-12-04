package endpoint

import (
	"encoding/json"
	"time"

	"github.com/fastabc/fastmesh/internal/storekeys"
	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
)

// Record owns one instance's lease and generation fence. A tombstone
// retains a generation fence until its retention expires.
type Record struct {
	NodeID      string         `json:"node_id,omitempty"`
	Endpoint    model.Endpoint `json:"endpoint"`
	RemovedAt   time.Time      `json:"removed_at,omitempty"`
	RetainUntil time.Time      `json:"retain_until,omitempty"`
}

// Decode parses and validates a stored endpoint record object.
func Decode(obj store.Object) (Record, error) {
	var record Record
	if err := json.Unmarshal(obj.Data, &record); err != nil {
		return record, err
	}
	e := record.Endpoint
	if !model.ExactName(e.Tenant) || !model.ExactName(e.Service) || !model.ExactName(e.InstanceID) || e.Owner.IsZero() || e.Generation == 0 || obj.Key != storekeys.Endpoint(e.Tenant, e.Service, e.Owner, e.InstanceID) {
		return record, model.ErrInvalid
	}
	if !record.RemovedAt.IsZero() {
		if !record.RetainUntil.After(record.RemovedAt) {
			return record, model.ErrInvalid
		}
	} else if !model.ExactName(e.Port) || !e.Address.IsValid() || e.Address.Port() == 0 || e.Address.Addr().IsUnspecified() || e.Address.Addr().IsMulticast() || e.LeaseExpiresAt.IsZero() {
		return record, model.ErrInvalid
	}
	return record, nil
}

// Deadline schedules one persistent lease or retained tombstone.
func Deadline(obj store.Object) (time.Time, bool) {
	if obj.Key.Kind == model.EndpointKind {
		record, err := Decode(obj)
		if err != nil {
			return time.Time{}, false
		}
		if !record.RemovedAt.IsZero() {
			return record.RetainUntil, true
		}
		return record.Endpoint.LeaseExpiresAt, true
	}
	return time.Time{}, false
}
