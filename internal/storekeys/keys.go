// Package storekeys centralizes control-plane object storage keys.
package storekeys

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/fastabc/fastmesh/model"
	"github.com/fastabc/fastmesh/store"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

// StoreSchemaKind is the system-tenant kind storing the control-plane schema version marker.
const StoreSchemaKind = "StoreSchema"

// StoreSchema identifies the control-plane store schema version marker.
func StoreSchema() store.ObjectKey {
	return store.ObjectKey{Tenant: model.SystemTenant, Kind: StoreSchemaKind, Name: "current"}
}

// Node identifies an enrolled-node record.
func Node(nodeID string) store.ObjectKey {
	return store.ObjectKey{Tenant: model.SystemTenant, Kind: model.NodeKind, Name: nodeID}
}

// Endpoint identifies one endpoint lease record.
func Endpoint(tenant, service string, owner spiffeid.ID, instance string) store.ObjectKey {
	sum := sha256.Sum256([]byte(owner.String() + "\n" + instance))
	return store.ObjectKey{Tenant: tenant, Kind: model.EndpointKind, Name: service + "-" + hex.EncodeToString(sum[:])}
}
