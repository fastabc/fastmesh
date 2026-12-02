// Package nodesession defines the authenticated node session shared across
// controller admission, plan compilation, verification, and node dataplane.
package nodesession

import "github.com/spiffe/go-spiffe/v2/spiffeid"

// Session is established by controller admission from an enrolled node and
// its authenticated mTLS peer. It must never be decoded from an RPC body.
type Session struct {
	Tenant   string
	NodeID   string
	Workload spiffeid.ID
}
