package enrollment

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestManagedIdentityJSONCellAndLegacyRegion(t *testing.T) {
	in := ManagedIdentity{
		NodeName:   "payments-01",
		WorkloadID: "spiffe://example.org/workload/payments",
		Cell:       "cell-a",
	}
	encoded, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"cell":"cell-a"`) {
		t.Fatalf("expected cell field in json, got %s", encoded)
	}
	if strings.Contains(string(encoded), `"region"`) {
		t.Fatalf("unexpected legacy region field in json: %s", encoded)
	}

	var decoded ManagedIdentity
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal cell: %v", err)
	}
	if decoded != in {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded, in)
	}

	// Legacy persisted records storing cell under "region" still decode into Cell.
	legacy := []byte(`{"node_name":"payments-01","workload_id":"spiffe://example.org/workload/payments","region":"cell-legacy"}`)
	var fromLegacy ManagedIdentity
	if err := json.Unmarshal(legacy, &fromLegacy); err != nil {
		t.Fatalf("unmarshal legacy region: %v", err)
	}
	if fromLegacy.Cell != "cell-legacy" {
		t.Fatalf("expected legacy region to decode into Cell, got %+v", fromLegacy)
	}

	// When both are present, "cell" takes precedence over legacy "region".
	both := []byte(`{"node_name":"payments-01","workload_id":"spiffe://example.org/workload/payments","cell":"cell-new","region":"cell-old"}`)
	var fromBoth ManagedIdentity
	if err := json.Unmarshal(both, &fromBoth); err != nil {
		t.Fatalf("unmarshal both: %v", err)
	}
	if fromBoth.Cell != "cell-new" {
		t.Fatalf("expected cell to take precedence, got %+v", fromBoth)
	}
}
