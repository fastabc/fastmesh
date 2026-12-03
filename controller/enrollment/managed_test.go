package enrollment

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestManagedIdentityJSONRoundTrip(t *testing.T) {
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
		t.Fatalf("unexpected region field in json: %s", encoded)
	}

	var decoded ManagedIdentity
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("unmarshal cell: %v", err)
	}
	if decoded != in {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", decoded, in)
	}
}
