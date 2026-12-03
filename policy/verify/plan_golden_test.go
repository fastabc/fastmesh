package verify

import (
	"bytes"
	"testing"

	"github.com/fastabc/fastmesh/model"
)

// TestPlanBodySigningPayloadGolden freezes the DSSEv1 PAE byte layout for
// signed plan payloads across upcoming refactors.
func TestPlanBodySigningPayloadGolden(t *testing.T) {
	body := []byte(`{"tenant":"default","node_id":"node-1"}`)
	got, err := PlanBodySigningPayload(model.PlanTypeURL, body)
	if err != nil {
		t.Fatalf("PlanBodySigningPayload failed: %v", err)
	}
	want := []byte("DSSEv1 16 fastmesh.plan.v1 39 " + `{"tenant":"default","node_id":"node-1"}`)
	if !bytes.Equal(got, want) {
		t.Fatalf("signing payload = %q, want %q", got, want)
	}
}
