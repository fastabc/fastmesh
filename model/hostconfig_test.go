package model

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
)

func TestHostConfigTypeURL(t *testing.T) {
	u := HostConfigTypeURL("fastgate.proxy.v1")
	if u != "fastmesh.hostconfig.v1.fastgate.proxy.v1" {
		t.Fatalf("unexpected typeURL: %q", u)
	}
	ns, ok := ParseHostConfigTypeURL(u)
	if !ok || ns != "fastgate.proxy.v1" {
		t.Fatalf("ParseHostConfigTypeURL(%q) = (%q, %v)", u, ns, ok)
	}
	for _, bad := range []string{"", PlanTypeURL, "fastmesh.hostconfig.v1.", "fastmesh.hostconfig.v1.a/b", "fastmesh.hostconfig.v1.a b"} {
		if _, ok := ParseHostConfigTypeURL(bad); ok {
			t.Fatalf("expected ParseHostConfigTypeURL(%q) to fail", bad)
		}
	}
}

func TestHostConfigValidate(t *testing.T) {
	valid := HostConfig{
		Tenant:        "default",
		Namespace:     "fastgate.proxy.v1",
		Name:          "base",
		Cell:          "us-west",
		LabelSelector: map[string]string{"tier": "edge"},
		NodeID:        "node-1",
		ContentType:   "application/json",
		Payload:       []byte(`{"timeout_ms":500}`),
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}

	cases := []struct {
		name string
		mod  func(*HostConfig)
		want error
	}{
		{"empty tenant", func(c *HostConfig) { c.Tenant = "" }, ErrInvalid},
		{"empty namespace", func(c *HostConfig) { c.Namespace = "" }, ErrInvalid},
		{"bad namespace", func(c *HostConfig) { c.Namespace = "a/b" }, ErrInvalid},
		{"empty name", func(c *HostConfig) { c.Name = "" }, ErrInvalid},
		{"bad cell", func(c *HostConfig) { c.Cell = "us west" }, ErrInvalid},
		{"bad node_id", func(c *HostConfig) { c.NodeID = "n/1" }, ErrInvalid},
		{"empty label key", func(c *HostConfig) { c.LabelSelector = map[string]string{"": "v"} }, ErrInvalid},
		{"empty label val", func(c *HostConfig) { c.LabelSelector = map[string]string{"k": ""} }, ErrInvalid},
		{"bad merge mode", func(c *HostConfig) { c.MergeMode = "patch" }, ErrInvalid},
		{"oversized payload", func(c *HostConfig) { c.Payload = make([]byte, MaxHostConfigPayloadBytes+1) }, ErrHostConfigTooLarge},
	}
	for _, tc := range cases {
		c := valid.Clone()
		tc.mod(&c)
		if err := c.Validate(); !errors.Is(err, tc.want) {
			t.Fatalf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestMergeHostConfigsFourLevelPrecedence(t *testing.T) {
	// Deliberately provide layers in scrambled order to verify deterministic sorting:
	// Tenant -> Cell -> LabelSelector (fewer keys -> more keys) -> NodeID.
	layers := []HostConfig{
		{
			Tenant:      "default",
			Namespace:   "fastgate.proxy.v1",
			Name:        "node-override",
			NodeID:      "node-42",
			ContentType: "application/json",
			Payload:     []byte(`{"rate_limit":999,"nested":{"d":4},"remove_me":null}`),
		},
		{
			Tenant:        "default",
			Namespace:     "fastgate.proxy.v1",
			Name:          "label-edge-vip",
			LabelSelector: map[string]string{"tier": "edge", "vip": "true"},
			ContentType:   "application/json",
			Payload:       []byte(`{"rate_limit":500,"nested":{"c":3}}`),
		},
		{
			Tenant:      "default",
			Namespace:   "fastgate.proxy.v1",
			Name:        "cell-us-west",
			Cell:        "us-west",
			ContentType: "application/json",
			Payload:     []byte(`{"timeout_ms":1500,"nested":{"b":2},"rate_limit":200}`),
		},
		{
			Tenant:        "default",
			Namespace:     "fastgate.proxy.v1",
			Name:          "label-edge",
			LabelSelector: map[string]string{"tier": "edge"},
			ContentType:   "application/json",
			Payload:       []byte(`{"rate_limit":300,"nested":{"b":20}}`),
		},
		{
			Tenant:      "default",
			Namespace:   "fastgate.proxy.v1",
			Name:        "tenant-default",
			ContentType: "application/json",
			Payload:     []byte(`{"timeout_ms":3000,"rate_limit":100,"remove_me":"yes","nested":{"a":1,"b":1}}`),
		},
	}

	labels := map[string]string{"tier": "edge", "vip": "true"}
	var matched []HostConfig
	for _, cfg := range layers {
		if cfg.Matches("default", "us-west", "node-42", labels) {
			matched = append(matched, cfg)
		}
	}
	if len(matched) != len(layers) {
		t.Fatalf("expected all %d layers to match, got %d", len(layers), len(matched))
	}

	payload, ct, names, err := MergeHostConfigs(matched)
	if err != nil {
		t.Fatalf("MergeHostConfigs: %v", err)
	}
	if ct != "application/json" {
		t.Fatalf("contentType = %q", ct)
	}
	wantNames := []string{"tenant-default", "cell-us-west", "label-edge", "label-edge-vip", "node-override"}
	if len(names) != len(wantNames) {
		t.Fatalf("matched names = %v, want %v", names, wantNames)
	}
	for i := range wantNames {
		if names[i] != wantNames[i] {
			t.Fatalf("matched names[%d] = %q, want %q (all: %v)", i, names[i], wantNames[i], names)
		}
	}

	var got map[string]any
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatalf("unmarshal merged payload: %v", err)
	}
	if got["timeout_ms"] != float64(1500) {
		t.Fatalf("timeout_ms = %v, want 1500", got["timeout_ms"])
	}
	if got["rate_limit"] != float64(999) {
		t.Fatalf("rate_limit = %v, want 999", got["rate_limit"])
	}
	if _, exists := got["remove_me"]; exists {
		t.Fatalf("expected remove_me to be deleted by null patch, got %v", got["remove_me"])
	}
	nested, ok := got["nested"].(map[string]any)
	if !ok {
		t.Fatalf("nested = %T", got["nested"])
	}
	if nested["a"] != float64(1) || nested["b"] != float64(20) || nested["c"] != float64(3) || nested["d"] != float64(4) {
		t.Fatalf("unexpected nested merge result: %v", nested)
	}
}

func TestMergeHostConfigsBinaryAndReplaceMode(t *testing.T) {
	// Binary / Protobuf payloads replace lower layers wholesale.
	binA := []byte{0x0a, 0x03, 'f', 'o', 'o'}
	binB := []byte{0x0a, 0x03, 'b', 'a', 'r'}
	payload, ct, _, err := MergeHostConfigs([]HostConfig{
		{Tenant: "default", Namespace: "pb.v1", Name: "base", ContentType: "application/x-protobuf", Payload: binA},
		{Tenant: "default", Namespace: "pb.v1", Name: "cell", Cell: "c1", ContentType: "application/x-protobuf", Payload: binB},
	})
	if err != nil {
		t.Fatalf("binary merge: %v", err)
	}
	if ct != "application/x-protobuf" || !bytes.Equal(payload, binB) {
		t.Fatalf("binary merge got (%q, %x), want %x", ct, payload, binB)
	}

	// Explicit MergeMode="replace" replaces JSON instead of merging.
	payload, _, _, err = MergeHostConfigs([]HostConfig{
		{Tenant: "default", Namespace: "app.v1", Name: "base", Payload: []byte(`{"a":1,"b":2}`)},
		{Tenant: "default", Namespace: "app.v1", Name: "node", NodeID: "n1", MergeMode: HostConfigMergeReplace, Payload: []byte(`{"c":3}`)},
	})
	if err != nil {
		t.Fatalf("replace mode: %v", err)
	}
	if string(payload) != `{"c":3}` {
		t.Fatalf("replace mode got %s, want {\"c\":3}", payload)
	}
}
