package model

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const (
	HostConfigKind          = "mesh.HostConfig"
	HostConfigTypeURLPrefix = "fastmesh.hostconfig.v1"

	// MaxHostConfigPayloadBytes bounds a single HostConfig or merged snapshot
	// payload (4 MiB default) so large application configs cannot saturate the
	// control stream.
	MaxHostConfigPayloadBytes = 4 << 20
	// MaxHostConfigEnvelopeBytes bounds the complete protobuf DiscoveryResponse
	// for a HostConfig snapshot, including base64 encoding and cert chains.
	MaxHostConfigEnvelopeBytes = 6 << 20

	HostConfigMergeAuto    = ""
	HostConfigMergeReplace = "replace"
)

// ErrHostConfigTooLarge is returned when a HostConfig payload or merged result
// exceeds MaxHostConfigPayloadBytes.
var ErrHostConfigTooLarge = errors.New("mesh: host config size limit exceeded")

// HostConfigTypeURL returns the domain-separated Discovery TypeURL and
// spiffe.Envelope payloadType for namespace.
func HostConfigTypeURL(namespace string) string {
	return HostConfigTypeURLPrefix + "." + namespace
}

// ParseHostConfigTypeURL extracts the namespace from a HostConfig TypeURL.
func ParseHostConfigTypeURL(typeURL string) (string, bool) {
	ns, ok := strings.CutPrefix(typeURL, HostConfigTypeURLPrefix+".")
	if !ok || !ExactName(ns) {
		return "", false
	}
	return ns, true
}

// HostConfig is a scoped, opaque configuration layer owned by a host
// application under Namespace. Matching layers are merged in precedence order:
// Tenant -> Cell -> LabelSelector -> NodeID (higher specificity wins).
type HostConfig struct {
	Tenant        string            `json:"tenant"`
	Namespace     string            `json:"namespace"`
	Name          string            `json:"name"`
	Cell          string            `json:"cell,omitempty"`
	LabelSelector map[string]string `json:"label_selector,omitempty"`
	NodeID        string            `json:"node_id,omitempty"`
	Priority      int               `json:"priority,omitempty"`
	MergeMode     string            `json:"merge_mode,omitempty"`
	ContentType   string            `json:"content_type,omitempty"`
	Payload       []byte            `json:"payload"`
}

// Validate checks static invariants of a HostConfig object.
func (c HostConfig) Validate() error {
	if !ExactName(c.Tenant) || !ExactName(c.Namespace) || !ExactName(c.Name) {
		return ErrInvalid
	}
	if c.Cell != "" && !ExactName(c.Cell) {
		return ErrInvalid
	}
	if c.NodeID != "" && !ExactName(c.NodeID) {
		return ErrInvalid
	}
	for k, v := range c.LabelSelector {
		if k == "" || v == "" {
			return ErrInvalid
		}
	}
	switch c.MergeMode {
	case "", "auto", HostConfigMergeReplace:
	default:
		return ErrInvalid
	}
	if len(c.Payload) > MaxHostConfigPayloadBytes {
		return ErrHostConfigTooLarge
	}
	return nil
}

// ScopeRank returns the four-level override precedence rank:
// 0 = Tenant, 1 = Cell, 2 = LabelSelector, 3 = NodeID.
func (c HostConfig) ScopeRank() int {
	switch {
	case c.NodeID != "":
		return 3
	case len(c.LabelSelector) > 0:
		return 2
	case c.Cell != "":
		return 1
	default:
		return 0
	}
}

// Matches reports whether this HostConfig layer applies to the target node.
func (c HostConfig) Matches(tenant, cell, nodeID string, labels map[string]string) bool {
	if c.Tenant != tenant {
		return false
	}
	if c.NodeID != "" && c.NodeID != nodeID {
		return false
	}
	if c.Cell != "" && c.Cell != cell {
		return false
	}
	for k, v := range c.LabelSelector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

// Clone returns a deep copy of c.
func (c HostConfig) Clone() HostConfig {
	out := c
	if c.LabelSelector != nil {
		out.LabelSelector = maps.Clone(c.LabelSelector)
	}
	if c.Payload != nil {
		out.Payload = append([]byte(nil), c.Payload...)
	}
	return out
}

// HostConfigSnapshot is the compiled, per-node configuration snapshot signed
// with spiffe.Envelope and delivered over discoveryv1.
type HostConfigSnapshot struct {
	Tenant         string      `json:"tenant"`
	Namespace      string      `json:"namespace"`
	NodeID         string      `json:"node_id"`
	WorkloadID     spiffeid.ID `json:"workload_id"`
	InputRevision  int64       `json:"input_revision"`
	Revision       string      `json:"revision"`
	ContentType    string      `json:"content_type,omitempty"`
	Payload        []byte      `json:"payload,omitempty"`
	MatchedConfigs []string    `json:"matched_configs,omitempty"`
	IssuedAt       time.Time   `json:"issued_at"`
}

// Valid checks the authenticated snapshot invariants.
func (s HostConfigSnapshot) Valid() bool {
	return ExactName(s.Tenant) &&
		ExactName(s.Namespace) &&
		s.NodeID != "" &&
		!s.WorkloadID.IsZero() &&
		s.InputRevision >= 0 &&
		s.Revision != "" &&
		len(s.Payload) <= MaxHostConfigPayloadBytes
}

// MergeHostConfigs sorts matching HostConfig layers by precedence
// (Tenant -> Cell -> LabelSelector -> NodeID, breaking ties by selector
// cardinality, Priority, and Name) and merges their payloads.
//
// In default ("auto") mode, when both the accumulated payload and the overlay
// payload are JSON objects, RFC 7396 JSON Merge Patch semantics are applied so
// higher-precedence scopes only need to declare overridden keys. Non-JSON
// payloads (such as Protobuf or binary) or layers with MergeMode="replace"
// replace the lower-precedence payload wholesale.
func MergeHostConfigs(configs []HostConfig) (payload []byte, contentType string, matchedNames []string, err error) {
	if len(configs) == 0 {
		return nil, "", nil, nil
	}
	ordered := make([]HostConfig, len(configs))
	copy(ordered, configs)
	slices.SortFunc(ordered, func(a, b HostConfig) int {
		if d := cmp.Compare(a.ScopeRank(), b.ScopeRank()); d != 0 {
			return d
		}
		if d := cmp.Compare(len(a.LabelSelector), len(b.LabelSelector)); d != 0 {
			return d
		}
		if d := cmp.Compare(a.Priority, b.Priority); d != 0 {
			return d
		}
		return cmp.Compare(a.Name, b.Name)
	})

	matchedNames = make([]string, 0, len(ordered))
	var acc []byte
	for _, layer := range ordered {
		matchedNames = append(matchedNames, layer.Name)
		if layer.ContentType != "" {
			contentType = layer.ContentType
		}
		if len(acc) == 0 || layer.MergeMode == HostConfigMergeReplace {
			acc = append([]byte(nil), layer.Payload...)
		} else if merged, ok := tryJSONMergePatch(acc, layer.Payload); ok {
			acc = merged
		} else {
			acc = append([]byte(nil), layer.Payload...)
		}
		if len(acc) > MaxHostConfigPayloadBytes {
			return nil, "", nil, ErrHostConfigTooLarge
		}
	}
	return acc, contentType, matchedNames, nil
}

func tryJSONMergePatch(base, patch []byte) ([]byte, bool) {
	bTrim := bytes.TrimSpace(base)
	pTrim := bytes.TrimSpace(patch)
	if len(bTrim) == 0 || bTrim[0] != '{' || len(pTrim) == 0 || pTrim[0] != '{' {
		return nil, false
	}
	var baseObj map[string]any
	if err := json.Unmarshal(bTrim, &baseObj); err != nil || baseObj == nil {
		return nil, false
	}
	var patchObj map[string]any
	if err := json.Unmarshal(pTrim, &patchObj); err != nil || patchObj == nil {
		return nil, false
	}
	mergeJSONObjects(baseObj, patchObj)
	out, err := json.Marshal(baseObj)
	if err != nil {
		return nil, false
	}
	return out, true
}

func mergeJSONObjects(dst, patch map[string]any) {
	for k, v := range patch {
		if v == nil {
			delete(dst, k)
			continue
		}
		patchMap, patchIsObj := v.(map[string]any)
		if patchIsObj {
			if dstMap, dstIsObj := dst[k].(map[string]any); dstIsObj && dstMap != nil {
				mergeJSONObjects(dstMap, patchMap)
				continue
			}
			cloned := make(map[string]any, len(patchMap))
			mergeJSONObjects(cloned, patchMap)
			dst[k] = cloned
			continue
		}
		dst[k] = v
	}
}
