package snapshot

// EnvelopeVersion is the current persisted and wire envelope version.
const EnvelopeVersion = 1

// SignedEnvelope is the single authoritative wire and persisted payload for a
// signed mesh plan. Exact authenticated bytes are preserved through journal and
// last-good recovery without keeping a second parsed copy on disk.
type SignedEnvelope struct {
	Version      int       `json:"version"`
	TypeURL      string    `json:"type_url"`
	TopologyHash string    `json:"topology_hash"`
	Body         []byte    `json:"body"`
	Signature    Signature `json:"signature"`
}
