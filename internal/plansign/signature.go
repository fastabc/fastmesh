package plansign

// Signature carries detached plan authenticity metadata.
type Signature struct {
	Algorithm string   `json:"algorithm"`
	KeyID     string   `json:"key_id,omitempty"`
	Value     []byte   `json:"value"`
	CertChain [][]byte `json:"cert_chain,omitempty"`
}
