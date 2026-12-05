package state

import (
	"bytes"
	"errors"
	"testing"

	"github.com/fastabc/fastmesh/identity/spiffe"
)

func TestHostConfigPersistenceAndAntiDowngrade(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if _, _, err := st.LoadHostConfig("fastgate.proxy.v1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("initial LoadHostConfig err=%v, want ErrNotFound", err)
	}

	env1 := spiffe.Envelope{
		PayloadType: "fastmesh.hostconfig.v1.fastgate.proxy.v1",
		Payload:     []byte(`{"rev":1}`),
		Algorithm:   "spiffe-x509-ed25519",
		Signature:   []byte{1, 2, 3},
	}
	if err := st.SaveHostConfig("fastgate.proxy.v1", 5, env1); err != nil {
		t.Fatalf("SaveHostConfig rev 5: %v", err)
	}
	gotEnv, gotRev, err := st.LoadHostConfig("fastgate.proxy.v1")
	if err != nil {
		t.Fatalf("LoadHostConfig: %v", err)
	}
	if gotRev != 5 || !bytes.Equal(gotEnv.Payload, env1.Payload) {
		t.Fatalf("loaded (%d, %s), want (5, %s)", gotRev, gotEnv.Payload, env1.Payload)
	}

	// Downgrade must be rejected.
	if err := st.SaveHostConfig("fastgate.proxy.v1", 4, env1); !errors.Is(err, ErrRevisionRegression) {
		t.Fatalf("downgrade err=%v, want ErrRevisionRegression", err)
	}

	// Higher revision overwrites atomically.
	env2 := env1
	env2.Payload = []byte(`{"rev":2}`)
	if err := st.SaveHostConfig("fastgate.proxy.v1", 6, env2); err != nil {
		t.Fatalf("SaveHostConfig rev 6: %v", err)
	}
	gotEnv, gotRev, err = st.LoadHostConfig("fastgate.proxy.v1")
	if err != nil {
		t.Fatalf("LoadHostConfig rev 6: %v", err)
	}
	if gotRev != 6 || !bytes.Equal(gotEnv.Payload, env2.Payload) {
		t.Fatalf("loaded (%d, %s), want (6, %s)", gotRev, gotEnv.Payload, env2.Payload)
	}

	// Path traversal or invalid namespaces must be rejected.
	if err := st.SaveHostConfig("../escape", 1, env1); err == nil {
		t.Fatal("expected error for invalid namespace")
	}
}
