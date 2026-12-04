//go:build smoke

package smoke

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func provisionBundles(t *testing.T, dir string, env []string, binary, flagName string, roles []string) {
	t.Helper()
	staging := filepath.Join(dir, "provision")
	runCmd(t, dir, env, 30*time.Second, binary, "-role", "setup", flagName, staging)
	for _, role := range roles {
		bundle := filepath.Join(staging, role)
		entries, err := os.ReadDir(bundle)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, entry := range entries {
			if strings.HasSuffix(entry.Name(), "-key.pem") {
				names = append(names, entry.Name())
			}
		}
		if len(names) != 1 || names[0] != role+"-key.pem" {
			t.Fatalf("role %s keys = %v, want [%s-key.pem]", role, names, role)
		}
		if err := os.Rename(bundle, filepath.Join(dir, role)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(staging); err != nil {
		t.Fatal(err)
	}
}

func copyFile(t *testing.T, src, dst string) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
}

func deliverRegistrationToken(t *testing.T, dir string, roles []string) {
	t.Helper()
	src := filepath.Join(dir, "controller", "registration-token")
	for _, role := range roles {
		copyFile(t, src, filepath.Join(dir, role, "registration-token"))
	}
}
