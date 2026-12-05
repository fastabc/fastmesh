//go:build smoke

// Package smoke builds all five examples as isolated external Go consumer
// modules, verifies none pulls etcd into its dependency graph, and runs each
// example end-to-end while cleaning up all spawned processes.
package smoke

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(filepath.Dir(wd))
}

func goEnv(t *testing.T, root string) []string {
	t.Helper()
	base := append(os.Environ(), "GOWORK=off")
	cmd := exec.Command("go", "env", "GOVERSION")
	cmd.Dir = root
	cmd.Env = base
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go env GOVERSION: %v\n%s", err, out)
	}
	return append(base, "GOTOOLCHAIN="+strings.TrimSpace(string(out)))
}

func runCmd(t *testing.T, dir string, env []string, timeout time.Duration, name string, args ...string) string {
	t.Helper()
	out, err := runCmdAllowFailure(dir, env, timeout, name, args...)
	if err != nil {
		t.Fatalf("%s %v failed: %v\n%s", name, args, err, out)
	}
	return out
}

func runCmdAllowFailure(dir string, env []string, timeout time.Duration, name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func freeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

type managedProcess struct {
	cancel  context.CancelFunc
	logPath string
	done    chan error
}

func (p *managedProcess) stop() {
	if p == nil {
		return
	}
	p.cancel()
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
	}
}

func startProcess(t *testing.T, dir string, env []string, name, binary string, args []string, readyMarker string) *managedProcess {
	t.Helper()
	logPath := filepath.Join(dir, name+".log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = dir
	cmd.Env = env
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		cancel()
		_ = logFile.Close()
		t.Fatalf("start %s: %v", name, err)
	}
	done := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		_ = logFile.Close()
		done <- err
	}()
	proc := &managedProcess{cancel: cancel, logPath: logPath, done: done}
	t.Cleanup(func() {
		proc.stop()
		if t.Failed() {
			if raw, err := os.ReadFile(logPath); err == nil && len(raw) > 0 {
				t.Logf("=== %s log ===\n%s", name, string(raw))
			}
		}
	})

	if readyMarker != "" {
		waitUntil(t, 20*time.Second, name+" readiness ("+readyMarker+")", func() bool {
			raw, _ := os.ReadFile(logPath)
			if strings.Contains(string(raw), readyMarker) {
				return true
			}
			select {
			case err := <-done:
				t.Fatalf("%s exited early (%v):\n%s", name, err, string(raw))
			default:
			}
			return false
		})
	}
	return proc
}
