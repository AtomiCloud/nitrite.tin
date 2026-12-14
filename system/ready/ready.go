// Package ready exposes process readiness to the kubelet through a file: the
// chart's exec readinessProbe checks it. Workers have no HTTP port.
package ready

import (
	"os"
	"path/filepath"
	"sync"
)

// EnvFile names the readiness file; unset disables the mechanism (local runs).
const EnvFile = "NITRITE_READY_FILE"

// Gate owns the readiness file. Once Stop has run, Mark can never recreate the
// file, so a late initialisation cannot race termination back to ready.
type Gate struct {
	path    string
	mu      sync.Mutex
	stopped bool
}

// NewGate builds a gate for path; "" disables it.
func NewGate(path string) *Gate { return &Gate{path: path} }

// Mark creates the readiness file unless the gate was stopped.
func (g *Gate) Mark() error {
	if g == nil || g.path == "" {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(g.path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(g.path, []byte("ready\n"), 0o644)
}

// Stop removes the readiness file and latches the gate closed.
func (g *Gate) Stop() error {
	if g == nil || g.path == "" {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stopped = true
	if err := os.Remove(g.path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
