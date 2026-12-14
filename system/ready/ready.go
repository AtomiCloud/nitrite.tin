// Package ready exposes process readiness to the kubelet through a file: the
// chart's exec readinessProbe checks it. Workers have no HTTP port.
package ready

import (
	"os"
	"path/filepath"
)

// EnvFile names the readiness file; unset disables the mechanism (local runs).
const EnvFile = "NITRITE_READY_FILE"

// Mark creates the readiness file. A path of "" is a no-op.
func Mark(path string) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte("ready\n"), 0o644)
}

// Clear removes the readiness file (not-ready on termination). Missing is fine.
func Clear(path string) error {
	if path == "" {
		return nil
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
