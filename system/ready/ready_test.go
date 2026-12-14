package ready

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMarkThenStopTogglesTheFile(t *testing.T) {
	// Arrange
	path := filepath.Join(t.TempDir(), "run", "ready")
	g := NewGate(path)

	// Act
	markErr := g.Mark()
	_, afterMark := os.Stat(path)
	stopErr := g.Stop()
	_, afterStop := os.Stat(path)

	// Assert
	if markErr != nil || afterMark != nil {
		t.Fatalf("mark: %v / %v", markErr, afterMark)
	}
	if stopErr != nil || !os.IsNotExist(afterStop) {
		t.Fatalf("stop: %v / %v", stopErr, afterStop)
	}
}

func TestMarkAfterStopNeverRecreatesTheFile(t *testing.T) {
	// Arrange
	path := filepath.Join(t.TempDir(), "ready")
	g := NewGate(path)
	_ = g.Stop()

	// Act: a late initialisation finishes after termination began
	err := g.Mark()
	_, statErr := os.Stat(path)

	// Assert
	if err != nil || !os.IsNotExist(statErr) {
		t.Fatalf("a stopped gate must stay not-ready: %v / %v", err, statErr)
	}
}

func TestDisabledGateAndMissingFileAreNoOps(t *testing.T) {
	// Arrange
	var nilGate *Gate
	disabled := NewGate("")
	absent := NewGate(filepath.Join(t.TempDir(), "absent"))

	// Act / Assert
	for name, err := range map[string]error{
		"nil mark": nilGate.Mark(), "nil stop": nilGate.Stop(),
		"disabled mark": disabled.Mark(), "disabled stop": disabled.Stop(),
		"absent stop": absent.Stop(),
	} {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}
