package ready

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMarkThenClearTogglesTheFile(t *testing.T) {
	// Arrange
	path := filepath.Join(t.TempDir(), "run", "ready")

	// Act
	markErr := Mark(path)
	_, afterMark := os.Stat(path)
	clearErr := Clear(path)
	_, afterClear := os.Stat(path)

	// Assert
	if markErr != nil || afterMark != nil {
		t.Fatalf("mark: %v / %v", markErr, afterMark)
	}
	if clearErr != nil || !os.IsNotExist(afterClear) {
		t.Fatalf("clear: %v / %v", clearErr, afterClear)
	}
}

func TestEmptyPathAndMissingFileAreNoOps(t *testing.T) {
	// Arrange / Act / Assert
	if err := Mark(""); err != nil {
		t.Fatal(err)
	}
	if err := Clear(""); err != nil {
		t.Fatal(err)
	}
	if err := Clear(filepath.Join(t.TempDir(), "absent")); err != nil {
		t.Fatalf("clearing a missing file must be fine: %v", err)
	}
}
