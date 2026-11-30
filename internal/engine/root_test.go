package engine

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// TestMain runs the suite from the module root. Scenarios and fixtures are
// addressed as examples/ and testdata/ from that root.
func TestMain(m *testing.M) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		panic("engine tests: cannot locate package file")
	}
	root := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	if err := os.Chdir(root); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}
