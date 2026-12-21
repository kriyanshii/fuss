package elle

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestZeroExternalDeps(t *testing.T) {
	roots := []string{".", "gen"}
	fset := token.NewFileSet()
	for _, root := range roots {
		err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
			if err != nil {
				return err
			}
			if info.IsDir() {
				if path != root && (info.Name() == "testdata" || info.Name() == "gen" || strings.HasPrefix(info.Name(), ".")) {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if err != nil {
				t.Errorf("parse %s: %v", path, err)
				return nil
			}
			for _, imp := range f.Imports {
				p := strings.Trim(imp.Path.Value, `"`)
				if allowedImport(root, p) {
					continue
				}
				t.Errorf("%s imports %s", path, p)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func allowedImport(root, path string) bool {
	if path == "github.com/kriyanshii/fuss/pkg/elle" {
		return root == "gen"
	}
	if strings.Contains(path, "internal/") || strings.HasPrefix(path, "github.com/kriyanshii/fuss/") {
		return false
	}
	// Standard library import paths have no dot in the first element.
	first, _, _ := strings.Cut(path, "/")
	return !strings.Contains(first, ".")
}
