package engine

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAnchorRelativeTo(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "examples/rqlite"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "examples/rqlite/start-node.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	rel := "examples/rqlite/start-node.sh"
	away := t.TempDir()
	t.Chdir(away)
	if got := anchorRelativeTo(rel, root); got != script {
		t.Fatalf("missing cwd path: got %s want %s", got, script)
	}
	if got := anchorRelativeTo("/bin/sh", root); got != "/bin/sh" {
		t.Fatalf("absolute: %s", got)
	}
	if got := anchorRelativeTo("", root); got != "" {
		t.Fatalf("empty: %q", got)
	}
	if got := anchorRelativeTo("no/such", root); got != "no/such" {
		t.Fatalf("absent: %s", got)
	}
	body := "for peer in $a; do curl http://${peer}/demote; done\n"
	if got := anchorRelativeTo(body, root); got != body {
		t.Fatal("script text was rewritten")
	}
	if got := anchorArgv(nil); got != nil {
		t.Fatalf("nil argv: %#v", got)
	}

	dir := t.TempDir()
	t.Chdir(dir)
	if err := os.MkdirAll("examples/rqlite", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rel, []byte("local\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := anchorRelativeTo(rel, root); got != rel {
		t.Fatalf("cwd file should win, got %s", got)
	}
}
