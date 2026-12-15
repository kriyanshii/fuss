package engine

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestReadNodeFileBounds(t *testing.T) {
	const n = 3
	dir := t.TempDir()
	seq := 0
	write := func(body string) string {
		t.Helper()
		seq++
		path := filepath.Join(dir, strconv.Itoa(seq))
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}

	for _, body := range []string{"-1\n", "node_-1\n", "-4"} {
		_, err := readNodeFile(write(body), n)
		if err == nil || !strings.Contains(err.Error(), "outside") {
			t.Fatalf("readNodeFile(%q) err = %v; want an out-of-range error", body, err)
		}
	}
	for _, body := range []string{"3\n", "node_3\n", "9"} {
		_, err := readNodeFile(write(body), n)
		if err == nil || !strings.Contains(err.Error(), "outside") {
			t.Fatalf("readNodeFile(%q) err = %v; want an out-of-range error", body, err)
		}
	}
	for i := 0; i < n; i++ {
		id := strconv.Itoa(i)
		for _, body := range []string{id + "\n", "node_" + id + "\n", "  " + id + " \r\nrest"} {
			got, err := readNodeFile(write(body), n)
			if err != nil || got != i {
				t.Fatalf("readNodeFile(%q) = %d, %v; want %d", body, got, err, i)
			}
		}
	}
}
