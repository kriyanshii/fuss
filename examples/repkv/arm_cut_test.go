package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestArmCutWritesCutWhenLeaderIsDown(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 3; i++ {
		node := filepath.Join(dir, "node"+string(rune('0'+i)))
		if err := os.Mkdir(node, 0o755); err != nil {
			t.Fatal(err)
		}
		// Nothing listens here. /leader cannot succeed.
		if err := os.WriteFile(filepath.Join(node, "client"), []byte("127.0.0.1:1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cut := filepath.Join(dir, "cut_now")
	done := make(chan int, 1)
	go func() {
		done <- armCut(dir, 3, cut, time.Second, 200*time.Millisecond, 2*time.Second)
	}()

	deadline := time.Now().Add(time.Second)
	var body []byte
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(cut)
		if err == nil {
			body = b
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(string(body), "NOW") {
		t.Fatalf("cut_now %q", body)
	}
	applied := []byte(`{"target":"node_0","links_cut":4,"trigger_fired":true}` + "\n")
	if err := os.WriteFile(filepath.Join(dir, "isolate_applied.json"), applied, 0o644); err != nil {
		t.Fatal(err)
	}
	select {
	case rc := <-done:
		if rc != 0 {
			t.Fatalf("arm-cut exit %d", rc)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("arm-cut did not finish after the cut was applied")
	}
	if b, err := os.ReadFile(filepath.Join(dir, "drive_done")); err != nil || !strings.Contains(string(b), "DONE") {
		t.Fatalf("drive_done %q %v", b, err)
	}
}
