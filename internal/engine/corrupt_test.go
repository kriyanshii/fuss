package engine

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const corruptYAMLHead = `name: fixture
binary:
  default: "true"
topology:
  nodes: 3
  start: ["true"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
`

func TestCorruptYAMLValidation(t *testing.T) {
	t.Run("accepts kill_node bitflip", func(t *testing.T) {
		a, err := LoadYAMLTarget(writeYAML(t, corruptYAMLHead+`    - type: kill_node
      target: "0"
      corrupt:
        mode: bitflip
        glob: "*.db"
`))
		if err != nil {
			t.Fatal(err)
		}
		got := a.cfg.Nemesis.Actions[0].Corrupt
		if got == nil || got.Mode != "bitflip" || got.Glob != "*.db" {
			t.Fatalf("corrupt %+v", got)
		}
	})
	t.Run("rejects cluster smaller than 3", func(t *testing.T) {
		body := strings.Replace(corruptYAMLHead, "nodes: 3", "nodes: 2", 1) + `    - type: kill_node
      target: "0"
      corrupt:
        mode: truncate
        glob: "*.db"
`
		_, err := LoadYAMLTarget(writeYAML(t, body))
		if err == nil || !strings.Contains(err.Error(), "at least 3 nodes") {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("rejects parent path glob", func(t *testing.T) {
		_, err := LoadYAMLTarget(writeYAML(t, corruptYAMLHead+`    - type: kill_node
      target: random
      corrupt:
        mode: bitflip
        glob: "../*.db"
`))
		if err == nil || !strings.Contains(err.Error(), "must not contain ..") {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("rejects invalid glob", func(t *testing.T) {
		_, err := LoadYAMLTarget(writeYAML(t, corruptYAMLHead+`    - type: kill_node
      target: random
      corrupt:
        mode: bitflip
        glob: "["
`))
		if err == nil || !strings.Contains(err.Error(), "corrupt.glob") {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("rejects explicit majority schedule", func(t *testing.T) {
		_, err := LoadYAMLTarget(writeYAML(t, corruptYAMLHead+`    - type: kill_node
      target: "0"
      corrupt:
        mode: bitflip
        glob: "*.db"
    - type: kill_node
      target: "1"
      corrupt:
        mode: truncate
        glob: "*.db"
`))
		if err == nil || !strings.Contains(err.Error(), "minority budget") {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("allows re-corrupting the same explicit replica", func(t *testing.T) {
		_, err := LoadYAMLTarget(writeYAML(t, corruptYAMLHead+`    - type: kill_node
      target: "0"
      corrupt:
        mode: bitflip
        glob: "*.db"
    - type: kill_node
      target: "0"
      corrupt:
        mode: truncate
        glob: "*.db"
`))
		if err != nil {
			t.Fatal(err)
		}
	})
	t.Run("allows random and leader past the static budget", func(t *testing.T) {
		_, err := LoadYAMLTarget(writeYAML(t, corruptYAMLHead+`    - type: kill_node
      target: random
      node_file: leader
      corrupt:
        mode: bitflip
        glob: "*.db"
    - type: kill_node
      target: leader
      node_file: leader
      corrupt:
        mode: truncate
        glob: "*.db"
`))
		if err != nil {
			t.Fatal(err)
		}
	})
	for _, action := range []string{"cut_link", "isolate_client", "power_cut"} {
		t.Run("rejects corrupt on "+action, func(t *testing.T) {
			var body string
			switch action {
			case "cut_link":
				body = corruptYAMLHead + `    - type: cut_link
      from: "0"
      to: "1"
      mode: reset
      corrupt:
        mode: bitflip
        glob: "*.db"
`
			case "isolate_client":
				body = `name: fixture
binary:
  default: "true"
topology:
  nodes: 3
  start: ["true"]
  client_via_proxy: true
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: isolate_client
      target: "0"
      mode: reset
      corrupt:
        mode: bitflip
        glob: "*.db"
`
			case "power_cut":
				body = `name: fixture
binary:
  default: "true"
topology:
  nodes: 3
  start: ["true"]
  crash_fs: true
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: power_cut
      target: "0"
      corrupt:
        mode: bitflip
        glob: "*.db"
`
			}
			_, err := LoadYAMLTarget(writeYAML(t, body))
			if err == nil || !strings.Contains(err.Error(), "corrupt is only valid on kill_node") {
				t.Fatalf("err %v", err)
			}
		})
	}
}

func TestCorruptRandIgnoresActionIndex(t *testing.T) {
	dir := t.TempDir()
	original := []byte("abcdefghij")
	path := filepath.Join(dir, "wal.db")
	if err := os.WriteFile(path, original, 0o644); err != nil {
		t.Fatal(err)
	}
	spec := &yamlCorruptSpec{Mode: "bitflip", Glob: "*.db"}
	first, err := applyCorrupt(dir, spec, corruptRand(7, 2_000_000_000, 1, spec.Mode, spec.Glob))
	if err != nil {
		t.Fatal(err)
	}
	afterFirst, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, original, 0o644); err != nil {
		t.Fatal(err)
	}
	// A later ddmin candidate may present the same kill_node at a different
	// slice index. The mutation must stay tied to seed, at, node, mode, glob.
	second, err := applyCorrupt(dir, spec, corruptRand(7, 2_000_000_000, 1, spec.Mode, spec.Glob))
	if err != nil {
		t.Fatal(err)
	}
	afterSecond, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if first != second || !bytes.Equal(afterFirst, afterSecond) {
		t.Fatalf("mutation changed across identical hash inputs: %+v vs %+v", first, second)
	}
	if first.Offset < 0 || first.Offset >= int64(len(original)) || first.Bytes != 1 {
		t.Fatalf("result %+v", first)
	}
	if afterFirst[first.Offset] != original[first.Offset]^0xFF {
		t.Fatalf("byte at %d = %d, want XOR 0xFF", first.Offset, afterFirst[first.Offset])
	}
}

func TestCorruptBitflipAndTruncate(t *testing.T) {
	t.Run("truncate shrinks and syncs", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "state.db")
		if err := os.WriteFile(path, []byte("0123456789"), 0o644); err != nil {
			t.Fatal(err)
		}
		spec := &yamlCorruptSpec{Mode: "truncate", Glob: "state.db"}
		res, err := applyCorrupt(dir, spec, corruptRand(3, 1, 0, spec.Mode, spec.Glob))
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(got)) != res.Offset || res.Bytes != 10-len(got) || res.Mode != "truncate" {
			t.Fatalf("result %+v size %d", res, len(got))
		}
	})
	t.Run("missing glob fails", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "keep.txt"), []byte("abc"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := applyCorrupt(dir, &yamlCorruptSpec{Mode: "bitflip", Glob: "*.db"}, corruptRand(1, 1, 0, "bitflip", "*.db"))
		if err == nil || !strings.Contains(err.Error(), "matched no regular files") {
			t.Fatalf("err %v", err)
		}
	})
	t.Run("skips symlink and empty file", func(t *testing.T) {
		dir := t.TempDir()
		outside := filepath.Join(t.TempDir(), "secret.db")
		if err := os.WriteFile(outside, []byte("secret"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "empty.db"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(dir, "link.db")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "real.db"), []byte("abcd"), 0o644); err != nil {
			t.Fatal(err)
		}
		res, err := applyCorrupt(dir, &yamlCorruptSpec{Mode: "bitflip", Glob: "*.db"}, corruptRand(9, 4, 2, "bitflip", "*.db"))
		if err != nil {
			t.Fatal(err)
		}
		if res.Path != "real.db" {
			t.Fatalf("path %q", res.Path)
		}
		secret, err := os.ReadFile(outside)
		if err != nil {
			t.Fatal(err)
		}
		if string(secret) != "secret" {
			t.Fatalf("symlink target mutated: %q", secret)
		}
	})
}

func TestRuntimeCorruptGuardRefusesMajority(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	original := [][]byte{[]byte("aaaa"), []byte("bbbb"), []byte("cccc")}
	for i, dir := range dirs {
		if err := os.WriteFile(filepath.Join(dir, "data.db"), original[i], 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rt := &topologyRuntime{
		Nodes: []*topologyNode{
			{Index: 0, ID: "node_0", DataDir: dirs[0]},
			{Index: 1, ID: "node_1", DataDir: dirs[1]},
			{Index: 2, ID: "node_2", DataDir: dirs[2]},
		},
	}
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 3}}}
	spec := &yamlCorruptSpec{Mode: "bitflip", Glob: "*.db"}

	if _, err := y.corruptKilledNode(nil, rt, 0, spec, 100); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(dirs[1], "data.db"))
	if err != nil {
		t.Fatal(err)
	}

	// random resolved to node 1 after node 0 was already corrupted.
	_, err = y.corruptKilledNode(nil, rt, 1, spec, 200)
	if err == nil || !strings.Contains(err.Error(), "corrupt refused: node 1 would exceed minority budget 1") {
		t.Fatalf("random refusal err %v", err)
	}
	afterRandom, err := os.ReadFile(filepath.Join(dirs[1], "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, afterRandom) {
		t.Fatalf("random refusal mutated node 1: %q", afterRandom)
	}

	// leader resolved to node 2 under the same exhausted budget.
	_, err = y.corruptKilledNode(nil, rt, 2, spec, 300)
	if err == nil || !strings.Contains(err.Error(), "corrupt refused: node 2 would exceed minority budget 1") {
		t.Fatalf("leader refusal err %v", err)
	}
	afterLeader, err := os.ReadFile(filepath.Join(dirs[2], "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(original[2], afterLeader) {
		t.Fatalf("leader refusal mutated node 2: %q", afterLeader)
	}

	if _, err := y.corruptKilledNode(nil, rt, 0, spec, 400); err != nil {
		t.Fatalf("re-corrupt same minority node: %v", err)
	}
}

func TestKillNodeCorruptAfterExitBeforeRestart(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 3, StopGrace: "20ms"}}}
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	nodes := make([]*topologyNode, 3)
	rt := &topologyRuntime{Nodes: nodes}
	t.Cleanup(func() { _ = y.stopTopology(rt) })
	for i := 0; i < 3; i++ {
		if err := os.WriteFile(filepath.Join(dirs[i], "data.db"), []byte("payload-"+string(rune('0'+i))), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("/bin/sleep", "60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		n := &topologyNode{
			Index:    i,
			ID:       nodeName(i),
			PID:      cmd.Process.Pid,
			DataDir:  dirs[i],
			cmd:      cmd,
			waitDone: done,
			args:     []string{"/bin/sleep", "60"},
		}
		nodes[i] = n
		go y.watchCmd(rt, n, cmd, done, n.PID)
	}

	before, err := os.ReadFile(filepath.Join(dirs[0], "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	spec := &yamlCorruptSpec{Mode: "bitflip", Glob: "*.db"}
	detail := y.killNodeLater(nil, rt, 0, 250*time.Millisecond, spec, 1_000_000_000)
	if strings.Contains(detail, "error=") {
		t.Fatalf("killNodeLater: %s", detail)
	}
	if !strings.Contains(detail, "corrupt_path=data.db") || !strings.Contains(detail, "corrupt_mode=bitflip") || !strings.Contains(detail, "corrupt_offset=") || !strings.Contains(detail, "corrupt_bytes=1") {
		t.Fatalf("missing structured metadata: %s", detail)
	}
	rt.mu.Lock()
	dead := rt.Nodes[0].dead
	rt.mu.Unlock()
	if !dead {
		t.Fatal("node restarted before the delayed restart window")
	}
	after, err := os.ReadFile(filepath.Join(dirs[0], "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(before, after) {
		t.Fatal("file was not mutated after SIGKILL and before restart")
	}

	refused := y.killNodeLater(nil, rt, 1, 0, spec, 2_000_000_000)
	if !strings.Contains(refused, "corrupt refused: node 1 would exceed minority budget 1") {
		t.Fatalf("second replica: %s", refused)
	}
	unchanged, err := os.ReadFile(filepath.Join(dirs[1], "data.db"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(unchanged, []byte("payload-1")) {
		t.Fatalf("refused replica mutated: %q", unchanged)
	}
}
