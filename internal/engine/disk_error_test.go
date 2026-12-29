package engine

import (
	"context"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
)

const diskErrorYAMLHead = `name: fixture
binary:
  default: "true"
topology:
  nodes: 3
  crash_fs: true
  start: ["true"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
`

func TestValidateDiskErrorGuards(t *testing.T) {
	valid := diskErrorYAMLHead + `    - type: disk_error
      target: "1"
      duration: 4s
      error: enospc
      ops: [write, fsync]
      glob: "*.wal"
`
	if _, err := LoadYAMLTarget(writeYAML(t, valid)); err != nil {
		t.Fatal(err)
	}
	oneNode := strings.Replace(strings.Replace(valid, "nodes: 3", "nodes: 1", 1), `target: "1"`, `target: "0"`, 1)
	if _, err := LoadYAMLTarget(writeYAML(t, oneNode)); err != nil {
		t.Fatalf("1-node disk_error: %v", err)
	}
	if _, err := LoadYAMLTarget(writeYAML(t, strings.Replace(valid, "nodes: 3", "nodes: 2", 1))); err != nil {
		t.Fatalf("2-node disk_error: %v", err)
	}
	readEIO := strings.Replace(strings.Replace(strings.Replace(valid, "error: enospc", "error: eio", 1), "ops: [write, fsync]", "ops: [read]", 1), "crash_fs: true", "crash_fs: true\n  crash_fs_io_mode: direct", 1)
	if _, err := LoadYAMLTarget(writeYAML(t, readEIO)); err != nil {
		t.Fatalf("read eio: %v", err)
	}
	readWriteThrough := strings.Replace(strings.Replace(valid, "error: enospc", "error: eio", 1), "ops: [write, fsync]", "ops: [read]", 1)
	if _, err := LoadYAMLTarget(writeYAML(t, readWriteThrough)); err == nil || !strings.Contains(err.Error(), "crash_fs_io_mode: direct") {
		t.Fatalf("read with write_through: %v", err)
	}

	cases := []struct {
		name string
		body string
		want string
	}{
		{"crashfs disabled", strings.Replace(valid, "crash_fs: true", "crash_fs: false", 1), "crash_fs"},
		{"invalid error", strings.Replace(valid, "error: enospc", "error: efault", 1), "enospc or eio"},
		{"read plus enospc", strings.Replace(valid, "ops: [write, fsync]", "ops: [read]", 1), "read requires error eio"},
		{"unknown op", strings.Replace(valid, "ops: [write, fsync]", "ops: [open]", 1), "read, write, or fsync"},
		{"empty ops", strings.Replace(valid, "ops: [write, fsync]", "ops: []", 1), "non-empty"},
		{"duplicate ops", strings.Replace(valid, "ops: [write, fsync]", "ops: [write, write]", 1), "duplicate"},
		{"zero duration", strings.Replace(valid, "duration: 4s", "duration: 0s", 1), "must be > 0"},
		{"absolute glob", strings.Replace(valid, `glob: "*.wal"`, `glob: "/tmp/*.wal"`, 1), "relative"},
		{"dotdot glob", strings.Replace(valid, `glob: "*.wal"`, `glob: "../*.wal"`, 1), ".."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}

	t.Run("two node both replicas", func(t *testing.T) {
		body := strings.Replace(diskErrorYAMLHead, "nodes: 3", "nodes: 2", 1) + `    - type: disk_error
      target: "0"
      duration: 1s
      error: eio
    - type: disk_error
      target: "1"
      duration: 1s
      error: enospc
`
		_, err := LoadYAMLTarget(writeYAML(t, body))
		if err == nil || !strings.Contains(err.Error(), "minority budget") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("two disk_error nodes", func(t *testing.T) {
		body := diskErrorYAMLHead + `    - type: disk_error
      target: "0"
      duration: 1s
      error: eio
    - type: disk_error
      target: "1"
      duration: 1s
      error: enospc
`
		_, err := LoadYAMLTarget(writeYAML(t, body))
		if err == nil || !strings.Contains(err.Error(), "minority budget") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("corrupt plus disk_error", func(t *testing.T) {
		body := diskErrorYAMLHead + `    - type: kill_node
      target: "0"
      corrupt:
        mode: bitflip
        glob: "*.db"
    - type: disk_error
      target: "1"
      duration: 1s
      error: eio
`
		_, err := LoadYAMLTarget(writeYAML(t, body))
		if err == nil || !strings.Contains(err.Error(), "minority budget") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("repeat same minority node", func(t *testing.T) {
		body := diskErrorYAMLHead + `    - type: kill_node
      target: "1"
      corrupt:
        mode: truncate
        glob: "*.db"
    - type: disk_error
      target: "1"
      duration: 1s
      error: enospc
`
		if _, err := LoadYAMLTarget(writeYAML(t, body)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("five node two replicas", func(t *testing.T) {
		body := strings.Replace(diskErrorYAMLHead, "nodes: 3", "nodes: 5", 1) + `    - type: disk_error
      target: "0"
      duration: 1s
      error: eio
    - type: disk_error
      target: "1"
      duration: 1s
      error: enospc
`
		if _, err := LoadYAMLTarget(writeYAML(t, body)); err != nil {
			t.Fatal(err)
		}
	})
}

func TestTwoNodeDiskErrorBudget(t *testing.T) {
	rt, mounts := newDiskErrorRuntime(2)
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 2, CrashFS: true}}}
	got := y.runDiskError(nil, rt, 0, yamlNemesisAction{Type: "disk_error", Error: "eio", Ops: []string{"write"}, Duration: "20ms", diskErrorFor: 20 * time.Millisecond}, time.Now())
	if strings.Contains(got, "refused") || strings.Contains(got, "error=") {
		t.Fatalf("2-node single replica disk_error = %q", got)
	}
	if got := mounts[0].ctrl.Check(crashfs.DiskOpWrite, "x"); got == 0 {
		t.Fatal("disk_error on node 0 did not activate")
	}
	got = y.runDiskError(nil, rt, 1, yamlNemesisAction{Type: "disk_error", Error: "enospc", Ops: []string{"write"}, Duration: "20ms", diskErrorFor: 20 * time.Millisecond}, time.Now())
	if !strings.Contains(got, "disk_error refused: node 1 would exceed minority budget 1") {
		t.Fatalf("refuse = %q", got)
	}
	if got := mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x"); got != 0 {
		t.Fatal("refused node controller was activated")
	}
	y.clearDiskErrors(rt)
}

func TestOneNodeDiskErrorSkipsMinorityBudget(t *testing.T) {
	rt, mounts := newDiskErrorRuntime(1)
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 1, CrashFS: true}}}
	got := y.runDiskError(nil, rt, 0, yamlNemesisAction{Type: "disk_error", Error: "eio", Ops: []string{"read"}, Duration: "20ms", diskErrorFor: 20 * time.Millisecond}, time.Now())
	if strings.Contains(got, "refused") || strings.Contains(got, "error=") {
		t.Fatalf("1-node disk_error = %q", got)
	}
	if err := mounts[0].ctrl.Check(crashfs.DiskOpRead, "x"); err != syscall.EIO {
		t.Fatalf("read fault = %v, want EIO", err)
	}
	y.clearDiskErrors(rt)
}

func TestSharedMinorityStorageGuardRuntime(t *testing.T) {
	rt, mounts := newDiskErrorRuntime(3)
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 3, CrashFS: true}}}
	guard := rt.ensureStorageGuard(3)
	if err := guard.Allow(1); err != nil {
		t.Fatal(err)
	}
	guard.Mark(1)

	got := y.runDiskError(nil, rt, 2, yamlNemesisAction{Type: "disk_error", Error: "eio", Ops: []string{"write"}, Duration: "20ms", diskErrorFor: 20 * time.Millisecond}, time.Now())
	if !strings.Contains(got, "disk_error refused: node 2 would exceed minority budget 1") {
		t.Fatalf("refuse = %q", got)
	}
	if got := mounts[2].ctrl.Check(crashfs.DiskOpWrite, "x"); got != 0 {
		t.Fatal("refused node controller was activated")
	}

	got = y.runDiskError(nil, rt, 1, yamlNemesisAction{Type: "disk_error", Error: "enospc", Ops: []string{"write", "fsync"}, Duration: "20ms", diskErrorFor: 20 * time.Millisecond}, time.Now())
	if strings.Contains(got, "refused") || strings.Contains(got, "error=") {
		t.Fatalf("same minority node refused: %q", got)
	}
	if got := mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x"); got == 0 {
		t.Fatal("disk_error on node 1 did not activate")
	}
	y.clearDiskErrors(rt)
}

func TestDiskErrorStaleClearAfterHealAndReactivate(t *testing.T) {
	rt, mounts := newDiskErrorRuntime(3)
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 3, CrashFS: true}}}
	origin := time.Now()
	rt.nemesisOrigin = origin
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	trial := &BaseTrial{ctx: ctx}

	first := yamlNemesisAction{Type: "disk_error", Error: "enospc", Ops: []string{"write"}, Duration: "40ms", diskErrorFor: 40 * time.Millisecond}
	if got := y.runDiskError(trial, rt, 1, first, origin); strings.Contains(got, "error=") {
		t.Fatalf("first disk_error = %q", got)
	}
	if mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x") == 0 {
		t.Fatal("first activation missing")
	}
	staleGen := mounts[1].ctrl.Gen()
	y.nemesisHealAll(rt)
	if mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x") != 0 {
		t.Fatal("heal_all did not clear disk_error")
	}

	second := yamlNemesisAction{Type: "disk_error", Error: "eio", Ops: []string{"write"}, Duration: "400ms", diskErrorFor: 400 * time.Millisecond}
	if got := y.runDiskError(trial, rt, 1, second, origin); strings.Contains(got, "error=") {
		t.Fatalf("second disk_error = %q", got)
	}
	if mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x") == 0 {
		t.Fatal("second activation missing")
	}
	y.finishDiskError(rt, 1, staleGen, origin)
	time.Sleep(80 * time.Millisecond)
	if got := mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x"); got == 0 {
		t.Fatal("stale timer/cancel cleared the re-activated disk_error")
	}
	y.clearDiskErrors(rt)
}

func TestDiskErrorOverlappingReactivationKeepsNewerRule(t *testing.T) {
	rt, mounts := newDiskErrorRuntime(3)
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 3, CrashFS: true}}}
	origin := time.Now()
	rt.nemesisOrigin = origin

	first := yamlNemesisAction{Type: "disk_error", Error: "enospc", Ops: []string{"write"}, Duration: "40ms", diskErrorFor: 40 * time.Millisecond}
	if got := y.runDiskError(nil, rt, 1, first, origin); strings.Contains(got, "error=") {
		t.Fatalf("first disk_error = %q", got)
	}
	staleGen := mounts[1].ctrl.Gen()
	second := yamlNemesisAction{Type: "disk_error", Error: "eio", Ops: []string{"write"}, Duration: "400ms", diskErrorFor: 400 * time.Millisecond}
	if got := y.runDiskError(nil, rt, 1, second, origin); strings.Contains(got, "error=") {
		t.Fatalf("second disk_error = %q", got)
	}
	y.finishDiskError(rt, 1, staleGen, origin)
	time.Sleep(80 * time.Millisecond)
	if got := mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x"); got == 0 {
		t.Fatal("overlapping re-activation lost the newer disk_error")
	}
	if got := mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x"); got != syscall.EIO {
		t.Fatalf("newer rule = %v, want EIO", got)
	}
	y.clearDiskErrors(rt)
}

func TestActionForReplayKeepsDistinctDiskErrorParams(t *testing.T) {
	body := strings.Replace(diskErrorYAMLHead, "nodes: 3", "nodes: 5", 1) + `    - type: disk_error
      target: "0"
      duration: 1s
      error: eio
      ops: [write]
      glob: "*.log"
    - type: disk_error
      target: "1"
      duration: 4s
      error: enospc
      ops: [fsync]
      glob: "*.wal"
`
	y, err := LoadYAMLTarget(writeYAML(t, body))
	if err != nil {
		t.Fatal(err)
	}
	if len(y.cfg.Nemesis.Actions) != 2 {
		t.Fatalf("actions = %d", len(y.cfg.Nemesis.Actions))
	}
	first, second := y.cfg.Nemesis.Actions[0], y.cfg.Nemesis.Actions[1]
	ev := NemesisEvent{
		Action:  "disk_error",
		Targets: []string{"node_1"},
		Details: actionDetails(second, "disk_error_node=1"),
	}
	got := y.actionForReplay(ev)
	if got.Target != "node_1" {
		t.Fatalf("target = %q, want node_1", got.Target)
	}
	if got.Error != "enospc" {
		t.Fatalf("error = %q, want enospc (first action was %q)", got.Error, first.Error)
	}
	if strings.Join(got.Ops, ",") != "fsync" {
		t.Fatalf("ops = %v, want [fsync]", got.Ops)
	}
	if got.diskErrorFor != 4*time.Second {
		t.Fatalf("duration = %s, want 4s", got.diskErrorFor)
	}
	if got.Glob != "*.wal" {
		t.Fatalf("glob = %q, want *.wal", got.Glob)
	}
}

func TestRunDiskErrorClearsOnExpiryAndCancel(t *testing.T) {
	rt, mounts := newDiskErrorRuntime(3)
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{Nodes: 3, CrashFS: true}}}
	origin := time.Now()
	rt.nemesisOrigin = origin
	action := yamlNemesisAction{Type: "disk_error", Error: "enospc", Ops: []string{"write", "fsync"}, Duration: "30ms", diskErrorFor: 30 * time.Millisecond, Glob: "*.wal"}

	detail := y.runDiskError(nil, rt, 1, action, origin)
	if !strings.Contains(detail, "disk_error_node=1") || !strings.Contains(detail, "disk_error_code=enospc") {
		t.Fatalf("start details = %q", detail)
	}
	if got := mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x.wal"); got == 0 {
		t.Fatal("Activate was not called")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x.wal") == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if mounts[1].ctrl.Check(crashfs.DiskOpWrite, "x.wal") != 0 {
		t.Fatal("Clear did not run after duration")
	}
	// ClearGen must return hits before recordNemesis runs, so poll briefly
	// after the controller is clear.
	deadline = time.Now().Add(time.Second)
	var events []NemesisEvent
	for time.Now().Before(deadline) {
		events, _ = rt.nemesisEvents()
		if hasDiskErrorClear(events, 1) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !hasDiskErrorClear(events, 1) {
		t.Fatalf("missing disk_error_clear: %+v", events)
	}

	rt2, mounts2 := newDiskErrorRuntime(3)
	rt2.nemesisOrigin = origin
	ctx, cancel := context.WithCancel(context.Background())
	trial := &BaseTrial{ctx: ctx}
	long := action
	long.diskErrorFor = time.Second
	long.Duration = "1s"
	_ = y.runDiskError(trial, rt2, 0, long, origin)
	if got := mounts2[0].ctrl.Check(crashfs.DiskOpWrite, "x.wal"); got == 0 {
		t.Fatal("Activate was not called before cancel")
	}
	cancel()
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if mounts2[0].ctrl.Check(crashfs.DiskOpWrite, "x.wal") == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if mounts2[0].ctrl.Check(crashfs.DiskOpWrite, "x.wal") != 0 {
		t.Fatal("Clear did not run after ctx cancellation")
	}
	events, _ = rt2.nemesisEvents()
	if !hasDiskErrorClear(events, 0) {
		t.Fatalf("missing cancel clear event: %+v", events)
	}

	rt3, mounts3 := newDiskErrorRuntime(3)
	rt3.nemesisOrigin = origin
	hold := action
	hold.diskErrorFor = time.Second
	hold.Duration = "1s"
	_ = y.runDiskError(nil, rt3, 2, hold, origin)
	if got := mounts3[2].ctrl.Check(crashfs.DiskOpWrite, "x.wal"); got == 0 {
		t.Fatal("Activate was not called before clearDiskErrors")
	}
	y.clearDiskErrors(rt3)
	if mounts3[2].ctrl.Check(crashfs.DiskOpWrite, "x.wal") != 0 {
		t.Fatal("clearDiskErrors did not clear the controller")
	}
	events, _ = rt3.nemesisEvents()
	if !hasDiskErrorClear(events, 2) {
		t.Fatalf("clearDiskErrors returned before disk_error_clear: %+v", events)
	}
}

type fakeDiskMount struct {
	ctrl crashfs.DiskFaultController
}

func (f *fakeDiskMount) Unmount() error { return nil }
func (f *fakeDiskMount) Remount() error { return nil }
func (f *fakeDiskMount) Freeze()        {}
func (f *fakeDiskMount) Unfreeze()      {}
func (f *fakeDiskMount) Rollback(crashfs.CutOptions) crashfs.DropStats {
	return crashfs.DropStats{}
}
func (f *fakeDiskMount) Close() error { return nil }
func (f *fakeDiskMount) DiskFaults() *crashfs.DiskFaultController {
	return &f.ctrl
}

func newDiskErrorRuntime(n int) (*topologyRuntime, []*fakeDiskMount) {
	rt := &topologyRuntime{
		Nodes:       make([]*topologyNode, n),
		crashMounts: make([]nodeCrashFS, n),
	}
	mounts := make([]*fakeDiskMount, n)
	for i := 0; i < n; i++ {
		rt.Nodes[i] = &topologyNode{Index: i, ID: nodeName(i)}
		mounts[i] = &fakeDiskMount{}
		rt.crashMounts[i] = mounts[i]
	}
	return rt, mounts
}

func hasDiskErrorClear(events []NemesisEvent, idx int) bool {
	wantNode := "disk_error_node=" + string(rune('0'+idx))
	for _, ev := range events {
		if ev.Action == "disk_error_clear" && strings.Contains(ev.Details, wantNode) && strings.Contains(ev.Details, "disk_error_hits=") {
			return true
		}
	}
	return false
}
