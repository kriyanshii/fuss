package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/crashfs"
)

const powerCutYAML = `
name: power-cut
topology:
  nodes: 1
  crash_fs: %t
  start: ["/bin/sleep", "60"]
nemesis:
  duration: 50ms
  interval: 30ms
  actions:
    - { type: power_cut, target: "0", restart_delay: 30ms, weight: 2 }
properties:
  sometimes:
    - name: dropped_dirty
      fault_action_fired: {action: power_cut}
`

func TestPowerCutTornConfigValidation(t *testing.T) {
	base := `
name: torn
topology:
  nodes: 1
  crash_fs: true
  start: ["/bin/sleep", "1"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - %s
`
	if _, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, `{ type: power_cut, target: "0", torn_writes: true }`))); err != nil {
		t.Fatal(err)
	}
	y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, `{ type: power_cut, target: "0", torn_writes: true, sector_size: 512 }`)))
	if err != nil {
		t.Fatal(err)
	}
	if !y.cfg.Nemesis.Actions[0].TornWrites || y.cfg.Nemesis.Actions[0].SectorSize != 512 {
		t.Fatalf("parsed action = %+v", y.cfg.Nemesis.Actions[0])
	}
	for _, tc := range []struct{ action, want string }{
		{`{ type: heal_all, torn_writes: true }`, "torn_writes is only valid on power_cut"},
		{`{ type: power_cut, target: "0", sector_size: 4096 }`, "sector_size requires torn_writes: true"},
		{`{ type: power_cut, target: "0", torn_writes: true, sector_size: 1000 }`, "power of two"},
		{`{ type: power_cut, target: "0", torn_writes: true, sector_size: 256 }`, "power of two"},
	} {
		_, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, tc.action)))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: %v", tc.action, err)
		}
	}
}

func TestPowerCutTornReportingAndReplay(t *testing.T) {
	ev := NemesisEvent{
		TimestampNS: 20,
		Action:      "power_cut",
		Targets:     []string{"node_0"},
		Details:     "scope=single restart_delay=0s dropped_files=1 dropped_bytes=4096 dropped_dir_ops=0 torn_files=1 torn_bytes=8192 torn_seed=99 sector_size=4096 restarted",
	}
	if !faultActionFired([]NemesisEvent{ev}, "power_cut") {
		t.Fatal("torn power_cut did not satisfy fault_action_fired")
	}
	masked := ev
	masked.Details = "dropped_files=0 dropped_bytes=0 dropped_dir_ops=0 error=torn_files=4"
	if faultActionFired([]NemesisEvent{masked}, "power_cut") {
		t.Fatal("torn_files after error= counted as fired")
	}
	var summary strings.Builder
	formatNemesisSummary(&summary, []NemesisEvent{ev})
	if !strings.Contains(summary.String(), "dropped_files=1") || !strings.Contains(summary.String(), "torn_files=1") || !strings.Contains(summary.String(), "torn_bytes=8192") {
		t.Fatalf("summary missing torn metrics:\n%s", summary.String())
	}
	trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "torn")
	trial.Data()["topology"] = &topologyRuntime{Nemesis: &nemesisRun{Events: []NemesisEvent{ev}}}
	ruled := (&YAMLAdapter{}).withTornSummary(trial, CheckResult{Verdict: "FAIL"})
	if !strings.Contains(ruled.Summary, "torn_files=1") || !strings.Contains(ruled.Summary, "torn_bytes=8192") || !strings.Contains(ruled.Summary, "dropped_files=1") {
		t.Fatalf("rule summary = %q", ruled.Summary)
	}
	if kept := (&YAMLAdapter{}).withTornSummary(trial, CheckResult{Verdict: "PASS"}); kept.Summary != "" {
		t.Fatalf("PASS summary = %q", kept.Summary)
	}
	maskedTrial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "torn")
	maskedTrial.Data()["topology"] = &topologyRuntime{Nemesis: &nemesisRun{Events: []NemesisEvent{masked}}}
	if ignored := (&YAMLAdapter{}).withTornSummary(maskedTrial, CheckResult{Verdict: "FAIL"}); ignored.Summary != "" {
		t.Fatalf("withTornSummary matched torn_files after error=: %q", ignored.Summary)
	}
	zeroTorn := ev
	zeroTorn.Details = "scope=single restart_delay=0s dropped_files=1 dropped_bytes=4096 dropped_dir_ops=0 torn_files=0 torn_bytes=0 torn_seed=99 sector_size=4096 restarted"
	zeroTrial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "torn")
	zeroTrial.Data()["topology"] = &topologyRuntime{Nemesis: &nemesisRun{Events: []NemesisEvent{zeroTorn}}}
	if ignored := (&YAMLAdapter{}).withTornSummary(zeroTrial, CheckResult{Verdict: "FAIL"}); ignored.Summary != "" {
		t.Fatalf("withTornSummary matched torn_files=0: %q", ignored.Summary)
	}
	y := &YAMLAdapter{cfg: yamlTarget{Nemesis: yamlNemesis{Actions: []yamlNemesisAction{{
		Type: "power_cut", Target: "0", TornWrites: false, SectorSize: 0,
	}}}}}
	got := y.actionForReplay(ev)
	if !got.TornWrites || !got.tornSeedSet || got.tornSeed != 99 || got.SectorSize != 4096 || got.restartDelay != 0 {
		t.Fatalf("actionForReplay = %+v", got)
	}
	// Mixed torn/non-torn YAML: a non-torn event must not inherit torn settings
	// from a torn power_cut action listed first in YAML.
	mixed := &YAMLAdapter{cfg: yamlTarget{Nemesis: yamlNemesis{Actions: []yamlNemesisAction{
		{Type: "power_cut", Target: "0", TornWrites: true, SectorSize: 512},
		{Type: "power_cut", Target: "0", TornWrites: false, SectorSize: 0},
	}}}}
	nonTornEv := NemesisEvent{
		TimestampNS: 30,
		Action:      "power_cut",
		Targets:     []string{"node_0"},
		Details:     "scope=single restart_delay=0s dropped_files=1 dropped_bytes=8 dropped_dir_ops=0 restarted",
	}
	gotNonTorn := mixed.actionForReplay(nonTornEv)
	if gotNonTorn.TornWrites || gotNonTorn.SectorSize != 0 || gotNonTorn.tornSeed != 0 || gotNonTorn.tornSeedSet {
		t.Fatalf("non-torn event inherited torn fields: %+v", gotNonTorn)
	}
	errTornEv := nonTornEv
	errTornEv.Details = "scope=single restart_delay=0s dropped_files=0 dropped_bytes=0 dropped_dir_ops=0 error=torn_seed=99 sector_size=4096"
	gotErrTorn := mixed.actionForReplay(errTornEv)
	if gotErrTorn.TornWrites || gotErrTorn.SectorSize != 0 || gotErrTorn.tornSeed != 0 || gotErrTorn.tornSeedSet {
		t.Fatalf("error text torn_seed leaked into replay action: %+v", gotErrTorn)
	}
	plain := formatPowerCutDetail(crashfs.DropStats{Files: 1, Bytes: 8, DirOps: 0}, "restarted", crashfs.CutOptions{}, nil, 0)
	if plain != "dropped_files=1 dropped_bytes=8 dropped_dir_ops=0 removed_inodes=0 restarted" {
		t.Fatalf("default detail = %q", plain)
	}
	withRemoval := formatPowerCutDetail(crashfs.DropStats{DirOps: 1, RemovedInodes: 1}, "restarted", crashfs.CutOptions{}, nil, 0)
	if withRemoval != "dropped_files=0 dropped_bytes=0 dropped_dir_ops=1 removed_inodes=1 restarted" {
		t.Fatalf("removal detail = %q", withRemoval)
	}
}

func TestPowerCutValidationAndHostSupport(t *testing.T) {
	_, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(powerCutYAML, false)))
	if err == nil || !strings.Contains(err.Error(), "power_cut requires topology.crash_fs: true") {
		t.Fatalf("disabled crashfs: %v", err)
	}
	y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(powerCutYAML, true)))
	if err != nil {
		t.Fatal(err)
	}
	a := y.cfg.Nemesis.Actions[0]
	if !y.cfg.Topology.CrashFS || a.restartDelay != 30*time.Millisecond || a.Weight != 2 {
		t.Fatalf("parsed action: %+v", a)
	}
	if err := crashfs.CheckSupport(); errors.Is(err, crashfs.ErrPowerCutUnsupported) {
		if code := runAdapter(y, "/bin/sh", 1, 1, true, ""); code != exitSetup {
			t.Fatalf("unsupported crashfs returned %d", code)
		}
	}
}

func TestPowerCutNoOpDoesNotMeetSometimes(t *testing.T) {
	y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(powerCutYAML, true)))
	if err != nil {
		t.Fatal(err)
	}
	trial := NewBaseTrial(1, t.TempDir(), "/bin/sh", "power-cut")
	rt := &topologyRuntime{Nodes: []*topologyNode{{Index: 0}}}
	trial.Data()["topology"] = rt
	y.fireNemesis(trial, rt, y.cfg.Nemesis.Actions[0], rand.New(rand.NewSource(1)), time.Now())
	if evs, _ := rt.nemesisEvents(); len(evs) != 1 || !strings.Contains(evs[0].Details, "error=no crashfs mount") {
		t.Fatalf("missing mount events: %+v", evs)
	}
	rt.Nemesis.Events = append(rt.Nemesis.Events,
		NemesisEvent{Action: "power_cut", Targets: []string{"node_0"}, Details: "dropped_files=0 dropped_bytes=0 restarted"})
	outcomes, _ := y.evalProperties(trial)
	tallies := y.propertyTallies()
	observeProperties(tallies, outcomes)
	if got := unmetSometimes(tallies, false); len(got) != 1 || got[0].Hits != 0 {
		t.Fatalf("no-op cuts counted: %+v", tallies)
	}
	rt.Nemesis.Events = append(rt.Nemesis.Events,
		NemesisEvent{Action: "power_cut", Targets: []string{"node_0"}, Details: "dropped_files=1 dropped_bytes=0 restarted"})
	outcomes, _ = y.evalProperties(trial)
	if len(outcomes) != 1 || !outcomes[0].Hit {
		t.Fatalf("size-only cut missed: %+v", outcomes)
	}
}

func TestCrashFSTopologyMountPath(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "node0")
	if err := makeTopologyMountDir(root, dir+"/"); err != nil {
		t.Fatal(err)
	}
	if err := makeTopologyMountDir(root, dir); !errors.Is(err, os.ErrExist) {
		t.Fatalf("reused mount dir: %v", err)
	}
	if err := makeTopologyMountDir(root, root+"/"); err == nil {
		t.Fatal("accepted the trial root as a mount")
	}
	outside := t.TempDir()
	link := filepath.Join(root, "link")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	if err := makeTopologyMountDir(root, filepath.Join(link, "node")); err == nil {
		t.Fatal("accepted mount path through a symlink outside the trial")
	}
}

func TestDurabilityChecksRequireWritesAndPreserveSafetySummary(t *testing.T) {
	quiet := &yamlEventuallyCheck{N: 1}
	if cr, _ := runCoreChecks(coreSpec{ops: []history.OpRecord{{Op: history.OpGet, Status: history.StatusOK}}, set: true}); cr.Verdict != "FAIL" {
		t.Fatalf("zero writes: %+v", cr)
	}
	var bankBalance int64 = 100
	bank := yamlBankCheck{Accounts: 2, InitialBalance: &bankBalance}
	read := history.OpRecord{Op: history.OpReadAll, Status: history.StatusOK, Balances: map[string]int64{"0": 100, "1": 100}}
	if cr, _ := runCoreChecks(coreSpec{ops: []history.OpRecord{read}, bank: &bank, bankFinalReads: []history.OpRecord{read}}); cr.Verdict != "FAIL" || cr.Reason != "bank_no_transfers" {
		t.Fatalf("zero transfers: %+v", cr)
	}

	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v", Status: history.StatusOK, CallNS: 1, ReturnNS: 2},
		{Process: 2, Op: history.OpGet, Key: "k", Status: history.StatusOK, CallNS: 4, ReturnNS: 5},
	}
	obs := []history.Observation{{Key: "k", Status: history.StatusOK, Absent: true}}
	tests := []struct {
		name, verdict, summary string
		spec                   coreSpec
	}{
		{"porcupine", "NONLINEARIZABLE", "NONLINEARIZABLE", coreSpec{ops: ops, porcupine: true, porcupineTimeout: time.Second}},
		{"set", "LOST WRITE", "acknowledged", coreSpec{ops: ops, obs: obs, set: true}},
		{"bank", "FAIL", "bank_conservation", coreSpec{bank: &bank, ops: []history.OpRecord{
			{Op: history.OpReadAll, Status: history.StatusOK, Balances: map[string]int64{"0": 100, "1": 99}},
		}}},
	}
	scenario := writeYAML(t, "name: durability\n")
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			spec := tc.spec
			spec.eventually = quiet
			spec.quietStart, spec.quietEnd = 10, 20
			cr, _ := runCoreChecks(spec)
			if cr.Verdict != tc.verdict || !strings.Contains(cr.Summary, tc.summary) {
				t.Fatalf("safety verdict: %+v", cr)
			}
			out := filepath.Join(t.TempDir(), "bundle")
			facts := replayFacts{Verdict: cr.Verdict, FailureSummary: cr.Summary}
			if err := writeReplayBundle(out, scenario, "/bin/sh", "durability", 1, facts); err != nil {
				t.Fatal(err)
			}
			if text := string(readTestFile(t, filepath.Join(out, "summary.txt"))); !strings.Contains(text, tc.summary) {
				t.Fatalf("summary = %q", text)
			}
			minimized := filepath.Join(out, "minimized")
			_, err := executeShrink(shrinkInput{
				out: minimized, scenarioPath: scenario, binaryPath: "/bin/sh",
				targetName: "durability", seed: 1, verdict: cr.Verdict,
			}, 1, func(_ []NemesisEvent, _ shrinkCall) (string, shrinkObservation, error) {
				return cr.Verdict, shrinkObservation{facts: facts}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			want := readTestFile(t, filepath.Join(out, "summary.txt"))
			if got := readTestFile(t, filepath.Join(minimized, "summary.txt")); string(got) != string(want) {
				t.Fatalf("minimized summary = %q, want %q", got, want)
			}
		})
	}
}

type fakeCrashFS struct {
	calls   []string
	cutOpts []crashfs.CutOptions
}

func (f *fakeCrashFS) Unmount() error { return nil }
func (f *fakeCrashFS) Remount() error { return nil }
func (f *fakeCrashFS) Freeze()        { f.calls = append(f.calls, "freeze") }
func (f *fakeCrashFS) Unfreeze()      { f.calls = append(f.calls, "unfreeze") }
func (f *fakeCrashFS) DropDirty() crashfs.DropStats {
	f.calls = append(f.calls, "drop")
	return crashfs.DropStats{}
}
func (f *fakeCrashFS) Rollback(opts crashfs.CutOptions) crashfs.DropStats {
	f.cutOpts = append(f.cutOpts, opts)
	return f.DropDirty()
}
func (f *fakeCrashFS) Close() error { f.calls = append(f.calls, "close"); return nil }

func TestPowerCutMultiNodeDerivesDistinctTornSeeds(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
	spawn := func(rt *topologyRuntime, idx int) *topologyNode {
		t.Helper()
		cmd := exec.Command("/bin/sleep", "60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		n := &topologyNode{
			Index:    idx,
			PID:      cmd.Process.Pid,
			DataDir:  t.TempDir(),
			cmd:      cmd,
			waitDone: done,
			args:     []string{"/bin/sleep", "60"},
		}
		go y.watchCmd(rt, n, cmd, done, n.PID)
		return n
	}
	m0, m1 := &fakeCrashFS{}, &fakeCrashFS{}
	rt := &topologyRuntime{
		Nodes:       make([]*topologyNode, 2),
		crashMounts: []nodeCrashFS{m0, m1},
	}
	rt.Nodes[0] = spawn(rt, 0)
	rt.Nodes[1] = spawn(rt, 1)
	t.Cleanup(func() { _ = y.stopTopology(rt) })

	opts := crashfs.CutOptions{TornWrites: true, SectorSize: 4096, Seed: 77}
	detail := y.powerCutNodes(rt, []int{0, 1}, 0, opts)
	if len(m0.cutOpts) != 1 || len(m1.cutOpts) != 1 {
		t.Fatalf("cutOpts lens = %d, %d; want 1, 1", len(m0.cutOpts), len(m1.cutOpts))
	}
	if m0.cutOpts[0].Seed != tornWriteSeed(77, 0) || m1.cutOpts[0].Seed != tornWriteSeed(77, 1) {
		t.Fatalf("per-node seeds = %d, %d; want %d, %d",
			m0.cutOpts[0].Seed, m1.cutOpts[0].Seed, tornWriteSeed(77, 0), tornWriteSeed(77, 1))
	}
	if m0.cutOpts[0].Seed == m1.cutOpts[0].Seed {
		t.Fatalf("multi-node seeds collided: %d", m0.cutOpts[0].Seed)
	}
	if nemesisDetail(detail, "torn_seed") != "77" || nemesisDetail(detail, "sector_size") != "4096" {
		t.Fatalf("detail did not preserve event-level seed/sector: %q", detail)
	}
}

func TestPowerCutFreezeUnfreezeOnError(t *testing.T) {
	y := &YAMLAdapter{}
	fake := &fakeCrashFS{}
	rt := &topologyRuntime{
		Nodes:       []*topologyNode{{Index: 0}},
		crashMounts: []nodeCrashFS{fake},
	}
	// Node has no killable process -> killNode fails; Unfreeze must still run.
	detail := y.powerCutNode(rt, 0, 0)
	if !strings.Contains(detail, "error=") {
		t.Fatalf("expected error detail, got %q", detail)
	}
	want := []string{"freeze", "unfreeze"}
	if !slices.Equal(fake.calls, want) {
		t.Fatalf("calls = %v; want %v", fake.calls, want)
	}
}

func TestWaitTopologyReadyCancelsPromptly(t *testing.T) {
	y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{
		Ready: yamlTopoReady{File: "${dir}/never-exists", Timeout: "60s"},
	}}}
	node := &topologyNode{Index: 0, waitDone: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(25 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	err := y.waitTopologyReady(ctx, node, map[string]string{"dir": t.TempDir()}, 60*time.Second)
	elapsed := time.Since(start)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v; want context.Canceled", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("waitTopologyReady took %v after cancel", elapsed)
	}
}

func TestShrinkSkipsRemoveAllWhenUnmountFailed(t *testing.T) {
	// Direct unit check on dropShrinkDir.
	mountedDir := filepath.Join(t.TempDir(), "still-mounted")
	if err := os.Mkdir(mountedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dropShrinkDir(shrinkObservation{dir: mountedDir, unmountFailed: true})
	if _, err := os.Stat(mountedDir); err != nil {
		t.Fatalf("dropShrinkDir removed dir with unmountFailed=true: %v", err)
	}
	dropShrinkDir(shrinkObservation{dir: mountedDir, unmountFailed: false})
	if _, err := os.Stat(mountedDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dropShrinkDir kept dir with unmountFailed=false: %v", err)
	}

	// End-to-end executeShrink check: neither rejected nor kept unmountFailed dirs are removed.
	scenario := writeYAML(t, "name: shrink-unmount\n")
	out := filepath.Join(t.TempDir(), "shrunk-out")
	var preserved []string
	var calls int
	_, err := executeShrink(shrinkInput{
		out:          out,
		scenarioPath: scenario,
		binaryPath:   "/bin/sh",
		targetName:   "shrink-unmount",
		seed:         1,
		verdict:      "FAIL",
		faults: []NemesisEvent{
			{Action: "power_cut", Targets: []string{"node_0"}},
			{Action: "power_cut", Targets: []string{"node_1"}},
		},
	}, 1, func(events []NemesisEvent, _ shrinkCall) (string, shrinkObservation, error) {
		calls++
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "target.log"), []byte("log\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		preserved = append(preserved, dir)
		verdict := "PASS"
		if calls == 1 {
			verdict = "FAIL"
		}
		return verdict, shrinkObservation{
			facts:         replayFacts{Verdict: verdict, HasNemesis: true, Nemesis: events},
			dir:           dir,
			unmountFailed: true,
		}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(preserved) < 2 {
		t.Fatalf("expected multiple shrink trials, got %d", len(preserved))
	}
	for _, dir := range preserved {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("executeShrink deleted unmountFailed dir %s: %v", dir, err)
		}
	}
}

func TestPowerCutZeroDropAppearsInSummaryButNotSometimes(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 10, ReturnNS: 20},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "", Status: history.StatusOK, CallNS: 30, ReturnNS: 40},
	}
	zeroCut := NemesisEvent{
		TimestampNS: 15,
		Action:      "power_cut",
		Targets:     []string{"node_0"},
		Details:     "dropped_files=0 dropped_bytes=0 restarted",
	}
	errCut := NemesisEvent{
		TimestampNS: 16,
		Action:      "power_cut",
		Targets:     []string{"node_0"},
		Details:     "error=no crashfs mount",
	}
	events := []NemesisEvent{zeroCut, errCut}

	// SOMETIMES coverage must still reject dropped_files=0.
	if faultActionFired(events, "power_cut") {
		t.Fatal("zero-drop power_cut satisfied fault_action_fired")
	}
	if faultDuringInflight(ops, events) {
		t.Fatal("zero-drop power_cut satisfied fault_during_inflight")
	}

	// summary.txt must include the executed zero-drop power_cut (with dropped_files/dropped_bytes)
	// and exclude the errored power_cut.
	overlap := overlappingNemesis(events, ops)
	if len(overlap) != 1 || overlap[0].TimestampNS != 15 {
		t.Fatalf("overlappingNemesis = %+v; want only zero-drop event", overlap)
	}
	cr, _ := runCoreChecks(coreSpec{
		ops:              ops,
		nemesis:          events,
		porcupine:        true,
		porcupineTimeout: time.Second,
	})
	if cr.Verdict != "NONLINEARIZABLE" {
		t.Fatalf("verdict = %+v; want NONLINEARIZABLE", cr)
	}
	if !strings.Contains(cr.Summary, "action=power_cut targets=node_0") ||
		!strings.Contains(cr.Summary, "dropped_files=0 dropped_bytes=0") {
		t.Fatalf("summary missing zero-drop power_cut details:\n%s", cr.Summary)
	}
	if strings.Contains(cr.Summary, "timestamp_ns=16") {
		t.Fatalf("summary included errored power_cut:\n%s", cr.Summary)
	}
}

func TestPowerCutScopeValidation(t *testing.T) {
	base := `
name: scope-val
topology:
  nodes: 3
  crash_fs: true
  start: ["/bin/sleep", "60"]
nemesis:
  duration: 50ms
  interval: 30ms
  actions:
    - %s
`
	valid := []struct {
		name      string
		action    string
		wantScope string
	}{
		{"default single", `{ type: power_cut, target: "0" }`, "single"},
		{"explicit single", `{ type: power_cut, scope: single, target: random }`, "single"},
		{"majority", `{ type: power_cut, scope: majority, restart_delay: 100ms }`, "majority"},
		{"all", `{ type: power_cut, scope: all, restart_delay: 100ms }`, "all"},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, tc.action)))
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := y.cfg.Nemesis.Actions[0].Scope; got != tc.wantScope {
				t.Fatalf("scope = %q; want %q", got, tc.wantScope)
			}
		})
	}

	invalid := []struct {
		name    string
		action  string
		wantErr string
	}{
		{"unknown scope", `{ type: power_cut, scope: rack }`, `power_cut scope "rack" not supported`},
		{"majority with target", `{ type: power_cut, scope: majority, target: "0" }`, `does not accept target`},
		{"all with target", `{ type: power_cut, scope: all, target: random }`, `does not accept target`},
		{"scope on kill_node", `{ type: kill_node, scope: all, target: "0" }`, `does not support scope`},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, tc.action)))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v; want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestPowerCutScopeSummaryAndSometimes(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 10, ReturnNS: 20},
		{Process: 2, Op: history.OpGet, Key: "k", Status: history.StatusOK, CallNS: 30, ReturnNS: 40},
	}
	metadata := []NemesisEvent{{Action: "power_cut", Targets: []string{"node_0"}, Details: "dropped_files=0 dropped_bytes=0 dropped_dir_ops=2 restarted"}}
	result, _ := runCoreChecks(coreSpec{ops: ops, porcupine: true, porcupineTimeout: time.Second, nemesis: metadata})
	if !faultActionFired(metadata, "power_cut") || !strings.Contains(result.Summary, "dropped_dir_ops=2") {
		t.Fatalf("metadata-only cut: %s", result.Summary)
	}
	out := filepath.Join(t.TempDir(), "bundle")
	facts := replayFacts{Verdict: result.Verdict, FailureSummary: result.Summary, HasNemesis: true, Nemesis: metadata}
	if err := writeReplayBundle(out, writeYAML(t, "name: dirsync\n"), "/bin/sh", "dirsync", 1, facts); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{"nemesis_events.json", "summary.txt"} {
		if !strings.Contains(string(readTestFile(t, filepath.Join(out, file))), "dropped_dir_ops=2") {
			t.Fatalf("%s missing directory rollback count", file)
		}
	}
	metadata[0].Details = "dropped_files=0 dropped_bytes=0 error=dropped_dir_ops=2"
	if faultActionFired(metadata, "power_cut") {
		t.Fatal("counted rollback counter inside error text")
	}

	zeroAll := []NemesisEvent{{
		TimestampNS: 15,
		Action:      "power_cut",
		Targets:     []string{"node_0", "node_1", "node_2"},
		Details:     "scope=all restart_delay=1s dropped_files=0 dropped_bytes=0 restart_in=1s",
	}}
	if faultActionFired(zeroAll, "power_cut") || faultDuringInflight(ops, zeroAll) {
		t.Fatal("zero-drop scope=all satisfied SOMETIMES")
	}
	cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: zeroAll, porcupine: true, porcupineTimeout: time.Second})
	if !strings.Contains(cr.Summary, "action=power_cut targets=node_0,node_1,node_2") ||
		!strings.Contains(cr.Summary, "scope=all dropped_files=0 dropped_bytes=0") {
		t.Fatalf("summary missing scope=all fields:\n%s", cr.Summary)
	}

	dirtyMajority := []NemesisEvent{{
		TimestampNS: 15,
		Action:      "power_cut",
		Targets:     []string{"node_0", "node_2"},
		Details:     "scope=majority restart_delay=1s dropped_files=4 dropped_bytes=128 restart_in=1s",
	}}
	if !faultActionFired(dirtyMajority, "power_cut") || !faultDuringInflight(ops, dirtyMajority) {
		t.Fatal("dirty scope=majority did not satisfy SOMETIMES")
	}
	cr, _ = runCoreChecks(coreSpec{ops: ops, nemesis: dirtyMajority, porcupine: true, porcupineTimeout: time.Second})
	if !strings.Contains(cr.Summary, "action=power_cut targets=node_0,node_2") ||
		!strings.Contains(cr.Summary, "scope=majority dropped_files=4 dropped_bytes=128") {
		t.Fatalf("summary missing scope=majority fields:\n%s", cr.Summary)
	}
}

func TestPowerCutDrainErrorFencesFailedNode(t *testing.T) {
	origDrain := waitProcessGroupGoneFn
	t.Cleanup(func() { waitProcessGroupGoneFn = origDrain })

	spawnNode := func(y *YAMLAdapter, rt *topologyRuntime, idx int) *topologyNode {
		t.Helper()
		cmd := exec.Command("/bin/sleep", "60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		n := &topologyNode{
			Index:    idx,
			PID:      cmd.Process.Pid,
			DataDir:  t.TempDir(),
			cmd:      cmd,
			waitDone: done,
			args:     []string{"/bin/sleep", "60"},
		}
		go y.watchCmd(rt, n, cmd, done, n.PID)
		return n
	}

	t.Run("single node drain timeout fences restart", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
		fake := &fakeCrashFS{}
		rt := &topologyRuntime{
			Nodes:       make([]*topologyNode, 1),
			crashMounts: []nodeCrashFS{fake},
		}
		rt.Nodes[0] = spawnNode(y, rt, 0)
		oldPID := rt.Nodes[0].PID
		t.Cleanup(func() {
			if err := y.stopTopology(rt); err != nil {
				t.Error(err)
			}
		})

		waitProcessGroupGoneFn = func(pid int, _ time.Duration) error {
			return fmt.Errorf("process group %d still alive after SIGKILL", pid)
		}

		detail := y.powerCutNodes(rt, []int{0}, 0, crashfs.CutOptions{})
		if rt.Nemesis.AbortReason == "" || faultActionFired([]NemesisEvent{{Action: "power_cut", Targets: []string{"node_0"}, Details: detail}}, "power_cut") {
			t.Fatalf("failed cut counted: %s", detail)
		}
		if !strings.Contains(detail, "error=process group") {
			t.Fatalf("detail = %q; want drain error", detail)
		}
		if !slices.Equal(fake.calls, []string{"freeze"}) {
			t.Fatalf("mount calls = %v; want [freeze]", fake.calls)
		}
		rt.mu.Lock()
		dead, newPID := rt.Nodes[0].dead, rt.Nodes[0].PID
		rt.mu.Unlock()
		verifyIncompleteCut(t, y, rt)
		if !dead || newPID != oldPID {
			t.Fatalf("node 0 restarted after drain timeout: dead=%t oldPID=%d newPID=%d", dead, oldPID, newPID)
		}
	})

	t.Run("partial drain failure fences only the affected node", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
		m0, m1 := &fakeCrashFS{}, &fakeCrashFS{}
		rt := &topologyRuntime{
			Nodes:       make([]*topologyNode, 2),
			crashMounts: []nodeCrashFS{m0, m1},
		}
		rt.Nodes[0] = spawnNode(y, rt, 0)
		rt.Nodes[1] = spawnNode(y, rt, 1)
		old0, old1 := rt.Nodes[0].PID, rt.Nodes[1].PID
		t.Cleanup(func() {
			if err := y.stopTopology(rt); err != nil {
				t.Error(err)
			}
		})

		var mu sync.Mutex
		failPID := old1
		waitProcessGroupGoneFn = func(pid int, d time.Duration) error {
			mu.Lock()
			match := pid == failPID
			mu.Unlock()
			if match {
				return fmt.Errorf("process group %d still alive after SIGKILL", pid)
			}
			return origDrain(pid, d)
		}

		detail := y.powerCutNodes(rt, []int{0, 1}, 0, crashfs.CutOptions{})
		if rt.Nemesis.AbortReason == "" || faultActionFired([]NemesisEvent{{Action: "power_cut", Targets: []string{"node_0"}, Details: detail}}, "power_cut") {
			t.Fatalf("failed cut counted: %s", detail)
		}
		if !strings.Contains(detail, "error=process group") {
			t.Fatalf("partial multi-node detail = %q; want surfaced drain error", detail)
		}
		if !slices.Equal(m0.calls, []string{"freeze", "drop", "unfreeze"}) {
			t.Fatalf("m0 calls = %v; want [freeze drop unfreeze]", m0.calls)
		}
		if !slices.Equal(m1.calls, []string{"freeze"}) {
			t.Fatalf("m1 calls = %v; want [freeze]", m1.calls)
		}
		rt.mu.Lock()
		d0, p0 := rt.Nodes[0].dead, rt.Nodes[0].PID
		d1, p1 := rt.Nodes[1].dead, rt.Nodes[1].PID
		rt.mu.Unlock()
		if d0 || p0 == 0 || p0 == old0 {
			t.Fatalf("node 0 did not restart: dead=%t old=%d new=%d", d0, old0, p0)
		}
		verifyIncompleteCut(t, y, rt)
		if !d1 || p1 != old1 {
			t.Fatalf("node 1 restarted after drain timeout: dead=%t old=%d new=%d", d1, old1, p1)
		}
	})
}

func TestKillNodeAlreadyExitedAndExpectedSIGKILL(t *testing.T) {
	t.Run("kill_node tolerates already-exited process without spurious error", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{StopGrace: "20ms"}}}
		cmd := exec.Command("/bin/sh", "-c", "true")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		n := &topologyNode{
			Index:    0,
			PID:      cmd.Process.Pid,
			DataDir:  t.TempDir(),
			cmd:      cmd,
			waitDone: done,
			args:     []string{"/bin/sleep", "60"},
		}
		rt := &topologyRuntime{Nodes: []*topologyNode{n}}
		t.Cleanup(func() { _ = y.stopTopology(rt) })
		go y.watchCmd(rt, n, cmd, done, n.PID)
		<-done

		detail := y.killNodeLater(nil, rt, 0, 0, nil, 0)
		if strings.Contains(detail, "error=") {
			t.Fatalf("killNodeLater on already-exited process returned spurious error: %q", detail)
		}
		rt.mu.Lock()
		dead, pid := rt.Nodes[0].dead, rt.Nodes[0].PID
		rt.mu.Unlock()
		if dead || pid == 0 {
			t.Fatalf("node 0 did not restart after killNodeLater: dead=%t pid=%d", dead, pid)
		}
	})

	t.Run("power_cut rejects process that exited before SIGKILL", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
		cmd := exec.Command("/bin/sh", "-c", "true")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		n := &topologyNode{
			Index:    0,
			PID:      cmd.Process.Pid,
			DataDir:  t.TempDir(),
			cmd:      cmd,
			waitDone: done,
			args:     []string{"/bin/sleep", "60"},
		}
		fake := &fakeCrashFS{}
		rt := &topologyRuntime{Nodes: []*topologyNode{n}, crashMounts: []nodeCrashFS{fake}}
		t.Cleanup(func() { _ = y.stopTopology(rt) })
		go y.watchCmd(rt, n, cmd, done, n.PID)
		<-done

		detail := y.powerCutNode(rt, 0, 0)
		if !strings.Contains(detail, "error=") {
			t.Fatalf("power_cut on already-exited node = %q; want error", detail)
		}
		if !slices.Equal(fake.calls, []string{"freeze", "unfreeze"}) {
			t.Fatalf("mount calls = %v; want [freeze unfreeze]", fake.calls)
		}
	})
}

func TestPowerCutPartialFailureReporting(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 10, ReturnNS: 20},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "", Status: history.StatusOK, CallNS: 30, ReturnNS: 40},
	}

	t.Run("fully successful power_cut reported as executed and fired", func(t *testing.T) {
		ev := NemesisEvent{
			TimestampNS: 15,
			Action:      "power_cut",
			Targets:     []string{"node_0", "node_1"},
			Details:     "scope=majority restart_delay=1s dropped_files=3 dropped_bytes=96 restart_in=1s",
		}
		events := []NemesisEvent{ev}
		if !nemesisActionExecuted(ev) || !nemesisActionFired(ev) {
			t.Fatalf("expected full power_cut executed and fired: %+v", ev)
		}
		if !faultActionFired(events, "power_cut") || !faultDuringInflight(ops, events) {
			t.Fatalf("expected full power_cut to satisfy SOMETIMES checks")
		}
		cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: events, porcupine: true, porcupineTimeout: time.Second})
		if !strings.Contains(cr.Summary, "action=power_cut targets=node_0,node_1") ||
			!strings.Contains(cr.Summary, "scope=majority dropped_files=3 dropped_bytes=96") ||
			strings.Contains(cr.Summary, "error=") {
			t.Fatalf("unexpected summary for full power_cut:\n%s", cr.Summary)
		}
	})

	t.Run("partially failed power_cut with dirty drop is reported as run with error preserved", func(t *testing.T) {
		ev := NemesisEvent{
			TimestampNS: 15,
			Action:      "power_cut",
			Targets:     []string{"node_0", "node_1"},
			Details:     "scope=majority restart_delay=1s dropped_files=2 dropped_bytes=64 restart_in=1s error=node 1 exited before SIGKILL",
		}
		events := []NemesisEvent{ev}
		if !nemesisActionExecuted(ev) || !nemesisActionFired(ev) {
			t.Fatalf("expected partial dirty power_cut executed and fired: %+v", ev)
		}
		if !faultActionFired(events, "power_cut") || !faultDuringInflight(ops, events) {
			t.Fatalf("expected partial dirty power_cut to satisfy SOMETIMES checks")
		}
		cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: events, porcupine: true, porcupineTimeout: time.Second})
		if !strings.Contains(cr.Summary, "action=power_cut targets=node_0,node_1") ||
			!strings.Contains(cr.Summary, "scope=majority dropped_files=2 dropped_bytes=64 error=node 1 exited before SIGKILL") {
			t.Fatalf("summary dropped or altered partial power_cut:\n%s", cr.Summary)
		}
	})

	t.Run("partially failed power_cut with zero drop appears in summary but not SOMETIMES", func(t *testing.T) {
		ev := NemesisEvent{
			TimestampNS: 15,
			Action:      "power_cut",
			Targets:     []string{"node_0", "node_1", "node_2"},
			Details:     "scope=all restart_delay=0s dropped_files=0 dropped_bytes=0 restarted error=node 2 exited before SIGKILL",
		}
		events := []NemesisEvent{ev}
		if !nemesisActionExecuted(ev) {
			t.Fatalf("expected partial zero-drop power_cut executed: %+v", ev)
		}
		if nemesisActionFired(ev) || faultActionFired(events, "power_cut") || faultDuringInflight(ops, events) {
			t.Fatalf("zero-drop partial power_cut must not satisfy SOMETIMES checks")
		}
		cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: events, porcupine: true, porcupineTimeout: time.Second})
		if !strings.Contains(cr.Summary, "scope=all dropped_files=0 dropped_bytes=0 error=node 2 exited before SIGKILL") {
			t.Fatalf("summary missing zero-drop partial power_cut:\n%s", cr.Summary)
		}
	})

	t.Run("completely failed or skipped power_cut with zero nodes affected is reported as not run", func(t *testing.T) {
		cases := []NemesisEvent{
			{
				TimestampNS: 15,
				Action:      "power_cut",
				Targets:     []string{"node_0"},
				Details:     "scope=single restart_delay=0s error=no crashfs mount",
			},
			{
				TimestampNS: 15,
				Action:      "power_cut",
				Targets:     nil,
				Details:     "scope=all restart_delay=0s error=no running topology nodes",
			},
			{
				TimestampNS: 15,
				Action:      "power_cut",
				Targets:     []string{"node_0", "node_1"},
				Details:     "scope=majority restart_delay=0s error=node 0 exited before SIGKILL dropped_files=1",
			},
		}
		for _, ev := range cases {
			if nemesisActionExecuted(ev) || nemesisActionFired(ev) {
				t.Fatalf("unexecuted power_cut must not be reported as run: %+v", ev)
			}
			events := []NemesisEvent{ev}
			if faultActionFired(events, "power_cut") || faultDuringInflight(ops, events) {
				t.Fatalf("unexecuted power_cut satisfied SOMETIMES: %+v", ev)
			}
			cr, _ := runCoreChecks(coreSpec{ops: ops, nemesis: events, porcupine: true, porcupineTimeout: time.Second})
			if !strings.Contains(cr.Summary, "nemesis:\n(none)\n") {
				t.Fatalf("summary included unexecuted power_cut:\n%s", cr.Summary)
			}
		}
	})
}

// Run final adjudication on a ready topology with an active nemesis. It
// must surface the drain failure even without a sometimes property.
func verifyIncompleteCut(t *testing.T, y *YAMLAdapter, rt *topologyRuntime) {
	t.Helper()
	y.cfg.Nemesis.Actions = []yamlNemesisAction{{Type: "power_cut"}}
	rt.AllReady = true
	trial := NewBaseTrial(1, t.TempDir(), "", "")
	trial.Data()["topology"] = rt
	got := y.CheckNamed(trial, true, "")
	if got.Verdict != "UNKNOWN" || !strings.Contains(got.Reason, "incomplete power cut") {
		t.Fatalf("incomplete cut verdict: %+v", got)
	}
	if !rt.Stopped || rt.stopErr != nil {
		t.Fatalf("teardown: stopped=%t err=%v", rt.Stopped, rt.stopErr)
	}
}

type orderedCrashFS struct {
	id         int
	log        *[]string
	unmountErr error
	remountErr error
}

func (f *orderedCrashFS) record(op string) {
	*f.log = append(*f.log, fmt.Sprintf("%d:%s", f.id, op))
}
func (f *orderedCrashFS) Freeze() { f.record("freeze") }
func (f *orderedCrashFS) Unmount() error {
	f.record("unmount")
	return f.unmountErr
}
func (f *orderedCrashFS) Rollback(crashfs.CutOptions) crashfs.DropStats {
	f.record("rollback")
	return crashfs.DropStats{Files: 1, Bytes: 4096}
}
func (f *orderedCrashFS) Remount() error {
	f.record("remount")
	return f.remountErr
}
func (f *orderedCrashFS) Unfreeze()    { f.record("unfreeze") }
func (f *orderedCrashFS) Close() error { f.record("close"); return nil }

func TestPowerCutFiveStepLifecycleAndMountErrors(t *testing.T) {
	spawn := func(y *YAMLAdapter, rt *topologyRuntime, idx int) *topologyNode {
		t.Helper()
		cmd := exec.Command("/bin/sleep", "60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		n := &topologyNode{
			Index: idx, PID: cmd.Process.Pid, DataDir: t.TempDir(),
			cmd: cmd, waitDone: done, args: []string{"/bin/sleep", "60"},
		}
		go y.watchCmd(rt, n, cmd, done, n.PID)
		return n
	}

	t.Run("strict five-step phase ordering across multi-node cut", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
		var log []string
		m0 := &orderedCrashFS{id: 0, log: &log}
		m1 := &orderedCrashFS{id: 1, log: &log}
		rt := &topologyRuntime{Nodes: make([]*topologyNode, 2), crashMounts: []nodeCrashFS{m0, m1}}
		rt.Nodes[0] = spawn(y, rt, 0)
		rt.Nodes[1] = spawn(y, rt, 1)
		t.Cleanup(func() { _ = y.stopTopology(rt) })

		// Pass unsorted duplicate indices; Freeze/Unmount/Rollback/Remount/Unfreeze
		// must execute in deterministic sorted node order across all phases.
		detail := y.powerCutNodes(rt, []int{1, 0, 1}, 0, crashfs.CutOptions{})
		if strings.Contains(detail, "error=") || strings.Contains(detail, "cut_incomplete") {
			t.Fatalf("unexpected cut failure: %s", detail)
		}
		want := []string{
			"0:freeze", "1:freeze",
			"0:unmount", "1:unmount",
			"0:rollback", "1:rollback",
			"0:remount", "1:remount",
			"0:unfreeze", "1:unfreeze",
		}
		if !slices.Equal(log, want) {
			t.Fatalf("phase order = %v; want %v", log, want)
		}
	})

	t.Run("unmount EBUSY skips rollback remount and restart", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
		var log []string
		m0 := &orderedCrashFS{id: 0, log: &log, unmountErr: syscall.EBUSY}
		rt := &topologyRuntime{Nodes: make([]*topologyNode, 1), crashMounts: []nodeCrashFS{m0}}
		rt.Nodes[0] = spawn(y, rt, 0)
		oldPID := rt.Nodes[0].PID
		t.Cleanup(func() { _ = y.stopTopology(rt) })

		detail := y.powerCutNodes(rt, []int{0}, 0, crashfs.CutOptions{})
		if !strings.Contains(detail, "cut_incomplete=true") || !strings.Contains(detail, "node 0 unmount") {
			t.Fatalf("unmount error detail = %q", detail)
		}
		if faultActionFired([]NemesisEvent{{Action: "power_cut", Targets: []string{"node_0"}, Details: detail}}, "power_cut") {
			t.Fatalf("incomplete unmount cut satisfied sometimes: %q", detail)
		}
		want := []string{"0:freeze", "0:unmount"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls = %v; want %v", log, want)
		}
		rt.mu.Lock()
		dead, pid := rt.Nodes[0].dead, rt.Nodes[0].PID
		rt.mu.Unlock()
		if !dead || pid != oldPID {
			t.Fatalf("node restarted after failed unmount: dead=%t old=%d new=%d", dead, oldPID, pid)
		}
		verifyIncompleteCut(t, y, rt)
	})

	t.Run("remount failure skips unfreeze and restart", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
		var log []string
		m0 := &orderedCrashFS{id: 0, log: &log, remountErr: errors.New("fuse unavailable")}
		rt := &topologyRuntime{Nodes: make([]*topologyNode, 1), crashMounts: []nodeCrashFS{m0}}
		rt.Nodes[0] = spawn(y, rt, 0)
		oldPID := rt.Nodes[0].PID
		t.Cleanup(func() { _ = y.stopTopology(rt) })

		detail := y.powerCutNodes(rt, []int{0}, 0, crashfs.CutOptions{})
		if !strings.Contains(detail, "cut_incomplete=true") || !strings.Contains(detail, "node 0 remount") {
			t.Fatalf("remount error detail = %q", detail)
		}
		if faultActionFired([]NemesisEvent{{Action: "power_cut", Targets: []string{"node_0"}, Details: detail}}, "power_cut") {
			t.Fatalf("incomplete remount cut satisfied sometimes: %q", detail)
		}
		want := []string{"0:freeze", "0:unmount", "0:rollback", "0:remount"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls = %v; want %v", log, want)
		}
		rt.mu.Lock()
		dead, pid := rt.Nodes[0].dead, rt.Nodes[0].PID
		rt.mu.Unlock()
		if !dead || pid != oldPID {
			t.Fatalf("node restarted after failed remount: dead=%t old=%d new=%d", dead, oldPID, pid)
		}
		verifyIncompleteCut(t, y, rt)
	})

	t.Run("second cut on cutFailed node cancels schedule keeps mount frozen and preserves AbortReason", func(t *testing.T) {
		y := &YAMLAdapter{cfg: yamlTarget{Topology: yamlTopology{CrashFS: true, StopGrace: "20ms"}}}
		var log []string
		m0 := &orderedCrashFS{id: 0, log: &log, unmountErr: syscall.EBUSY}
		rt := &topologyRuntime{Nodes: make([]*topologyNode, 1), crashMounts: []nodeCrashFS{m0}}
		rt.Nodes[0] = spawn(y, rt, 0)
		t.Cleanup(func() { _ = y.stopTopology(rt) })

		trial := NewBaseTrial(1, t.TempDir(), "", "")
		schedCtx, schedCancel := beginNemesisSchedule(trial)
		defer schedCancel()

		detail1 := y.powerCutNodesFor(trial, rt, []int{0}, 0, crashfs.CutOptions{})
		if !strings.Contains(detail1, "cut_incomplete=true") || !strings.Contains(detail1, "node 0 unmount") {
			t.Fatalf("first cut detail = %q", detail1)
		}
		if schedCtx.Err() == nil {
			t.Fatalf("expected nemesis_cancel to be invoked immediately on incomplete cut")
		}
		rt.mu.Lock()
		origReason := rt.Nemesis.AbortReason
		cutFailed := rt.Nodes[0].cutFailed
		rt.mu.Unlock()
		if !cutFailed {
			t.Fatalf("expected node 0 cutFailed=true after unmount EBUSY")
		}
		if !strings.Contains(origReason, "node 0 unmount") {
			t.Fatalf("AbortReason = %q; want node 0 unmount error", origReason)
		}

		// A second cut targeting the same cutFailed node must never unfreeze
		// the mount (even when killNode returns gen=0) and must preserve the
		// original unmount AbortReason.
		detail2 := y.powerCutNodesFor(trial, rt, []int{0}, 0, crashfs.CutOptions{})
		if !strings.Contains(detail2, "cut_incomplete=true") {
			t.Fatalf("second cut detail = %q", detail2)
		}
		if slices.Contains(log, "0:unfreeze") {
			t.Fatalf("cutFailed mount was unfrozen on second cut: %v", log)
		}
		want := []string{"0:freeze", "0:unmount", "0:freeze"}
		if !slices.Equal(log, want) {
			t.Fatalf("calls = %v; want %v", log, want)
		}
		rt.mu.Lock()
		afterReason := rt.Nemesis.AbortReason
		rt.mu.Unlock()
		if afterReason != origReason {
			t.Fatalf("AbortReason overwritten: got %q, want %q", afterReason, origReason)
		}
	})
}

func TestCrashFSIOModeConfigValidation(t *testing.T) {
	base := `
name: io-mode
topology:
  nodes: 1
  crash_fs: %t
%s  start: ["/bin/sleep", "1"]
`
	y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, true, "")))
	if err != nil {
		t.Fatal(err)
	}
	if y.cfg.Topology.CrashFSIOMode != string(crashfs.IOModeWriteThrough) {
		t.Fatalf("default crash_fs_io_mode = %q; want %q", y.cfg.Topology.CrashFSIOMode, crashfs.IOModeWriteThrough)
	}
	for _, mode := range []string{"write_through", "direct"} {
		y, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, true, "  crash_fs_io_mode: "+mode+"\n")))
		if err != nil {
			t.Fatalf("mode %s: %v", mode, err)
		}
		if y.cfg.Topology.CrashFSIOMode != mode {
			t.Fatalf("parsed crash_fs_io_mode = %q; want %q", y.cfg.Topology.CrashFSIOMode, mode)
		}
	}
	for _, tc := range []struct {
		name    string
		crashFS bool
		line    string
		wantErr string
	}{
		{"invalid mode", true, "  crash_fs_io_mode: writeback\n", "invalid crashfs io_mode"},
		{"uppercase mode", true, "  crash_fs_io_mode: DIRECT\n", "invalid crashfs io_mode"},
		{"whitespace padded mode", true, "  crash_fs_io_mode: \" direct \"\n", "invalid crashfs io_mode"},
		{"whitespace only with crash_fs", true, "  crash_fs_io_mode: \"   \"\n", "invalid crashfs io_mode"},
		{"requires crash_fs", false, "  crash_fs_io_mode: direct\n", "crash_fs_io_mode requires topology.crash_fs: true"},
		{"whitespace only requires crash_fs", false, "  crash_fs_io_mode: \"   \"\n", "crash_fs_io_mode requires topology.crash_fs: true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, fmt.Sprintf(base, tc.crashFS, tc.line)))
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v; want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestPowerCutFencedOpsReporting(t *testing.T) {
	plain := formatPowerCutDetail(crashfs.DropStats{Files: 1, Bytes: 8}, "restarted", crashfs.CutOptions{}, nil, 0)
	if strings.Contains(plain, "fenced_ops_dropped") {
		t.Fatalf("zero fenced ops unexpectedly printed: %q", plain)
	}
	fenced := formatPowerCutDetail(crashfs.DropStats{Files: 0, Bytes: 0, FencedOps: 4}, "restarted", crashfs.CutOptions{}, nil, 0)
	if !strings.Contains(fenced, "fenced_ops_dropped=4") {
		t.Fatalf("fenced detail = %q; want fenced_ops_dropped=4", fenced)
	}
	ev := NemesisEvent{TimestampNS: 10, Action: "power_cut", Targets: []string{"node_0"}, Details: fenced}
	if faultActionFired([]NemesisEvent{ev}, "power_cut") {
		t.Fatal("fenced_ops_dropped alone must not satisfy fault_action_fired")
	}
	var summary strings.Builder
	formatNemesisSummary(&summary, []NemesisEvent{ev})
	if !strings.Contains(summary.String(), "fenced_ops_dropped=4") {
		t.Fatalf("summary missing fenced_ops_dropped:\n%s", summary.String())
	}
}

func TestAbortedPowerCutOnTimeoutFailStaysUnknown(t *testing.T) {
	origDrain := waitProcessGroupGoneFn
	t.Cleanup(func() { waitProcessGroupGoneFn = origDrain })
	waitProcessGroupGoneFn = func(pid int, _ time.Duration) error {
		return fmt.Errorf("process group %d still alive after SIGKILL", pid)
	}

	y, err := LoadYAMLTarget(writeYAML(t, `
name: aborted-power-cut
topology:
  nodes: 2
  crash_fs: true
  start: ["/bin/sleep", "60"]
  stop_grace: 20ms
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: power_cut, target: "0" }
check:
  rules:
    - else: PASS
  convergence:
    cmd: ["/bin/sh", "-c", "exit 1"]
    timeout: 200ms
    poll_interval: 50ms
    settle_reads: 1
    on_timeout: fail
`))
	if err != nil {
		t.Fatal(err)
	}

	spawn := func(rt *topologyRuntime, idx int) *topologyNode {
		t.Helper()
		cmd := exec.Command("/bin/sleep", "60")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		n := &topologyNode{
			Index:    idx,
			ID:       fmt.Sprintf("node_%d", idx),
			PID:      cmd.Process.Pid,
			DataDir:  t.TempDir(),
			cmd:      cmd,
			waitDone: done,
			args:     []string{"/bin/sleep", "60"},
		}
		go y.watchCmd(rt, n, cmd, done, n.PID)
		return n
	}

	rt := &topologyRuntime{
		Nodes:       make([]*topologyNode, 2),
		crashMounts: []nodeCrashFS{&fakeCrashFS{}, &fakeCrashFS{}},
		AllReady:    true,
	}
	rt.Nodes[0] = spawn(rt, 0)
	rt.Nodes[1] = spawn(rt, 1)
	t.Cleanup(func() {
		if err := y.stopTopology(rt); err != nil {
			t.Error(err)
		}
	})

	detail := y.powerCutNodes(rt, []int{0}, 0, crashfs.CutOptions{})
	if !strings.Contains(detail, "cut_incomplete=true") {
		t.Fatalf("detail = %q; want cut_incomplete", detail)
	}
	if rt.Nemesis == nil || rt.Nemesis.AbortReason == "" {
		t.Fatal("aborted power_cut left AbortReason empty")
	}

	trial := NewBaseTrial(1, t.TempDir(), "", "")
	trial.Data()["topology"] = rt
	got := y.CheckNamed(trial, true, "")
	if got.Verdict != "UNKNOWN" {
		t.Fatalf("aborted power_cut verdict = %s reason %s; want UNKNOWN", got.Verdict, got.Reason)
	}
	if !strings.Contains(got.Reason, "incomplete power cut") {
		t.Fatalf("aborted power_cut reason = %q; want incomplete power cut", got.Reason)
	}
}
