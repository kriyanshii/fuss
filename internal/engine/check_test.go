package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
	"github.com/kriyanshii/fuss/internal/crashfs"
)

func TestReadOnlyKVHistoryIsUnknown(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpGet, Key: "k", Status: history.StatusOK, CallNS: 1, ReturnNS: 2},
		{Process: 2, Op: history.OpGet, Key: "k", Status: history.StatusOK, CallNS: 3, ReturnNS: 4},
		{Process: 3, Op: history.OpGet, Key: "k", Status: history.StatusOK, CallNS: 5, ReturnNS: 6},
		{Process: 4, Op: history.OpGet, Key: "k", Status: history.StatusOK, CallNS: 7, ReturnNS: 8},
		{Process: 5, Op: history.OpGet, Key: "k", Status: history.StatusOK, CallNS: 9, ReturnNS: 10},
	}
	cr, _ := runCoreChecks(coreSpec{ops: ops, porcupine: true, porcupineTimeout: time.Second})
	if cr.Verdict != "UNKNOWN" || cr.Reason != "no_acknowledged_writes" {
		t.Fatalf("read-only KV: %+v", cr)
	}

	withWrite := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "a", Status: history.StatusOK, CallNS: 0, ReturnNS: 1},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "a", Found: true, Status: history.StatusOK, CallNS: 3, ReturnNS: 4},
	}
	cr, _ = runCoreChecks(coreSpec{ops: withWrite, porcupine: true, porcupineTimeout: time.Second})
	if cr.Verdict != "PASS" {
		t.Fatalf("KV history with an acknowledged write: %+v", cr)
	}

	cr, _ = runCoreChecks(coreSpec{ops: ops, set: true})
	if cr.Verdict != "FAIL" || cr.Reason != "no_acknowledged_writes" {
		t.Fatalf("set mode still fails closed: %+v", cr)
	}

	cr, _ = runCoreChecks(coreSpec{ops: ops, porcupine: true, porcupineTimeout: time.Second, verifyAcks: true})
	if cr.Verdict != "PASS" {
		t.Fatalf("verify_acks owns the no-write verdict: %+v", cr)
	}
}

func TestPowerCutZeroDropNodesCutFiresSometimes(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 10, ReturnNS: 20},
		{Process: 2, Op: history.OpGet, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 30, ReturnNS: 40},
	}
	detail := formatPowerCutDetail(crashfs.DropStats{}, "restarted", crashfs.CutOptions{}, nil, 1)
	if !strings.Contains(detail, "nodes_cut=1") || !strings.Contains(detail, "dropped_files=0") || !strings.Contains(detail, "dropped_dir_ops=0") {
		t.Fatalf("detail = %q", detail)
	}
	ev := NemesisEvent{TimestampNS: 15, Action: "power_cut", Targets: []string{"node_0"}, Details: detail}
	events := []NemesisEvent{ev}
	if !nemesisActionExecuted(ev) || !nemesisActionFired(ev) {
		t.Fatalf("completed zero-drop cut did not fire: %q", detail)
	}
	if !faultActionFired(events, "power_cut") || !faultDuringInflight(ops, events) {
		t.Fatal("completed zero-drop cut did not satisfy sometimes checks")
	}
}

func TestPowerCutErroredOrEmptyDoesNotFire(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 10, ReturnNS: 20},
	}
	cases := []NemesisEvent{
		{TimestampNS: 15, Action: "power_cut", Targets: []string{"node_0"}, Details: "dropped_files=0 dropped_bytes=0 dropped_dir_ops=0 nodes_cut=1 restarted error=node 0 remount failed"},
		{TimestampNS: 15, Action: "power_cut", Targets: []string{"node_0"}, Details: "dropped_files=0 dropped_bytes=0 dropped_dir_ops=0 nodes_cut=0 restarted"},
		{TimestampNS: 15, Action: "power_cut", Targets: nil, Details: "error=no running topology nodes"},
		{TimestampNS: 15, Action: "power_cut", Targets: []string{"node_0"}, Details: "dropped_files=0 dropped_bytes=0 dropped_dir_ops=0 nodes_cut=1 cut_incomplete=true"},
		{TimestampNS: 15, Action: "power_cut", Targets: []string{"node_0"}, Details: formatPowerCutDetail(crashfs.DropStats{FencedOps: 4}, "restarted", crashfs.CutOptions{}, nil, 0)},
	}
	for _, ev := range cases {
		events := []NemesisEvent{ev}
		if nemesisActionFired(ev) || faultActionFired(events, "power_cut") || faultDuringInflight(ops, events) {
			t.Fatalf("non-completed cut fired: %q", ev.Details)
		}
	}
}

func TestPowerCutNonZeroDropStillFires(t *testing.T) {
	ops := []history.OpRecord{
		{Process: 1, Op: history.OpPut, Key: "k", Value: "v1", Status: history.StatusOK, CallNS: 10, ReturnNS: 20},
	}
	cases := []string{
		"dropped_files=1 dropped_bytes=8 dropped_dir_ops=0 removed_inodes=0 restarted",
		"dropped_files=0 dropped_bytes=0 dropped_dir_ops=2 removed_inodes=2 restarted",
		"dropped_files=0 dropped_bytes=0 dropped_dir_ops=0 torn_files=1 torn_bytes=4096 restarted",
		formatPowerCutDetail(crashfs.DropStats{Files: 2, Bytes: 9, DirOps: 1, RemovedInodes: 1}, "restart_in=3s", crashfs.CutOptions{}, nil, 3),
	}
	for _, detail := range cases {
		ev := NemesisEvent{TimestampNS: 15, Action: "power_cut", Targets: []string{"node_0"}, Details: detail}
		if !faultActionFired([]NemesisEvent{ev}, "power_cut") || !faultDuringInflight(ops, []NemesisEvent{ev}) {
			t.Fatalf("non-zero drop did not fire: %q", detail)
		}
	}
}
