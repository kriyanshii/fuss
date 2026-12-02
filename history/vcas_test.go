package history

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPorcupineVersionedCAS(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpGet, Key: "k", Version: new(int64(0)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 1, Op: OpVCas, Key: "k", Value: "a", ExpectedVersion: new(int64(0)), Version: new(int64(14)), CallNS: 3, ReturnNS: 4, Status: StatusOK},
		{Process: 2, Op: OpVCas, Key: "k", Value: "b", ExpectedVersion: new(int64(14)), Version: new(int64(29)), CallNS: 6, ReturnNS: 10, Status: StatusOK},
		{Process: 3, Op: OpVCas, Key: "k", Value: "rejected", ExpectedVersion: new(int64(14)), CallNS: 7, ReturnNS: 11, Status: StatusFail},
		{Process: 4, Op: OpGet, Key: "k", Value: "a", Version: new(int64(14)), CallNS: 8, ReturnNS: 9, Status: StatusOK},
		{Process: 1, Op: OpGet, Key: "k", Value: "b", Version: new(int64(29)), CallNS: 12, ReturnNS: 13, Status: StatusOK},
	}
	if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupinePass {
		t.Fatalf("kind %s, want %s", report.Kind, PorcupinePass)
	}
}

func TestPorcupineVersionedCASDoubleWin_Buggy(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "a", CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 2, Op: OpVCas, Key: "k", Value: "b", ExpectedVersion: new(int64(1)), Version: new(int64(2)), CallNS: 3, ReturnNS: 6, Status: StatusOK},
		{Process: 3, Op: OpVCas, Key: "k", Value: "c", ExpectedVersion: new(int64(1)), Version: new(int64(3)), CallNS: 4, ReturnNS: 7, Status: StatusOK},
	}
	report := CheckPorcupine(ops, time.Second)
	if report.Kind != PorcupineIllegal {
		t.Fatalf("kind %s, want %s", report.Kind, PorcupineIllegal)
	}
	window, ok := report.FailureWindow(ops)
	if !ok || window.Key != "k" {
		t.Fatalf("failure window %+v, ok=%t", window, ok)
	}
	illegal := window.Ops[window.Illegal]
	if illegal.Op != OpVCas || illegal.ExpectedVersion == nil || *illegal.ExpectedVersion != 1 || illegal.Version == nil {
		t.Fatalf("missing versions in illegal operation %+v", illegal)
	}
}

func TestPorcupineStaleVersion_Buggy(t *testing.T) {
	for _, value := range []string{"v0", "v1"} {
		t.Run(value, func(t *testing.T) {
			ops := []OpRecord{
				{Process: 1, Op: OpVCas, Key: "k", Value: "v1", ExpectedVersion: new(int64(0)), Version: new(int64(5)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
				{Process: 2, Op: OpGet, Key: "k", Value: value, Version: new(int64(0)), CallNS: 3, ReturnNS: 4, Status: StatusOK},
			}
			if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupineIllegal {
				t.Fatalf("kind %s, want %s", report.Kind, PorcupineIllegal)
			}
		})
	}
}

func TestPorcupineVersionedPutWithoutCAS(t *testing.T) {
	ops := []OpRecord{
		{Op: OpPut, Key: "k", Value: "a", Version: new(int64(14)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Op: OpPut, Key: "k", Value: "b", Version: new(int64(14)), CallNS: 3, ReturnNS: 4, Status: StatusOK},
	}
	if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupineIllegal {
		t.Fatalf("kind %s, want %s", report.Kind, PorcupineIllegal)
	}
}

func TestPorcupineInfoVersionedCASOpenUntilEnd(t *testing.T) {
	ops := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "a", Version: new(int64(14)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Process: 2, Op: OpVCas, Key: "k", Value: "b", ExpectedVersion: new(int64(14)), CallNS: 3, ReturnNS: 4, Status: StatusInfo},
		{Process: 1, Op: OpGet, Key: "k", Value: "a", Version: new(int64(14)), CallNS: 5, ReturnNS: 6, Status: StatusOK},
	}
	if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupinePass {
		t.Fatalf("unobserved info vcas: %s", report.Kind)
	}
	ops = append(ops, OpRecord{Process: 1, Op: OpGet, Key: "k", Value: "b", Version: new(int64(15)), CallNS: 7, ReturnNS: 8, Status: StatusOK})
	if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupinePass {
		t.Fatalf("late info vcas: %s", report.Kind)
	}
}

func TestCheckSetVersionedCAS(t *testing.T) {
	ops := []OpRecord{
		{Op: OpVCas, Key: "k", Value: "early", CallNS: 1, ReturnNS: 2, Status: StatusInfo},
		{Op: OpVCas, Key: "k", Value: "latest", CallNS: 2, ReturnNS: 4, Status: StatusOK},
		{Op: OpVCas, Key: "k", Value: "uncertain", CallNS: 3, ReturnNS: 5, Status: StatusInfo},
		{Op: OpVCas, Key: "k", Value: "rejected", CallNS: 6, ReturnNS: 7, Status: StatusFail},
	}
	for _, tc := range []struct{ value, want string }{
		{"latest", "pass"}, {"uncertain", "pass"}, {"early", "fail"}, {"rejected", "fail"},
	} {
		if got, reason := CheckSet(ops, []Observation{{Key: "k", Value: tc.value, Status: StatusOK}}); got != tc.want {
			t.Errorf("value %q: %s (%s), want %s", tc.value, got, reason, tc.want)
		}
	}
}

func TestVersionedCASHistoryExports(t *testing.T) {
	ops := []OpRecord{{Op: OpVCas, Key: "k", Value: "v", ExpectedVersion: new(int64(0)), Version: new(int64(29)), CallNS: 1, ReturnNS: 2, Status: StatusOK}}
	body, err := WriteJSONL(ops)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadJSONL(strings.NewReader(string(body)))
	if err != nil || !reflect.DeepEqual(decoded, ops) {
		t.Fatalf("decoded %+v, err=%v", decoded, err)
	}
	lines := strings.Split(string(WriteEDN(ops, nil)), "\n")
	if !strings.Contains(lines[1], `:f :vcas, :value ["k" "v"]`) || !strings.Contains(lines[1], ":expected_version 0") || strings.Contains(lines[1], ":version ") {
		t.Fatalf("EDN invocation %s", lines[1])
	}
	if !strings.Contains(lines[2], ":expected_version 0, :version 29") {
		t.Fatalf("EDN completion %s", lines[2])
	}
}
