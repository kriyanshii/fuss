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

func TestPorcupineInfoVersionedCASWithGlobalRevisions(t *testing.T) {
	ops := []OpRecord{
		{Op: OpPut, Key: "k", Value: "old", Version: new(int64(155)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
		{Op: OpVCas, Key: "k", Value: "val", ExpectedVersion: new(int64(155)), CallNS: 3, ReturnNS: 4, Status: StatusInfo},
		{Op: OpGet, Key: "k", Value: "val", Version: new(int64(170)), CallNS: 5, ReturnNS: 6, Status: StatusOK},
	}
	if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupinePass {
		t.Fatalf("revision gap: kind %s, want %s", report.Kind, PorcupinePass)
	}
	for _, tc := range []struct {
		name, value, want string
		version           int64
	}{
		{"same revision", "val", PorcupinePass, 170},
		{"lower revision", "val", PorcupineIllegal, 165},
		{"higher revision", "val", PorcupineIllegal, 171},
		{"old value", "old", PorcupineIllegal, 155},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := append(ops, OpRecord{
				Op: OpGet, Key: "k", Value: tc.value, Version: &tc.version,
				CallNS: 7, ReturnNS: 8, Status: StatusOK,
			})
			if report := CheckPorcupine(reads, time.Second); report.Kind != tc.want {
				t.Fatalf("kind %s, want %s", report.Kind, tc.want)
			}
		})
	}
}

func TestPorcupineVersionedCASAfterVersionlessWrite(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		expected   int64
		written    *int64
		read       int64
	}{
		{"advances expectation and revision", PorcupinePass, 170, new(int64(186)), 186},
		{"expectation equals lower bound", PorcupineIllegal, 155, new(int64(186)), 186},
		{"revision equals expectation", PorcupineIllegal, 170, new(int64(170)), 170},
		{"versionless CAS raises lower bound", PorcupineIllegal, 170, nil, 170},
		{"read above new lower bound", PorcupinePass, 170, nil, 186},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ops := []OpRecord{
				{Op: OpPut, Key: "k", Value: "old", Version: new(int64(155)), CallNS: 1, ReturnNS: 2, Status: StatusOK},
				{Op: OpPut, Key: "k", Value: "middle", CallNS: 3, ReturnNS: 4, Status: StatusOK},
				{Op: OpVCas, Key: "k", Value: "new", ExpectedVersion: &tc.expected, Version: tc.written, CallNS: 5, ReturnNS: 6, Status: StatusOK},
				{Op: OpGet, Key: "k", Value: "new", Version: &tc.read, CallNS: 7, ReturnNS: 8, Status: StatusOK},
			}
			if report := CheckPorcupine(ops, time.Second); report.Kind != tc.want {
				t.Fatalf("kind %s, want %s", report.Kind, tc.want)
			}
		})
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

func TestPorcupineVersionLowerBoundAdvancesOnUnversionedWrites(t *testing.T) {
	// Bug 2.1 case 1: info vcas(0) observed by an unversioned get must have
	// version >= 1, so a subsequent put returning version=1 is illegal.
	ops := []OpRecord{
		{Process: 1, Op: OpVCas, Key: "k", Value: "v1", ExpectedVersion: new(int64(0)), CallNS: 10, ReturnNS: 20, Status: StatusInfo},
		{Process: 2, Op: OpGet, Key: "k", Value: "v1", CallNS: 25, ReturnNS: 30, Status: StatusOK},
		{Process: 3, Op: OpPut, Key: "k", Value: "v2", Version: new(int64(1)), CallNS: 35, ReturnNS: 40, Status: StatusOK},
	}
	if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupineIllegal {
		t.Fatalf("vcas(0) info -> put(ver=1): kind %s, want %s", report.Kind, PorcupineIllegal)
	}
	ops[2].Version = new(int64(2))
	if report := CheckPorcupine(ops, time.Second); report.Kind != PorcupinePass {
		t.Fatalf("vcas(0) info -> put(ver=2): kind %s, want %s", report.Kind, PorcupinePass)
	}

	// Bug 2.1 case 2: two sequential unversioned puts advance version to >= 2,
	// so a subsequent vcas expecting version 1 is stale and illegal.
	stale := []OpRecord{
		{Process: 1, Op: OpPut, Key: "k", Value: "v1", CallNS: 10, ReturnNS: 20, Status: StatusOK},
		{Process: 2, Op: OpPut, Key: "k", Value: "v2", CallNS: 30, ReturnNS: 40, Status: StatusOK},
		{Process: 3, Op: OpVCas, Key: "k", Value: "v3", ExpectedVersion: new(int64(1)), Version: new(int64(2)), CallNS: 50, ReturnNS: 60, Status: StatusOK},
	}
	if report := CheckPorcupine(stale, time.Second); report.Kind != PorcupineIllegal {
		t.Fatalf("put(nil) -> put(nil) -> vcas(expected=1): kind %s, want %s", report.Kind, PorcupineIllegal)
	}
	stale[2].ExpectedVersion = new(int64(2))
	stale[2].Version = new(int64(3))
	if report := CheckPorcupine(stale, time.Second); report.Kind != PorcupinePass {
		t.Fatalf("put(nil) -> put(nil) -> vcas(expected=2,ver=3): kind %s, want %s", report.Kind, PorcupinePass)
	}
}
