package history

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestPorcupineCAS(t *testing.T) {
	for _, tc := range []struct {
		name, old, status, observed, want string
	}{
		{"acknowledged create", "", StatusOK, "new", PorcupinePass},
		{"false acknowledgement", "wrong", StatusOK, "original", PorcupineIllegal},
		{"uncertain match applied", "original", StatusInfo, "new", PorcupinePass},
		{"uncertain match skipped", "original", StatusInfo, "original", PorcupinePass},
		{"uncertain mismatch cannot apply", "wrong", StatusInfo, "new", PorcupineIllegal},
		{"rejection cannot apply", "original", StatusFail, "new", PorcupineIllegal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ops []OpRecord
			if tc.old != "" {
				ops = append(ops, OpRecord{Op: OpPut, Key: "k", Value: "original", CallNS: 1, ReturnNS: 2, Status: StatusOK})
			}
			ops = append(ops,
				OpRecord{Op: OpCas, Key: "k", OldValue: tc.old, Value: "new", CallNS: 3, ReturnNS: 4, Status: tc.status},
				OpRecord{Op: OpGet, Key: "k", Value: tc.observed, CallNS: 5, ReturnNS: 6, Status: StatusOK},
			)
			if got := CheckPorcupine(ops, 0); got.Kind != tc.want || got.Err != nil {
				t.Fatalf("checker returned %s, %v, want %s", got.Kind, got.Err, tc.want)
			}
		})
	}
}

func TestPorcupineAbsentRead(t *testing.T) {
	read := OpRecord{Op: OpGet, Key: "k", CallNS: 3, ReturnNS: 4, Status: StatusOK}
	if got := CheckPorcupine([]OpRecord{read}, 0); got.Kind != PorcupinePass {
		t.Fatalf("absent read of a fresh key = %s", got.Kind)
	}
	write := OpRecord{Op: OpPut, Key: "k", Value: "v", CallNS: 1, ReturnNS: 2, Status: StatusOK}
	report := CheckPorcupine([]OpRecord{write, read}, 0)
	if report.Kind != PorcupineIllegal {
		t.Fatalf("absent read after acknowledged put = %s", report.Kind)
	}
	dir := t.TempDir()
	blocked := filepath.Join(dir, "file")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := report.WriteHTML(filepath.Join(blocked, "trace.html")); err == nil {
		t.Fatal("trace write succeeded through a regular file")
	}
}

func TestFailureWindowCapsOverlappingOperations(t *testing.T) {
	ops := []OpRecord{{Process: 0, Op: OpGet, Key: "k", Value: "never written", CallNS: 10, ReturnNS: 20, Status: StatusOK}}
	for i := 1; i <= 8; i++ {
		ops = append(ops, OpRecord{Process: i, Op: OpGet, Key: "k", Value: "never written", CallNS: 11, ReturnNS: 21, Status: StatusOK})
	}
	report := CheckPorcupine(ops, 0)
	window, ok := report.FailureWindow(ops)
	if !ok || window.Key != "k" || len(window.Ops) != 6 || !reflect.DeepEqual(window.Ops[window.Illegal], ops[0]) {
		t.Fatalf("failure window = %+v, %v", window, ok)
	}
	if !slices.IsSortedFunc(window.Ops, func(a, b OpRecord) int { return a.Process - b.Process }) {
		t.Errorf("simultaneous operations are out of process order: %+v", window.Ops)
	}
	if _, ok := report.FailureWindow(nil); ok {
		t.Error("empty history returned a failure window")
	}
}

func TestCheckSetReadBackCompleteness(t *testing.T) {
	ops := []OpRecord{
		{Op: OpPut, Key: "k", Value: "earlier", CallNS: 1, ReturnNS: 3, Status: StatusOK},
		{Op: OpCas, Key: "k", Value: "latest", CallNS: 2, ReturnNS: 3, Status: StatusOK},
		{Op: OpGet, Key: "k", Value: "ambiguous", CallNS: 4, ReturnNS: 5, Status: StatusInfo},
	}
	for _, tc := range []struct {
		name         string
		obs          []Observation
		want, reason string
	}{
		{"no observations", nil, "unknown", "no read-back"},
		{"indeterminate", []Observation{{Key: "other", Status: StatusOK}, {Key: "k", Status: StatusInfo}}, "unknown", "key k: read-back indeterminate"},
		{"read cannot overwrite", []Observation{{Key: "k", Value: "ambiguous", Status: StatusOK}}, "fail", `key k: acknowledged "latest" missing, read "ambiguous"`},
		{"latest wins ties", []Observation{{Key: "k", Value: "latest", Status: StatusOK}}, "pass", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if kind, reason := CheckSet(ops, tc.obs); kind != tc.want || reason != tc.reason {
				t.Errorf("CheckSet = %q, %q, want %q, %q", kind, reason, tc.want, tc.reason)
			}
		})
	}
}

func TestReadJSONLRejectsCorruption(t *testing.T) {
	if _, err := ReadJSONL(strings.NewReader("{}\n{bad json}\n")); err == nil {
		t.Error("accepted malformed JSON")
	}
	broken := errors.New("failed to read history")
	if _, err := ReadJSONL(failingHistoryReader{broken}); !errors.Is(err, broken) {
		t.Errorf("ReadJSONL error = %v, want %v", err, broken)
	}
}

type failingHistoryReader struct{ err error }

func (r failingHistoryReader) Read([]byte) (int, error) { return 0, r.err }
