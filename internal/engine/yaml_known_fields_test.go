package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestYAMLUnknownFieldRejection(t *testing.T) {
	const head = "name: fixture\n"
	for _, tc := range []struct {
		name, body, want string
	}{
		{"top-level typo", "quite_period: 1s\n", "quite_period"},
		{"workload typo", "workload:\n  quite_period: 1s\n", "quite_period"},
		{"topology typo", "topology:\n  quite_period: 1s\n", "quite_period"},
		{"unknown cluster block", "cluster:\n  quite_period: 1s\n", "cluster"},
		{"nemesis typo", "nemesis:\n  quite_period: 1s\n", "quite_period"},
		{"min_hits on properties", "properties:\n  min_hits: 1\n  sometimes:\n    - info_ops_observed: true\n", "min_hits"},
		{"min_hits inside fault_during_inflight", "properties:\n  sometimes:\n    - fault_during_inflight:\n        min_hits: 1\n", "min_hits"},
		{"min_hits inside info_ops_observed", "properties:\n  sometimes:\n    - info_ops_observed:\n        min_hits: 1\n", "min_hits"},
		{"unknown run_command field", "nemesis:\n  actions:\n    - type: run_command\n      cmd: [/bin/true]\n      quite_period: 1s\n", "quite_period"},
		{"unknown isolate field", "fault:\n  isolate:\n    node: node_0\n    quite_period: 1s\n", "quite_period"},
		{"unknown pause field", "fault:\n  pause:\n    node: node_0\n    quite_period: 1s\n", "quite_period"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, head+tc.body))
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "not found") {
				t.Fatalf("LoadYAMLTarget error = %v, want unknown field %q", err, tc.want)
			}
		})
	}
}

func TestYAMLEmptyDocument(t *testing.T) {
	for _, tc := range []struct{ name, body string }{
		{"empty", ""},
		{"comment only", "# nothing to see\n"},
		{"whitespace", "\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadYAMLTarget(writeYAML(t, tc.body))
			if err == nil || !strings.Contains(err.Error(), "empty YAML document") {
				t.Fatalf("LoadYAMLTarget error = %v, want empty YAML document", err)
			}
		})
	}
}

func TestYAMLKnownFieldsExamples(t *testing.T) {
	walkStrictYAML(t, "examples", true)
}

func TestYAMLKnownFieldsFixtures(t *testing.T) {
	walkStrictYAML(t, filepath.Join("testdata", "yaml"), false)
}

func walkStrictYAML(t *testing.T, root string, requireLoad bool) {
	t.Helper()
	var files []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".yaml") {
			return nil
		}
		files = append(files, path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatalf("no yaml files under %s", root)
	}
	for _, path := range files {
		_, err := LoadYAMLTarget(path)
		if err == nil {
			continue
		}
		if strings.Contains(err.Error(), "not found") {
			t.Errorf("%s: strict parse rejected a field: %v", path, err)
		}
		if requireLoad {
			t.Errorf("%s: %v", path, err)
		}
	}
}

func TestCLIUnknownFieldExitsSetup(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"quite_period", "name: typo\nquite_period: 1s\n", "quite_period"},
		{"misplaced min_hits", "name: typo\nproperties:\n  sometimes:\n    - fault_during_inflight:\n        min_hits: 1\n", "min_hits"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, "-target-config", writeYAML(t, tc.body))
			if code != exitSetup || !strings.Contains(stderr, tc.want) {
				t.Fatalf("exit=%d stdout=%q stderr=%q, want setup error containing %q", code, stdout, stderr, tc.want)
			}
		})
	}
}
