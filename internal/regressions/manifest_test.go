package regressions

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadValidManifest(t *testing.T) {
	dir := t.TempDir()
	scenario := writeFile(t, dir, "scenario.yaml", "name: demo\n")
	sum := fileSum(t, scenario)
	manifest := writeFile(t, dir, "regressions.yaml", `
version: 1
entries:
  - id: demo-seed-1
    scenario: scenario.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: scenario.yaml
        sha256: `+sum+`
`)
	got, err := Load(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Entries) != 1 || got.Entries[0].ID != "demo-seed-1" {
		t.Fatalf("entries = %+v", got.Entries)
	}
	if got.Entries[0].ResolvedScenario != filepath.Clean(scenario) {
		t.Fatalf("resolved scenario = %s", got.Entries[0].ResolvedScenario)
	}
	mismatches, err := VerifyLocks(got)
	if err != nil {
		t.Fatal(err)
	}
	if len(mismatches) != 0 {
		t.Fatalf("mismatches = %+v", mismatches)
	}
}

func TestLoadRejectsInvalidManifests(t *testing.T) {
	dir := t.TempDir()
	scenario := writeFile(t, dir, "scenario.yaml", "name: demo\n")
	sum := fileSum(t, scenario)
	other := writeFile(t, dir, "checker.sh", "#!/bin/sh\n")
	otherSum := fileSum(t, other)

	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "bad version",
			body: "version: 2\nentries:\n  - id: a\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: PASS\n    lock_files:\n      - path: scenario.yaml\n        sha256: " + sum + "\n",
			want: "unsupported version",
		},
		{
			name: "empty entries",
			body: "version: 1\nentries: []\n",
			want: "entries is empty",
		},
		{
			name: "empty id",
			body: "version: 1\nentries:\n  - id: \"\"\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: PASS\n    lock_files:\n      - path: scenario.yaml\n        sha256: " + sum + "\n",
			want: "id is empty",
		},
		{
			name: "duplicate id",
			body: "version: 1\nentries:\n  - id: a\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: PASS\n    lock_files:\n      - path: scenario.yaml\n        sha256: " + sum + "\n  - id: a\n    scenario: scenario.yaml\n    seed: 2\n    expected_verdict: PASS\n    lock_files:\n      - path: scenario.yaml\n        sha256: " + sum + "\n",
			want: "duplicate id",
		},
		{
			name: "empty scenario",
			body: "version: 1\nentries:\n  - id: a\n    scenario: \"\"\n    seed: 1\n    expected_verdict: PASS\n    lock_files:\n      - path: scenario.yaml\n        sha256: " + sum + "\n",
			want: "scenario is empty",
		},
		{
			name: "empty verdict",
			body: "version: 1\nentries:\n  - id: a\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: \"\"\n    lock_files:\n      - path: scenario.yaml\n        sha256: " + sum + "\n",
			want: "expected_verdict is empty",
		},
		{
			name: "missing lock_files",
			body: "version: 1\nentries:\n  - id: a\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: PASS\n",
			want: "lock_files is missing",
		},
		{
			name: "scenario not locked",
			body: "version: 1\nentries:\n  - id: a\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: PASS\n    lock_files:\n      - path: checker.sh\n        sha256: " + otherSum + "\n",
			want: "lock_files must include scenario",
		},
		{
			name: "malformed sha256",
			body: "version: 1\nentries:\n  - id: a\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: PASS\n    lock_files:\n      - path: scenario.yaml\n        sha256: not-a-hash\n",
			want: "sha256",
		},
		{
			name: "unknown field",
			body: "version: 1\nextra: true\nentries:\n  - id: a\n    scenario: scenario.yaml\n    seed: 1\n    expected_verdict: PASS\n    lock_files:\n      - path: scenario.yaml\n        sha256: " + sum + "\n",
			want: "extra",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeFile(t, dir, tc.name+".yaml", tc.body)
			_, err := Load(path)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want containing %q", err, tc.want)
			}
		})
	}
}

func TestLoadMissingLockFile(t *testing.T) {
	dir := t.TempDir()
	scenario := writeFile(t, dir, "scenario.yaml", "name: demo\n")
	sum := fileSum(t, scenario)
	path := writeFile(t, dir, "regressions.yaml", `
version: 1
entries:
  - id: a
    scenario: scenario.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: scenario.yaml
        sha256: `+sum+`
      - path: missing.sh
        sha256: `+sum+`
`)
	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), "missing.sh") {
		t.Fatalf("err = %v", err)
	}
}

func TestVerifyLocksDetectsTamper(t *testing.T) {
	dir := t.TempDir()
	scenario := writeFile(t, dir, "scenario.yaml", "name: demo\n")
	sum := fileSum(t, scenario)
	manifest := writeFile(t, dir, "regressions.yaml", `
version: 1
entries:
  - id: a
    scenario: scenario.yaml
    seed: 1
    expected_verdict: PASS
    lock_files:
      - path: scenario.yaml
        sha256: `+strings.ToUpper(sum)+`
`)
	got, err := Load(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(scenario, []byte("name: tampered\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mismatches, err := VerifyLocks(got)
	if err != nil {
		t.Fatal(err)
	}
	if len(mismatches) != 1 || mismatches[0].Path != filepath.Clean(scenario) {
		t.Fatalf("mismatches = %+v", mismatches)
	}
	if mismatches[0].Expected != sum {
		t.Fatalf("expected hash %s, got %s", sum, mismatches[0].Expected)
	}
}

func TestLoadMissingManifest(t *testing.T) {
	_, err := Load(filepath.Join(t.TempDir(), "missing.yaml"))
	if err == nil {
		t.Fatal("expected error")
	}
}

func writeFile(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func fileSum(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}
