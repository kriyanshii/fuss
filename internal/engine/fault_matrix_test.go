package engine

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEvaluateFaultsSingleNodeVsCluster(t *testing.T) {
	one := loadFaultFixture(t, `
name: one-node
topology:
  nodes: 1
`)
	if one.Nodes != 1 || one.ProxyEnabled {
		t.Fatalf("one-node report nodes=%d proxy=%t", one.Nodes, one.ProxyEnabled)
	}
	assertFault(t, one, "kill_node", "", FaultReady, false)
	assertFault(t, one, "graceful_stop", "", FaultReady, false)
	assertFault(t, one, "pause_node", "", FaultReady, false)
	assertFault(t, one, "power_cut", "", FaultGuarded, false)
	assertFault(t, one, "disk_error", diskErrorModeWrite, FaultGuarded, false)
	assertFault(t, one, "disk_error", diskErrorModeRead, FaultGuarded, false)
	assertFault(t, one, "isolate_node", "", FaultNA, false)
	assertFault(t, one, "cut_link", "", FaultNA, false)
	assertFault(t, one, "partition_halves", "", FaultNA, false)
	assertFault(t, one, "isolate_client", "", FaultGuarded, false)
	assertFault(t, one, "isolate_object_store", "", FaultNA, false)

	noProxy := loadFaultFixture(t, `
name: three-no-proxy
topology:
  nodes: 3
`)
	if noProxy.Nodes != 3 || noProxy.ProxyEnabled {
		t.Fatalf("3-node no-proxy nodes=%d proxy=%t", noProxy.Nodes, noProxy.ProxyEnabled)
	}
	assertFault(t, noProxy, "isolate_node", "", FaultGuarded, false)
	assertFault(t, noProxy, "cut_link", "", FaultGuarded, false)
	assertFault(t, noProxy, "partition_halves", "", FaultGuarded, false)

	proxy := loadFaultFixture(t, `
name: three-proxy
topology:
  nodes: 3
  peers:
    via_proxy: true
`)
	if !proxy.ProxyEnabled {
		t.Fatal("3-node with via_proxy should enable peer proxies")
	}
	assertFault(t, proxy, "isolate_node", "", FaultReady, false)
	assertFault(t, proxy, "cut_link", "", FaultReady, false)
	assertFault(t, proxy, "partition_halves", "", FaultReady, false)

	writeThrough := loadFaultFixture(t, `
name: crashfs-write-through
topology:
  nodes: 1
  crash_fs: true
  crash_fs_io_mode: write_through
`)
	assertFault(t, writeThrough, "power_cut", "", FaultReady, false)
	assertFault(t, writeThrough, "disk_error", diskErrorModeWrite, FaultReady, false)
	assertFault(t, writeThrough, "slow_disk", "", FaultReady, false)
	assertFault(t, writeThrough, "disk_error", diskErrorModeRead, FaultGuarded, false)
	assertFault(t, writeThrough, "corrupt_read", "", FaultGuarded, false)

	direct := loadFaultFixture(t, `
name: crashfs-direct
topology:
  nodes: 1
  crash_fs: true
  crash_fs_io_mode: direct
`)
	assertFault(t, direct, "disk_error", diskErrorModeRead, FaultReady, false)
	assertFault(t, direct, "corrupt_read", "", FaultReady, false)

	covered := loadFaultFixture(t, `
name: covered-kill
topology:
  nodes: 3
  peers:
    via_proxy: true
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: kill_node
      target: random
    - type: isolate_node
      target: random
      mode: reset
`)
	assertFault(t, covered, "kill_node", "", FaultReady, true)
	assertFault(t, covered, "isolate_node", "", FaultReady, true)
	assertFault(t, covered, "pause_node", "", FaultReady, false)
}

func TestBuildFaultMatrixAggregation(t *testing.T) {
	root := t.TempDir()
	examples := filepath.Join(root, "examples")
	writeRepoScenario(t, examples, "beta", "scenario_beta.yaml", `
name: beta
topology:
  nodes: 3
  peers:
    via_proxy: true
`)
	writeRepoScenario(t, examples, "alpha", "scenario_alpha_ready.yaml", `
name: alpha-ready
topology:
  nodes: 3
  peers:
    via_proxy: true
`)
	writeRepoScenario(t, examples, "alpha", "scenario_alpha_kill.yaml", `
name: alpha-kill
topology:
  nodes: 3
  peers:
    via_proxy: true
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: kill_node
      target: random
`)
	if err := os.WriteFile(filepath.Join(examples, "alpha", "notes.yaml"), []byte("name: ignore\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(examples, "empty-repo"), 0o755); err != nil {
		t.Fatal(err)
	}

	matrix, err := BuildFaultMatrix(examples)
	if err != nil {
		t.Fatal(err)
	}
	if len(matrix.Repos) != 2 || matrix.Repos[0].Name != "alpha" || matrix.Repos[1].Name != "beta" {
		t.Fatalf("repos = %+v, want alpha then beta", matrix.Repos)
	}
	if matrix.Repos[0].Cells["kill_node"] != matrixCellCovered {
		t.Fatalf("alpha kill_node = %q, want covered", matrix.Repos[0].Cells["kill_node"])
	}
	if matrix.Repos[0].Cells["isolate_node"] != string(FaultReady) {
		t.Fatalf("alpha isolate_node = %q, want ready", matrix.Repos[0].Cells["isolate_node"])
	}
	if matrix.Repos[1].Cells["kill_node"] != string(FaultReady) {
		t.Fatalf("beta kill_node = %q, want ready", matrix.Repos[1].Cells["kill_node"])
	}
	if matrix.Repos[0].Cells["disk_error"] != string(FaultGuarded) {
		t.Fatalf("alpha disk_error = %q, want guarded", matrix.Repos[0].Cells["disk_error"])
	}

	filtered, err := FilterFaultMatrix(matrix, "beta", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(filtered.Repos) != 1 || filtered.Repos[0].Name != "beta" {
		t.Fatalf("--repo beta = %+v", filtered.Repos)
	}

	missing, err := FilterFaultMatrix(matrix, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(missing.Repos) != 2 {
		t.Fatalf("--missing-only kept %d repos, want 2 (both have ready uncovered faults)", len(missing.Repos))
	}

	coveredOnly := t.TempDir()
	writeRepoScenario(t, coveredOnly, "gamma", "scenario_gamma.yaml", `
name: gamma
topology:
  nodes: 1
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: kill_node
      target: random
    - type: graceful_stop
      target: random
    - type: pause_node
      target: random
`)
	gamma, err := BuildFaultMatrix(coveredOnly)
	if err != nil {
		t.Fatal(err)
	}
	if gamma.Repos[0].Cells["kill_node"] != matrixCellCovered || gamma.Repos[0].Cells["graceful_stop"] != matrixCellCovered || gamma.Repos[0].Cells["pause_node"] != matrixCellCovered {
		t.Fatalf("gamma process cells = %+v", gamma.Repos[0].Cells)
	}
	none, err := FilterFaultMatrix(gamma, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(none.Repos) != 0 {
		t.Fatalf("--missing-only should drop gamma, got %+v", none.Repos)
	}

	if _, err := BuildFaultMatrix(filepath.Join(root, "missing")); err == nil {
		t.Fatal("missing dir should fail")
	}
}

func TestBuildFaultMatrixDiscoversArbitraryNames(t *testing.T) {
	root := t.TempDir()
	writeRepoScenario(t, root, "rqlite", "rqlite-snapshot-kill.yaml", `
name: rqlite-snapshot-kill
topology:
  nodes: 3
  peers:
    via_proxy: true
`)
	writeRepoScenario(t, root, "etcd", "etcd-partition.yml", `
name: etcd-partition
topology:
  nodes: 3
  peers:
    via_proxy: true
`)
	writeRepoScenario(t, root, "repkv", "scenario_foo.yaml", `
name: scenario-foo
topology:
  nodes: 1
`)
	nested := filepath.Join(root, "rqlite", "bundles", "pass")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nested, "scenario.yaml"), []byte("name: nested\ntopology:\n  nodes: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	matrix, err := BuildFaultMatrix(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(matrix.Repos) != 3 || matrix.Repos[0].Name != "etcd" || matrix.Repos[1].Name != "repkv" || matrix.Repos[2].Name != "rqlite" {
		t.Fatalf("repos = %+v, want etcd, repkv, rqlite", matrix.Repos)
	}
}

func TestBuildFaultMatrixSkipsNonScenarioYAML(t *testing.T) {
	root := t.TempDir()
	writeRepoScenario(t, root, "alpha", "alpha.yaml", `
name: alpha
topology:
  nodes: 1
`)
	dir := filepath.Join(root, "alpha")
	if err := os.WriteFile(filepath.Join(dir, "docker-compose.yml"), []byte("services:\n  db:\n    image: postgres\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "target-config.yaml"), []byte("upstream: 127.0.0.1:2379\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	matrix, err := BuildFaultMatrix(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(matrix.Repos) != 1 || matrix.Repos[0].Name != "alpha" {
		t.Fatalf("repos = %+v, want alpha only", matrix.Repos)
	}
}

func TestBuildFaultMatrixExamplesRepoCount(t *testing.T) {
	examples := "examples"
	entries, err := os.ReadDir(examples)
	if err != nil {
		t.Fatal(err)
	}
	want := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			want = append(want, entry.Name())
		}
	}
	matrix, err := BuildFaultMatrix(examples)
	if err != nil {
		t.Fatal(err)
	}
	if len(want) != 36 {
		t.Fatalf("examples/ has %d folders, want 36", len(want))
	}
	if len(matrix.Repos) != len(want) {
		got := make([]string, 0, len(matrix.Repos))
		for _, row := range matrix.Repos {
			got = append(got, row.Name)
		}
		t.Fatalf("matrix repos %d %v, example folders %d %v", len(matrix.Repos), got, len(want), want)
	}
	for i, name := range want {
		if matrix.Repos[i].Name != name {
			t.Fatalf("repo[%d] = %q, want %q", i, matrix.Repos[i].Name, name)
		}
	}
}

func TestFaultMatrixFormatters(t *testing.T) {
	report := loadFaultFixture(t, `
name: format-fixture
topology:
  nodes: 1
`)
	jsonText, err := FormatFaultReport(report, "json")
	if err != nil {
		t.Fatal(err)
	}
	var decoded FaultReport
	if err := json.Unmarshal([]byte(jsonText), &decoded); err != nil {
		t.Fatalf("json round-trip: %v\n%s", err, jsonText)
	}
	if decoded.Config != report.Config || decoded.Nodes != 1 || len(decoded.Faults) != len(report.Faults) {
		t.Fatalf("decoded report = %+v", decoded)
	}

	md, err := FormatFaultReport(report, "md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(md, "| Action | Category | Status | Covered | Reason |") {
		t.Fatalf("markdown header missing:\n%s", md)
	}
	if !strings.Contains(md, "| disk_error (write/fsync) | storage | guarded | false | requires crash_fs: true |") {
		t.Fatalf("markdown disk_error row missing:\n%s", md)
	}
	if !strings.Contains(md, "| --- | --- | --- | --- | --- |") {
		t.Fatalf("markdown separator missing:\n%s", md)
	}

	root := t.TempDir()
	writeRepoScenario(t, root, "alpha", "scenario_alpha.yaml", `
name: alpha
topology:
  nodes: 1
`)
	matrix, err := BuildFaultMatrix(root)
	if err != nil {
		t.Fatal(err)
	}
	matrixJSON, err := FormatFaultMatrix(matrix, "json")
	if err != nil {
		t.Fatal(err)
	}
	var decodedMatrix FaultMatrix
	if err := json.Unmarshal([]byte(matrixJSON), &decodedMatrix); err != nil {
		t.Fatalf("matrix json round-trip: %v\n%s", err, matrixJSON)
	}
	if decodedMatrix.Dir != matrix.Dir || len(decodedMatrix.Repos) != 1 || decodedMatrix.Repos[0].Name != "alpha" {
		t.Fatalf("decoded matrix = %+v", decodedMatrix)
	}
	matrixMD, err := FormatFaultMatrix(matrix, "md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(matrixMD, "| Repo | power_cut | disk_error |") {
		t.Fatalf("matrix markdown header:\n%s", matrixMD)
	}
	if !strings.Contains(matrixMD, "| alpha |") {
		t.Fatalf("matrix markdown row:\n%s", matrixMD)
	}

	if _, err := faultOutputFormat(true, true); err == nil || !strings.Contains(err.Error(), "--json and --md cannot be used together") {
		t.Fatalf("mutual exclusion error = %v", err)
	}
	code, _, stderr := captureFaultCLI(t, FaultsCLI, "--json", "--md", "--config", "unused.yaml")
	if code != exitSetup || !strings.Contains(stderr, "--json and --md cannot be used together") {
		t.Fatalf("faults --json --md exit %d stderr %q", code, stderr)
	}
	code, _, stderr = captureFaultCLI(t, MatrixCLI, "--json", "--md")
	if code != exitSetup || !strings.Contains(stderr, "--json and --md cannot be used together") {
		t.Fatalf("matrix --json --md exit %d stderr %q", code, stderr)
	}
}

func loadFaultFixture(t *testing.T, body string) FaultReport {
	t.Helper()
	path := writeYAML(t, body)
	report, err := EvaluateFaultsFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func assertFault(t *testing.T, report FaultReport, action, mode string, status FaultStatus, covered bool) {
	t.Helper()
	for _, fault := range report.Faults {
		if fault.Action == action && fault.Mode == mode {
			if fault.Status != status || fault.Covered != covered {
				t.Fatalf("%s mode %q: status=%s covered=%t, want %s covered=%t (reason %q)",
					action, mode, fault.Status, fault.Covered, status, covered, fault.Reason)
			}
			return
		}
	}
	t.Fatalf("missing fault %s mode %q in %+v", action, mode, report.Faults)
}

func writeRepoScenario(t *testing.T, root, repo, name, body string) {
	t.Helper()
	dir := filepath.Join(root, repo)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(strings.TrimSpace(body)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func captureFaultCLI(t *testing.T, fn func([]string) int, args ...string) (int, string, string) {
	t.Helper()
	return captureOutput(t, func() int { return fn(args) })
}
