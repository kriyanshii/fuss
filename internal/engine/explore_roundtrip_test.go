package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestExploreTemplateMarshalReload(t *testing.T) {
	fixture := writeExploreScenario(t, roundTripClusterYAML)
	cases := []struct {
		name        string
		path        string
		corruptGlob string
		want        []string
	}{
		{
			name: "nats-faults",
			path: "examples/nats/scenario_nats_faults.yaml",
			want: []string{"base", "kill_node", "pause_node", "cut_link", "partition_and_kill"},
		},
		{
			name:        "cluster-disk-error",
			path:        fixture,
			corruptGlob: "*.db",
			want: []string{
				"base", "kill_node", "pause_node", "power_cut", "disk_error_enospc", "cut_link",
				"partition_and_kill", "kill_corrupt_bitflip", "kill_corrupt_truncate",
			},
		},
	}
	required := []string{"base", "kill_node", "pause_node", "cut_link", "power_cut", "disk_error_enospc", "kill_corrupt_bitflip", "kill_corrupt_truncate"}
	seen := map[string]bool{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := loadExploreScenario(tc.path)
			if err != nil {
				t.Fatal(err)
			}
			templates, err := BuildExploreTemplates(cfg, nil, tc.corruptGlob)
			if err != nil {
				t.Fatal(err)
			}
			assertTemplateSet(t, templates, tc.want)
			for _, template := range templates {
				cloned, err := cloneExploreConfig(cfg, template, tc.corruptGlob)
				if err != nil {
					t.Fatalf("%s clone: %v", template, err)
				}
				if template == "disk_error_enospc" {
					assertDiskErrorEnospcAction(t, cloned)
				}
				path := filepath.Join(t.TempDir(), "scenario.yaml")
				body, err := yaml.Marshal(cloned)
				if err != nil {
					t.Fatalf("%s marshal: %v", template, err)
				}
				if err := os.WriteFile(path, body, 0o644); err != nil {
					t.Fatal(err)
				}
				if _, err := LoadYAMLTarget(path); err != nil {
					t.Fatalf("%s reload: %v\n%s", template, err, body)
				}
				seen[template] = true
			}
		})
	}
	for _, name := range required {
		if !seen[name] {
			t.Fatalf("round-trip never exercised template %s", name)
		}
	}
}

func assertDiskErrorEnospcAction(t *testing.T, cfg *YAMLScenarioConfig) {
	t.Helper()
	if len(cfg.Nemesis.Actions) != 1 {
		t.Fatalf("disk_error_enospc actions = %+v, want 1", cfg.Nemesis.Actions)
	}
	a := cfg.Nemesis.Actions[0]
	if a.Type != "disk_error" || a.Target != "random" || a.Error != "enospc" || a.Duration != "4s" {
		t.Fatalf("disk_error_enospc action = %+v", a)
	}
	if strings.Join(a.Ops, ",") != "write,fsync" {
		t.Fatalf("disk_error_enospc ops = %v, want [write fsync]", a.Ops)
	}
	if strings.TrimSpace(a.Glob) != "" {
		t.Fatalf("disk_error_enospc glob = %q, want empty", a.Glob)
	}
}

func TestExploreLoadedScenarioMarshalReload(t *testing.T) {
	paths := []string{
		"examples/nats/scenario_nats_faults.yaml",
		"examples/nats/scenario_nats_crashfs.yaml",
		"examples/rqlite/rqlite-membership.yaml",
		writeExploreScenario(t, roundTripClusterYAML),
	}
	err := filepath.Walk("examples", func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || filepath.Ext(path) != ".yaml" {
			return err
		}
		if _, loadErr := LoadYAMLTarget(path); loadErr != nil {
			return nil
		}
		paths = append(paths, path)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, src := range paths {
		if seen[src] {
			continue
		}
		seen[src] = true
		t.Run(src, func(t *testing.T) {
			cfg, err := loadExploreScenario(src)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "scenario.yaml")
			body, err := yaml.Marshal(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, body, 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadYAMLTarget(path); err != nil {
				t.Fatalf("reload: %v\n%s", err, body)
			}
		})
	}
}

func TestYAMLPathResolutionIndependentOfCWD(t *testing.T) {
	root := t.TempDir()
	scenarioDir := filepath.Join(root, "examples", "demo")
	if err := os.MkdirAll(scenarioDir, 0o755); err != nil {
		t.Fatal(err)
	}
	helper := filepath.Join(scenarioDir, "op.sh")
	if err := os.WriteFile(helper, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "examples", "demo", "start.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	scenario := filepath.Join(scenarioDir, "scenario.yaml")
	body := `
name: demo
binary:
  default: /bin/sh
  extra: ["./op.sh"]
topology:
  nodes: 1
  start: ["/bin/sh", "examples/demo/start.sh"]
  ready:
    command: ["/bin/sh", "examples/demo/start.sh"]
    contains: ""
    timeout: 1s
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - type: heal_all
workload:
  driver: exec_op
  exec:
    command: ["./op.sh"]
`
	if err := os.WriteFile(scenario, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	absScenario, err := filepath.Abs(scenario)
	if err != nil {
		t.Fatal(err)
	}

	t.Chdir(t.TempDir())

	adapter, err := LoadYAMLTarget(absScenario)
	if err != nil {
		t.Fatal(err)
	}
	if err := adapter.preflightWorkloadExecs(); err != nil {
		t.Fatalf("preflight: %v", err)
	}
	if _, _, err := adapter.ResolveBinary(""); err != nil {
		t.Fatalf("resolve binary: %v", err)
	}

	cfg, err := loadExploreScenario(absScenario)
	if err != nil {
		t.Fatal(err)
	}
	cloned, err := cloneExploreConfig(cfg, "kill_node", "")
	if err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	canonicalizeExploreConfig(cloned, absScenario)
	rewritten, err := yaml.Marshal(cloned)
	if err != nil {
		t.Fatal(err)
	}
	text := string(rewritten)
	if !strings.Contains(text, helper) {
		t.Fatalf("canonical scenario missing absolute helper %s:\n%s", helper, text)
	}
	if !strings.Contains(text, script) {
		t.Fatalf("canonical scenario missing absolute script %s:\n%s", script, text)
	}
	outScenario := filepath.Join(outDir, "scenario.yaml")
	if err := os.WriteFile(outScenario, rewritten, 0o644); err != nil {
		t.Fatal(err)
	}
	reloaded, err := LoadYAMLTarget(outScenario)
	if err != nil {
		t.Fatalf("reload from --out: %v", err)
	}
	if err := reloaded.preflightWorkloadExecs(); err != nil {
		t.Fatalf("reloaded preflight: %v", err)
	}
}

func TestAnchorYAMLRelativeSearchOrder(t *testing.T) {
	root := t.TempDir()
	scenarioDir := filepath.Join(root, "examples", "demo")
	if err := os.MkdirAll(filepath.Join(root, "examples", "nats"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(scenarioDir, 0o755); err != nil {
		t.Fatal(err)
	}
	repoRel := filepath.Join(root, "examples", "nats", "start.sh")
	if err := os.WriteFile(repoRel, []byte("repo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	scenarioRel := filepath.Join(scenarioDir, "local.sh")
	if err := os.WriteFile(scenarioRel, []byte("local\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	scenario := filepath.Join(scenarioDir, "scenario.yaml")
	if err := os.WriteFile(scenario, []byte("name: demo\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	away := t.TempDir()
	t.Chdir(away)
	if got := anchorYAMLRelative("examples/nats/start.sh", scenario); got != repoRel {
		t.Fatalf("repo-relative from scenario ancestor: got %s want %s", got, repoRel)
	}
	if got := anchorYAMLRelative("./local.sh", scenario); got != scenarioRel {
		t.Fatalf("scenario-relative: got %s want %s", got, scenarioRel)
	}

	cwdFile := filepath.Join(away, "examples", "nats", "start.sh")
	if err := os.MkdirAll(filepath.Dir(cwdFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cwdFile, []byte("cwd\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got := anchorYAMLRelative("examples/nats/start.sh", scenario)
	want, err := filepath.Abs(filepath.Join("examples", "nats", "start.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("cwd should win: got %s want %s", got, want)
	}
}

const roundTripClusterYAML = `
name: roundtrip-cluster
binary:
  default: /bin/true
topology:
  nodes: 3
  crash_fs: true
  data_dir: "${dir}/node${i}"
  start: ["/bin/true"]
  ready:
    command: ["/bin/true"]
    timeout: 1s
nemesis:
  duration: 2s
  interval: 1s
  actions:
    - type: kill_node
      target: "0"
      restart_delay: 1s
      corrupt:
        mode: bitflip
        glob: "*.db"
    - type: disk_error
      target: random
      error: eio
      ops: [write, fsync]
      glob: "*.db"
      duration: 1s
    - type: heal_all
workload:
  driver: http_kv
  targets: loopback
  workers: 1
  rate: 1
  keyspace: 1
  max_in_flight_per_key: 1
  timeout: 200ms
  put:
    url: "http://${target}/k"
  get:
    url: "http://${target}/k"
check:
  verify_acks: true
`
