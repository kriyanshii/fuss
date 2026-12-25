package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestInitFromComposeOneNodeHealthcheck(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "docker-compose.yml", `
services:
  kv:
    image: example/kv:1
    command: "--listen 0.0.0.0:8080 --data-dir /data"
    environment:
      - DATA=/data
      - LISTEN=0.0.0.0:8080
    ports:
      - "8080:8080"
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://localhost:8080/health"]
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if !strings.Contains(stdout, "nodes: 1") || !strings.Contains(stdout, "type: kill_node") {
		t.Fatalf("want single-node kill_node starter:\n%s", stdout)
	}
	if strings.Contains(stdout, "cut_link") || strings.Contains(stdout, "proxy_mode:") {
		t.Fatalf("single-node must not enable peer proxy faults:\n%s", stdout)
	}
	if strings.Contains(stdout, "sh -c") {
		t.Fatalf("healthcheck must not use sh -c:\n%s", stdout)
	}
	for _, needle := range []string{`"curl"`, `"-fsS"`, `"-o"`, `"/dev/null"`, `"http://127.0.0.1:${port}/health"`} {
		if !strings.Contains(stdout, needle) {
			t.Fatalf("healthcheck argv missing %s:\n%s", needle, stdout)
		}
	}
	if !strings.Contains(stdout, "${data_dir}") || strings.Contains(stdout, "/data") {
		t.Fatalf("data path was not rewritten:\n%s", stdout)
	}
	if !strings.Contains(stdout, "# TODO: set local binary path") {
		t.Fatalf("missing binary TODO:\n%s", stdout)
	}
	if !strings.Contains(stdout, "fuss explore scenario.yaml") {
		t.Fatalf("missing explore header:\n%s", stdout)
	}
}

func TestInitFromComposeDisabledHealthAndScale(t *testing.T) {
	dir := t.TempDir()
	nonePath := writeCompose(t, dir, "none.yaml", `
services:
  node:
    image: example/raft:1
    command: ["--listen", "0.0.0.0:7000"]
    scale: 3
    healthcheck:
      test: ["NONE"]
`)
	disablePath := writeCompose(t, dir, "disable.yaml", `
services:
  node:
    image: example/raft:1
    command: ["--listen", "0.0.0.0:7000"]
    deploy:
      replicas: 3
    healthcheck:
      disable: true
      test: ["CMD", "curl", "-f", "http://localhost:7000/health"]
`)
	for _, path := range []string{nonePath, disablePath} {
		code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./raftd"})
		if code != 0 || stderr != "" {
			t.Fatalf("%s exit %d stderr %q", path, code, stderr)
		}
		assertComposeRoundTrip(t, stdout)
		if !strings.Contains(stdout, "nodes: 3") {
			t.Fatalf("%s want nodes: 3 from scale/replicas:\n%s", path, stdout)
		}
		if !strings.Contains(stdout, "proxy_mode: per_node_owned") || !strings.Contains(stdout, "via_proxy: true") {
			t.Fatalf("%s missing v1.5.1 proxy fields:\n%s", path, stdout)
		}
		if !strings.Contains(stdout, `file: "${data_dir}/ready"`) {
			t.Fatalf("%s want commented starter ready block:\n%s", path, stdout)
		}
		if strings.Contains(stdout, "curl -fsS") {
			t.Fatalf("%s disabled healthcheck still emitted curl:\n%s", path, stdout)
		}
	}
}

func TestInitFromComposeThreeNodeRaftDeterministic(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "raft.yaml", `
services:
  node1:
    image: example/raft:1
    entrypoint: ["/usr/local/bin/raftd"]
    command: ["--peer", "0.0.0.0:7000", "--peers", "node1:7000,node2:7000,node3:7000"]
    environment:
      DATA_DIR: /var/lib/raft
      PEERS: node2:7000
    ports:
      - "7000:7000"
      - target: 8000
        published: 8000
    expose:
      - "7001"
  node2:
    image: example/raft:1
    entrypoint: ["/usr/local/bin/raftd"]
    command: ["--peer", "0.0.0.0:7000"]
    ports:
      - "127.0.0.1:7000:7000/tcp"
    expose:
      - 8000
      - 7001
  node3:
    image: example/raft:1
    command: --peer 0.0.0.0:7000
    ports:
      - "7000"
    expose:
      - "8000/tcp"
`)
	args := []string{"--from-compose", path, "--binary", "./raftd"}
	code, first, stderr := runInitCapture(t, args)
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	_, second, _ := runInitCapture(t, args)
	if first != second {
		t.Fatalf("compose render is not deterministic\nfirst:\n%s\nsecond:\n%s", first, second)
	}
	assertComposeRoundTrip(t, first)
	for _, needle := range []string{
		"nodes: 3",
		"proxy_mode: per_node_owned",
		"via_proxy: true",
		"client_base: 0",
		"names: [p7001]",
		`"--peer"`,
		"127.0.0.1:${port}",
		"type: cut_link",
		"type: kill_node",
		"type: pause_node",
		"${peer_addr_",
		"# TODO: verify rewritten peer addr",
		"./raftd",
	} {
		if !strings.Contains(first, needle) {
			t.Fatalf("missing %q:\n%s", needle, first)
		}
	}
	if strings.Contains(first, "node1:7000") || strings.Contains(first, "/usr/local/bin/raftd") {
		t.Fatalf("peer DNS or container entrypoint survived:\n%s", first)
	}
	if strings.Contains(first, "/var/lib/raft") {
		t.Fatalf("container data path survived:\n%s", first)
	}
}

func TestInitFromComposeServiceAndBinary(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "mixed.yaml", `
services:
  loadgen:
    image: example/loadgen:1
    command: ["--target", "node1:8000"]
  node1:
    image: example/raft:1
    command: ["--listen", "0.0.0.0:8000"]
    ports:
      - "8000:8000"
  node2:
    image: example/raft:1
    command: ["--listen", "0.0.0.0:8000"]
  node3:
    image: example/raft:1
    command: ["--listen", "0.0.0.0:8000"]
  redis:
    image: redis:7
    ports:
      - "6379:6379"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--service", "node", "--binary", "/opt/raftd"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if !strings.Contains(stdout, "nodes: 3") || !strings.Contains(stdout, `"/opt/raftd"`) {
		t.Fatalf("want filtered 3-node raft with binary override:\n%s", stdout)
	}
	if strings.Contains(stdout, "loadgen") || strings.Contains(stdout, "redis") {
		t.Fatalf("unrelated services leaked into scenario:\n%s", stdout)
	}
	if strings.Contains(stdout, "# TODO: set local binary path") {
		t.Fatalf("explicit --binary should not emit binary TODO:\n%s", stdout)
	}
}

func TestInitFromComposeErrors(t *testing.T) {
	dir := t.TempDir()
	good := writeCompose(t, dir, "ok.yaml", "services:\n  kv:\n    image: kv\n")
	bad := writeCompose(t, dir, "bad.yaml", "services: [\n")
	empty := writeCompose(t, dir, "empty.yaml", "services: {}\n")

	cases := [][]string{
		{"--from-compose", filepath.Join(dir, "missing.yaml")},
		{"--from-compose", bad},
		{"--from-compose", empty},
		{"--from-compose", good, "--service", "nope"},
		{"--from-compose", good, "--template", "kv"},
		{"--from-compose", good, "--template", "raft"},
		{"--service", "kv"},
	}
	for _, args := range cases {
		code, stdout, stderr := runInitCapture(t, args)
		if code != 2 || stdout != "" || stderr == "" {
			t.Fatalf("%v exit %d stdout %q stderr %q", args, code, stdout, stderr)
		}
	}
}

func TestInitFromComposePathBoundaries(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "paths.yaml", `
services:
  kv:
    image: example/kv:1
    command: ["--data", "/data", "--db", "/database", "--dir", "/data-dir", "--sub", "/data/sub", "--eq=/data", "--lib", "/var/lib/app"]
    environment:
      DATA: /data
      DATABASE: /database
      DATA_DIR: /data-dir
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./kv"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	for _, needle := range []string{`"/database"`, `"/data-dir"`, `"${data_dir}"`, `"${data_dir}/sub"`, `"--eq=${data_dir}"`} {
		if !strings.Contains(stdout, needle) {
			t.Fatalf("missing %s:\n%s", needle, stdout)
		}
	}
	if strings.Contains(stdout, "${data_dir}base") || strings.Contains(stdout, "${data_dir}-dir") {
		t.Fatalf("path rewrite crossed a boundary:\n%s", stdout)
	}
	if strings.Contains(stdout, "/var/lib/app") {
		t.Fatalf("/var/lib/app was not rewritten:\n%s", stdout)
	}
}

func TestInitFromComposeServicePrefixIgnoresExporter(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "prefix.yaml", `
services:
  node1:
    image: example/raft:1
    command: ["--listen", "0.0.0.0:7000"]
    ports:
      - "7000:7000"
  node2:
    image: example/raft:1
    command: ["--listen", "0.0.0.0:7000"]
  node_exporter:
    image: prom/node-exporter:1
    command: ["--web.listen-address", "0.0.0.0:9100"]
    ports:
      - "9100:9100"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--service", "node", "--binary", "./raftd"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if !strings.Contains(stdout, "nodes: 2") {
		t.Fatalf("want 2 raft nodes, not node_exporter:\n%s", stdout)
	}
	if strings.Contains(stdout, "node_exporter") || strings.Contains(stdout, "9100") {
		t.Fatalf("node_exporter leaked into the raft group:\n%s", stdout)
	}
}

func TestInitFromComposeHealthcheckRejectsShellMeta(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "inject.yaml", `
services:
  kv:
    image: example/kv:1
    command: ["--listen", "0.0.0.0:8080"]
    ports:
      - "8080:8080"
    healthcheck:
      test: ["CMD-SHELL", "curl -fsS http://localhost:8080/health;id"]
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./kv"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if strings.Contains(stdout, "sh -c") || strings.Contains(stdout, ";id") {
		t.Fatalf("injected healthcheck survived:\n%s", stdout)
	}
	if !strings.Contains(stdout, `file: "${data_dir}/ready"`) || !strings.Contains(stdout, "# TODO: healthcheck URL was rejected") {
		t.Fatalf("want commented starter ready after rejecting the URL:\n%s", stdout)
	}
}

func TestInitFromComposeUnwrapsShellEntrypoint(t *testing.T) {
	dir := t.TempDir()
	simple := writeCompose(t, dir, "unwrap.yaml", `
services:
  raft:
    image: example/raft:1
    entrypoint: ["/bin/sh", "-c"]
    command: ["raftd --listen 0.0.0.0:7000 --data-dir /data"]
    ports:
      - "7000:7000"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", simple, "--binary", "./raftd"})
	if code != 0 || stderr != "" {
		t.Fatalf("unwrap exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if strings.Contains(stdout, "/bin/sh") || strings.Contains(stdout, `"-c"`) {
		t.Fatalf("shell wrapper survived unwrap:\n%s", stdout)
	}
	if !strings.Contains(stdout, `"./raftd"`) || !strings.Contains(stdout, `"--listen"`) || !strings.Contains(stdout, `"${data_dir}"`) {
		t.Fatalf("unwrapped argv missing real binary flags:\n%s", stdout)
	}

	compound := writeCompose(t, dir, "compound.yaml", `
services:
  raft:
    image: example/raft:1
    entrypoint: ["/bin/sh", "-c"]
    command: ["raftd --listen 0.0.0.0:7000 && echo ready"]
    ports:
      - "7000:7000"
    scale: 3
`)
	code, stdout, stderr = runInitCapture(t, []string{"--from-compose", compound, "--binary", "./raftd"})
	if code != 0 || stderr != "" {
		t.Fatalf("compound exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if !strings.Contains(stdout, "# TODO: unwrap the shell entrypoint") {
		t.Fatalf("compound sh -c missing TODO:\n%s", stdout)
	}
	if !strings.Contains(stdout, `"/bin/sh"`) {
		t.Fatalf("compound wrapper should stay visible with TODO:\n%s", stdout)
	}
}

func TestInitFromComposeSkipsPortRange(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "range.yaml", `
services:
  kv:
    image: example/kv:1
    command: ["--listen", "0.0.0.0:8080"]
    ports:
      - "8080:8080"
      - "8080-8082:8080-8082"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./kv"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if !strings.Contains(stdout, "# TODO: skipped port range 8080-8082:8080-8082") {
		t.Fatalf("missing skipped port range TODO:\n%s", stdout)
	}
}

func TestInitFromComposeOmitsHostPassthroughEnv(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "env.yaml", `
services:
  kv:
    image: example/kv:1
    command: ["--listen", "0.0.0.0:8080"]
    environment:
      - HOST_ONLY
      - KEEP=1
    ports:
      - "8080:8080"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./kv"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if strings.Contains(stdout, `HOST_ONLY: ""`) || strings.Contains(stdout, `"HOST_ONLY": ""`) {
		t.Fatalf("host-passthrough env was emitted as empty:\n%s", stdout)
	}
	if !strings.Contains(stdout, "# TODO: host-passthrough env HOST_ONLY omitted") {
		t.Fatalf("missing passthrough TODO:\n%s", stdout)
	}
	if !strings.Contains(stdout, `"KEEP": "1"`) {
		t.Fatalf("kept env missing:\n%s", stdout)
	}
}

func TestInitFromComposePreservesEmptyQuotedArg(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "empty.yaml", `
services:
  kv:
    image: example/kv:1
    command: kv --empty "" --listen 0.0.0.0:8080
    ports:
      - "8080:8080"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./kv"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if !strings.Contains(stdout, `"--empty"`) || !strings.Contains(stdout, `    - ""`) {
		t.Fatalf("empty quoted arg was dropped:\n%s", stdout)
	}
}

func TestInitFromComposeRewritesIPv6Bind(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "ipv6.yaml", `
services:
  kv:
    image: example/kv:1
    command: ["--listen", "[::]:8080", "--admin", "[::1]:8081"]
    ports:
      - "8080:8080"
      - "8081:8081"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./kv"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if strings.Contains(stdout, "[::]") || strings.Contains(stdout, "[::1]") {
		t.Fatalf("IPv6 bind survived:\n%s", stdout)
	}
	if !strings.Contains(stdout, "127.0.0.1:${port}") && !strings.Contains(stdout, "127.0.0.1:${client_port}") {
		t.Fatalf("IPv6 bind was not rewritten to localhost placeholders:\n%s", stdout)
	}
}

func TestInitFromComposeQuotesNameAndEnvKey(t *testing.T) {
	dir := t.TempDir()
	path := writeCompose(t, dir, "quote.yaml", `
services:
  "true":
    image: example/kv:1
    command: ["--listen", "0.0.0.0:8080"]
    environment:
      "FOO:BAR": baz
    ports:
      - "8080:8080"
`)
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", path, "--binary", "./kv"})
	if code != 0 || stderr != "" {
		t.Fatalf("exit %d stderr %q", code, stderr)
	}
	assertComposeRoundTrip(t, stdout)
	if !strings.Contains(stdout, `name: "true"`) {
		t.Fatalf("scenario name was not quoted:\n%s", stdout)
	}
	if !strings.Contains(stdout, `"FOO:BAR": "baz"`) {
		t.Fatalf("env key was not quoted:\n%s", stdout)
	}
}

func TestInitFromComposeOutRefusesExistingAndMissingDir(t *testing.T) {
	dir := t.TempDir()
	compose := writeCompose(t, dir, "ok.yaml", `
services:
  kv:
    image: example/kv:1
    command: ["--listen", "0.0.0.0:8080"]
`)
	existing := filepath.Join(dir, "scenario.yaml")
	if err := os.WriteFile(existing, []byte("keep-me\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runInitCapture(t, []string{"--from-compose", compose, "-o", existing})
	if code != 2 || stdout != "" || !strings.Contains(stderr, "already exists") {
		t.Fatalf("overwrite exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	got, err := os.ReadFile(existing)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "keep-me\n" {
		t.Fatalf("refused overwrite changed the file: %q", got)
	}

	missing := filepath.Join(dir, "no-such-dir", "out.yaml")
	code, stdout, stderr = runInitCapture(t, []string{"--from-compose", compose, "-o", missing})
	if code != 2 || stdout != "" || stderr == "" {
		t.Fatalf("missing dir exit %d stdout %q stderr %q", code, stdout, stderr)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("missing output dir left a partial file: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(missing)); !os.IsNotExist(err) {
		t.Fatalf("missing output dir was created: %v", err)
	}
}

func writeCompose(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(strings.TrimSpace(body)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func assertComposeRoundTrip(t *testing.T, body string) {
	t.Helper()
	loadInitYAML(t, body)
	path := filepath.Join(t.TempDir(), "scenario.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := engine.CheckExploreTemplates(path, nil, ""); err != nil {
		t.Fatalf("CheckExploreTemplates: %v\n%s", err, body)
	}
	if strings.Contains(body, "${peer_port}") || strings.Contains(body, "topology.env") || strings.Contains(body, "ready:\n    http:") {
		t.Fatalf("generated YAML used a non-v1.5.1 field:\n%s", body)
	}
}
