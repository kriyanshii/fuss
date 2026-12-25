package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
)

// runInit writes a starter scenario. args are the arguments after "init".
// Invalid flags and arguments exit 2. Help exits 0.
func runInit(args []string) int {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	template := fs.String("template", "kv", "starter template: kv (single node) or raft (3 nodes)")
	binary := fs.String("binary", "./my-server", "server binary path written into topology.start")
	fromCompose := fs.String("from-compose", "", "path to docker-compose.yml or compose.yaml")
	service := fs.String("service", "", "compose service or replica prefix to scaffold")
	outShort := fs.String("o", "", "write the scenario to this path instead of stdout")
	outLong := fs.String("out", "", "write the scenario to this path instead of stdout")
	force := fs.Bool("force", false, "overwrite an existing -o/--out file")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: fuss init [--template kv|raft] [--from-compose path] [--service name] [--binary path] [-o path|--out path] [--force]\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "fuss init: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	visited := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { visited[f.Name] = true })
	dest := ""
	switch {
	case *outShort != "" && *outLong != "" && *outShort != *outLong:
		fmt.Fprintf(os.Stderr, "fuss init: -o and --out disagree (%q vs %q)\n", *outShort, *outLong)
		return 2
	case *outLong != "":
		dest = *outLong
	case *outShort != "":
		dest = *outShort
	}
	composePath := strings.TrimSpace(*fromCompose)
	if visited["service"] && composePath == "" {
		fmt.Fprintln(os.Stderr, "fuss init: --service requires --from-compose")
		return 2
	}
	var body []byte
	if composePath != "" {
		if visited["template"] {
			fmt.Fprintln(os.Stderr, "fuss init: --template and --from-compose cannot be combined")
			return 2
		}
		bin := ""
		if visited["binary"] {
			bin = strings.TrimSpace(*binary)
			if bin == "" {
				fmt.Fprintln(os.Stderr, "fuss init: --binary must not be empty")
				return 2
			}
		}
		outName := dest
		if outName == "" {
			outName = "scenario.yaml"
		}
		rendered, err := renderFromCompose(composePath, strings.TrimSpace(*service), bin, outName)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fuss init: %v\n", err)
			return 2
		}
		body = []byte(rendered)
	} else {
		name := strings.TrimSpace(*template)
		if name != "kv" && name != "raft" {
			fmt.Fprintf(os.Stderr, "fuss init: unknown template %q (kv or raft)\n", *template)
			return 2
		}
		bin := *binary
		if strings.TrimSpace(bin) == "" {
			fmt.Fprintln(os.Stderr, "fuss init: --binary must not be empty")
			return 2
		}
		body = []byte(renderInit(name, bin))
	}
	if dest == "" {
		if _, err := os.Stdout.Write(body); err != nil {
			fmt.Fprintf(os.Stderr, "fuss init: %v\n", err)
			return 2
		}
		return 0
	}
	if !*force {
		if _, err := os.Stat(dest); err == nil {
			fmt.Fprintf(os.Stderr, "fuss init: %s already exists (pass --force to overwrite)\n", dest)
			return 2
		} else if !os.IsNotExist(err) {
			fmt.Fprintf(os.Stderr, "fuss init: %s: %v\n", dest, err)
			return 2
		}
	}
	if err := os.WriteFile(dest, body, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "fuss init: %s: %v\n", dest, err)
		return 2
	}
	return 0
}

// renderInit returns commented multi-line YAML. The binary path is a single
// quoted YAML scalar so spaces stay one argv element.
func renderInit(template, binary string) string {
	quoted := yamlQuote(binary)
	switch template {
	case "raft":
		return raftStarter(quoted)
	default:
		return kvStarter(quoted)
	}
}

func kvStarter(binary string) string {
	return `# Single-node key-value starter.
# Edit the listen flag and the put/get URLs to match your server.
# Run: fuss -target-config my.yaml -seed 1 -n 1 -json
name: mykv
binary:
  default: ` + binary + `
topology:
  nodes: 1
  client_via_proxy: true
  data_dir: "${dir}/node${i}"
  ports:
    base: 0
  start:
    - ` + binary + `
    - "--data-dir=${data_dir}"
    - "--listen=127.0.0.1:${client_port}"
  ready:
    # Replace this with your server's readiness file or command.
    file: "${data_dir}/ready"
    timeout: 10s
nemesis:
  duration: 8s
  interval: 2s
  quiet_period: 2s
  actions:
    - type: kill_node
      target: "0"
      restart_delay: 1s
workload:
  driver: http_kv
  timeout: 500ms
  targets: "${client_addrs}"
  put:
    method: PUT
    url: "http://${target}/kv/${key}"
    body: "${value}"
  get:
    method: GET
    url: "http://${target}/kv/${key}"
check:
  porcupine: true
properties:
  eventually:
    - eventually_available:
        n: 1
  sometimes:
    # sometimes checks exit 1 when workload concurrency is too low to overlap a fault; uncomment after basic runs pass
    # - fault_during_inflight: {}
`
}

func raftStarter(binary string) string {
	return `# Three-node Raft starter.
# Edit peer flags so each node advertises the proxy address, then run:
# fuss -target-config my.yaml -seed 1 -n 1 -json
name: myraft
binary:
  default: ` + binary + `
topology:
  nodes: 3
  client_via_proxy: true
  data_dir: "${dir}/node${i}"
  ports:
    base: 0
  proxy_mode: per_node_owned
  peers:
    via_proxy: true
  start:
    - ` + binary + `
    - "--data-dir=${data_dir}"
    - "--listen-client=127.0.0.1:${client_port}"
    - "--listen-peer=127.0.0.1:${port}"
    - "--advertise-peer=${node_proxy_addr_${i}}"
    - "--peers=${node_proxy_addr_0},${node_proxy_addr_1},${node_proxy_addr_2}"
  ready:
    file: "${data_dir}/ready"
    timeout: 20s
nemesis:
  duration: 8s
  interval: 2s
  quiet_period: 2s
  actions:
    - type: isolate_node
      target: random
      mode: blackhole
    - type: partition_halves
      mode: reset
    - type: kill_node
      target: random
      restart_delay: 1s
workload:
  driver: http_kv
  timeout: 500ms
  targets: "${client_addrs}"
  put:
    method: PUT
    url: "http://${target}/kv/${key}"
    body: "${value}"
  get:
    method: GET
    url: "http://${target}/kv/${key}"
check:
  porcupine: true
properties:
  eventually:
    - eventually_available:
        n: 1
    - all_nodes_ready: true
  sometimes:
    # sometimes checks exit 1 when workload concurrency is too low to overlap a fault; uncomment after basic runs pass
    # - fault_during_inflight: {}
`
}

// yamlQuote returns a double-quoted YAML scalar.
func yamlQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\', '"':
			b.WriteByte('\\')
			b.WriteRune(r)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}
