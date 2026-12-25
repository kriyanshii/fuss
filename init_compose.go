package main

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"gopkg.in/yaml.v3"
)

type composeFile struct {
	Services map[string]composeService `yaml:"services"`
}

type composeService struct {
	Image       string         `yaml:"image"`
	Command     composeArgv    `yaml:"command"`
	Entrypoint  composeArgv    `yaml:"entrypoint"`
	Environment composeEnv     `yaml:"environment"`
	Ports       composePorts   `yaml:"ports"`
	Expose      composeExpose  `yaml:"expose"`
	Healthcheck *composeHealth `yaml:"healthcheck"`
	Deploy      *composeDeploy `yaml:"deploy"`
	Scale       *int           `yaml:"scale"`
}

type composeDeploy struct {
	Replicas *int `yaml:"replicas"`
}

type composeHealth struct {
	Test    composeHealthTest `yaml:"test"`
	Disable bool              `yaml:"disable"`
}

type composeArgv []string
type composeEnv map[string]string
type composePorts []int
type composeExpose []int
type composeHealthTest []string

func renderFromCompose(path, service, binary, outName string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var file composeFile
	if err := yaml.Unmarshal(raw, &file); err != nil {
		return "", fmt.Errorf("compose %s: %w", path, err)
	}
	if len(file.Services) == 0 {
		return "", fmt.Errorf("compose %s: empty services", path)
	}
	names, err := selectComposeServices(file.Services, service)
	if err != nil {
		return "", err
	}
	plan := buildComposePlan(file.Services, names, binary)
	return renderComposeYAML(plan, outName), nil
}

func selectComposeServices(services map[string]composeService, want string) ([]string, error) {
	if want != "" {
		if _, ok := services[want]; ok {
			return imageGroup(services, want), nil
		}
		var matched []string
		for name := range services {
			if name == want || strings.HasPrefix(name, want) && prefixBoundary(name[len(want):]) {
				matched = append(matched, name)
			}
		}
		if len(matched) == 0 {
			return nil, fmt.Errorf("compose service %q not found", want)
		}
		sort.Strings(matched)
		return matched, nil
	}
	groups := map[string][]string{}
	for name, svc := range services {
		key := normalizeImage(svc.Image)
		if key == "" {
			key = "service:" + name
		}
		groups[key] = append(groups[key], name)
	}
	var best []string
	var bestKey string
	for key, names := range groups {
		sort.Strings(names)
		switch {
		case len(names) > len(best):
			best, bestKey = names, key
		case len(names) == len(best) && (bestKey == "" || names[0] < best[0] || (names[0] == best[0] && key < bestKey)):
			best, bestKey = names, key
		}
	}
	return best, nil
}

func imageGroup(services map[string]composeService, name string) []string {
	key := normalizeImage(services[name].Image)
	if key == "" {
		return []string{name}
	}
	var names []string
	for other, svc := range services {
		if normalizeImage(svc.Image) == key {
			names = append(names, other)
		}
	}
	sort.Strings(names)
	return names
}

func prefixBoundary(rest string) bool {
	if rest == "" {
		return true
	}
	r := rune(rest[0])
	return r == '-' || r == '_' || unicode.IsDigit(r)
}

func normalizeImage(image string) string {
	return strings.Join(strings.Fields(image), "")
}

type composePlan struct {
	name, binary, todoBinary string
	nodes                    int
	services                 []string
	start                    []string
	env                      [][2]string
	ports                    composePortPlan
	readyCmd                 []string
	readyTODO                bool
	peerTODO                 bool
	multi                    bool
}

type composePortPlan struct {
	client     bool
	names      []string
	peerName   string
	byPort     map[int]string
	clientPort int
	peerPort   int
}

func buildComposePlan(services map[string]composeService, names []string, binary string) composePlan {
	primary := services[names[0]]
	nodes := len(names)
	for _, name := range names {
		svc := services[name]
		if svc.Deploy != nil && svc.Deploy.Replicas != nil && *svc.Deploy.Replicas > nodes {
			nodes = *svc.Deploy.Replicas
		}
		if svc.Scale != nil && *svc.Scale > nodes {
			nodes = *svc.Scale
		}
	}
	svcName := names[0]
	todo := ""
	if strings.TrimSpace(binary) == "" {
		binary = "./" + svcName
		todo = " # TODO: set local binary path"
	}
	ports := planComposePorts(services, names, primary, detectPeerPort(services, names))
	rw := composeRewriter{ports: ports, peers: peerIndex(names), viaProxy: nodes >= 2}
	start := composeStart(primary, binary, rw.rewrite)
	env := composeEnvList(primary.Environment, rw.rewrite)
	ready, readyTODO := composeReady(primary.Healthcheck, rw.rewrite)
	return composePlan{
		name:       sanitizeName(svcName),
		binary:     binary,
		todoBinary: todo,
		nodes:      nodes,
		services:   names,
		start:      start,
		env:        env,
		ports:      ports,
		readyCmd:   ready,
		readyTODO:  readyTODO,
		peerTODO:   rw.peerTODO,
		multi:      nodes >= 2,
	}
}

func peerIndex(names []string) map[string]int {
	out := make(map[string]int, len(names))
	for i, name := range names {
		out[name] = i
	}
	return out
}

func detectPeerPort(services map[string]composeService, names []string) int {
	index := peerIndex(names)
	counts := map[int]int{}
	scan := func(s string) {
		for _, m := range peerRE.FindAllStringSubmatch(s, -1) {
			if _, ok := index[m[1]]; !ok {
				continue
			}
			port, err := strconv.Atoi(m[2])
			if err == nil {
				counts[port]++
			}
		}
	}
	for _, name := range names {
		svc := services[name]
		for _, arg := range append(append([]string{}, svc.Entrypoint...), svc.Command...) {
			scan(arg)
		}
		for _, v := range svc.Environment {
			scan(v)
		}
	}
	best, bestN := 0, 0
	for port, n := range counts {
		if n > bestN || (n == bestN && (best == 0 || port < best)) {
			best, bestN = port, n
		}
	}
	return best
}

func planComposePorts(services map[string]composeService, names []string, primary composeService, peerHint int) composePortPlan {
	seen := map[int]struct{}{}
	published := map[int]struct{}{}
	for _, name := range names {
		svc := services[name]
		for _, p := range svc.Ports {
			seen[p] = struct{}{}
			published[p] = struct{}{}
		}
		for _, p := range svc.Expose {
			seen[p] = struct{}{}
		}
	}
	if peerHint != 0 {
		seen[peerHint] = struct{}{}
	}
	var ports []int
	for p := range seen {
		ports = append(ports, p)
	}
	sort.Ints(ports)
	plan := composePortPlan{byPort: map[int]string{}}
	if len(ports) == 0 {
		return plan
	}
	peer := peerHint
	if peer == 0 {
		peer = ports[0]
	}
	client := pickClientPort(primary, ports, published, peer)
	plan.clientPort = client
	plan.peerPort = peer
	switch {
	case len(ports) == 1:
		plan.byPort[ports[0]] = "${port}"
	case client == peer:
		plan.byPort[peer] = "${port}"
		for _, p := range ports {
			if p == peer {
				continue
			}
			name := "p" + strconv.Itoa(p)
			plan.names = append(plan.names, name)
			plan.byPort[p] = "${port_" + name + "}"
		}
	default:
		plan.client = true
		plan.byPort[peer] = "${port}"
		plan.byPort[client] = "${client_port}"
		for _, p := range ports {
			if p == peer || p == client {
				continue
			}
			name := "p" + strconv.Itoa(p)
			plan.names = append(plan.names, name)
			plan.byPort[p] = "${port_" + name + "}"
		}
	}
	return plan
}

func pickClientPort(primary composeService, ports []int, published map[int]struct{}, peer int) int {
	if urlPort := healthcheckPort(primary.Healthcheck); urlPort != 0 {
		for _, p := range ports {
			if p == urlPort {
				return p
			}
		}
	}
	for _, p := range ports {
		if p == peer {
			continue
		}
		if _, ok := published[p]; ok {
			return p
		}
	}
	for _, p := range ports {
		if p != peer {
			return p
		}
	}
	return peer
}

func healthcheckPort(h *composeHealth) int {
	u := healthcheckURL(h)
	if u == "" {
		return 0
	}
	parsed, err := url.Parse(u)
	if err != nil {
		return 0
	}
	_, port, err := net.SplitHostPort(parsed.Host)
	if err != nil {
		return 0
	}
	n, _ := strconv.Atoi(port)
	return n
}

func composeStart(svc composeService, binary string, rewrite func(string) string) []string {
	entry, cmd := []string(svc.Entrypoint), []string(svc.Command)
	var argv []string
	switch {
	case len(entry) > 0:
		argv = append(append([]string{}, entry...), cmd...)
	default:
		argv = append([]string{}, cmd...)
	}
	if len(argv) == 0 {
		return []string{binary}
	}
	if strings.HasPrefix(argv[0], "-") {
		argv = append([]string{binary}, argv...)
	} else if isShell(argv[0]) {
		// Keep the wrapper; --binary still names the local executable in binary.default.
	} else {
		argv[0] = binary
	}
	for i := range argv {
		argv[i] = rewrite(argv[i])
	}
	return argv
}

func isShell(bin string) bool {
	base := bin
	if i := strings.LastIndex(bin, "/"); i >= 0 {
		base = bin[i+1:]
	}
	switch base {
	case "sh", "bash", "dash":
		return true
	}
	return false
}

func composeEnvList(env composeEnv, rewrite func(string) string) [][2]string {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([][2]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, [2]string{k, rewrite(env[k])})
	}
	return out
}

func composeReady(h *composeHealth, rewrite func(string) string) ([]string, bool) {
	raw := healthcheckURL(h)
	if raw == "" {
		return nil, true
	}
	rewritten := rewrite(normalizeHealthHost(raw))
	return []string{"/bin/sh", "-c", "curl -fsS " + rewritten + " >/dev/null && echo OK"}, false
}

func normalizeHealthHost(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return raw
	}
	hostname, port, err := net.SplitHostPort(parsed.Host)
	if err != nil {
		hostname, port = parsed.Host, ""
	}
	if hostname == "0.0.0.0" || hostname == "localhost" || hostname == "" {
		hostname = "127.0.0.1"
	}
	parsed.Host = hostname
	if port != "" {
		parsed.Host += ":" + port
	}
	return parsed.String()
}

func healthcheckURL(h *composeHealth) string {
	if h == nil || h.Disable || len(h.Test) == 0 {
		return ""
	}
	parts := append([]string{}, h.Test...)
	if len(parts) == 1 && strings.EqualFold(parts[0], "NONE") {
		return ""
	}
	if len(parts) > 0 {
		switch strings.ToUpper(parts[0]) {
		case "NONE":
			return ""
		case "CMD", "CMD-SHELL":
			parts = parts[1:]
		}
	}
	joined := strings.Join(parts, " ")
	if !strings.Contains(joined, "curl") && !strings.Contains(joined, "wget") {
		return ""
	}
	return firstHTTPURL(joined)
}

func firstHTTPURL(s string) string {
	for _, field := range strings.Fields(s) {
		field = strings.Trim(field, `"'`)
		if strings.HasPrefix(field, "http://") || strings.HasPrefix(field, "https://") {
			return field
		}
	}
	return ""
}

type composeRewriter struct {
	ports    composePortPlan
	peers    map[string]int
	viaProxy bool
	peerTODO bool
}

var (
	bindRE = regexp.MustCompile(`(?i)(?:0\.0\.0\.0|localhost|127\.0\.0\.1):(\d+)`)
	dataRE = regexp.MustCompile(`(?:/data|/var/lib/[^/\s"'=]+)`)
	peerRE = regexp.MustCompile(`\b([A-Za-z0-9][A-Za-z0-9_.-]*):(\d+)\b`)
)

func (r *composeRewriter) rewrite(s string) string {
	s = bindRE.ReplaceAllStringFunc(s, func(m string) string {
		_, port, err := net.SplitHostPort(m)
		if err != nil {
			return m
		}
		n, _ := strconv.Atoi(port)
		if v, ok := r.ports.byPort[n]; ok {
			return "127.0.0.1:" + v
		}
		return "127.0.0.1:" + port
	})
	s = dataRE.ReplaceAllStringFunc(s, func(string) string { return "${data_dir}" })
	s = peerRE.ReplaceAllStringFunc(s, func(m string) string {
		host, port, ok := strings.Cut(m, ":")
		if !ok {
			return m
		}
		idx, found := r.peers[host]
		if !found {
			return m
		}
		r.peerTODO = true
		if r.viaProxy {
			return "${peer_addr_" + strconv.Itoa(idx) + "}"
		}
		n, _ := strconv.Atoi(port)
		if v, ok := r.ports.byPort[n]; ok {
			return "127.0.0.1:" + v
		}
		return "127.0.0.1:" + port
	})
	return s
}

func envHasPeerRewrite(env [][2]string) bool {
	for _, kv := range env {
		if strings.Contains(kv[1], "${peer_addr_") {
			return true
		}
	}
	return false
}

func sanitizeName(name string) string {
	name = strings.ToLower(name)
	var b strings.Builder
	for i, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case i > 0 && (r == '_' || r == '-' || (r >= '0' && r <= '9')):
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "compose"
	}
	return b.String()
}

func renderComposeYAML(p composePlan, outName string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Generated by fuss init --from-compose.\n")
	fmt.Fprintf(&b, "# Review any # TODO comments, then run: fuss explore %s\n", outName)
	fmt.Fprintf(&b, "name: %s\n", p.name)
	fmt.Fprintf(&b, "binary:\n  default: %s%s\n", yamlQuote(p.binary), p.todoBinary)
	if len(p.env) > 0 {
		b.WriteString("env:\n")
		for _, kv := range p.env {
			fmt.Fprintf(&b, "  %s: %s\n", kv[0], yamlQuote(kv[1]))
		}
		if envHasPeerRewrite(p.env) {
			b.WriteString("  # TODO: verify rewritten peer addr\n")
		}
	}
	fmt.Fprintf(&b, "topology:\n  nodes: %d\n  client_via_proxy: %t\n  data_dir: \"${dir}/node${i}\"\n  ports:\n    base: 0\n", p.nodes, p.ports.client)
	if p.ports.client {
		b.WriteString("    client_base: 0\n")
	}
	if len(p.ports.names) > 0 {
		fmt.Fprintf(&b, "    names: [%s]\n", strings.Join(p.ports.names, ", "))
	}
	if p.multi {
		b.WriteString("  proxy_mode: per_node_owned\n  peers:\n    via_proxy: true\n")
		if p.ports.peerName != "" {
			fmt.Fprintf(&b, "    port_name: %s\n", p.ports.peerName)
		}
	}
	b.WriteString("  start:\n")
	for _, arg := range p.start {
		fmt.Fprintf(&b, "    - %s\n", yamlQuote(arg))
	}
	if p.peerTODO {
		b.WriteString("    # TODO: verify rewritten peer addr\n")
	}
	if p.readyTODO {
		b.WriteString("  ready:\n    # Replace this with your server's readiness file or command.\n    file: \"${data_dir}/ready\"\n    timeout: 10s\n")
	} else {
		b.WriteString("  ready:\n    command:\n")
		for _, arg := range p.readyCmd {
			fmt.Fprintf(&b, "      - %s\n", yamlQuote(arg))
		}
		b.WriteString("    contains: OK\n    timeout: 10s\n")
	}
	b.WriteString("nemesis:\n  duration: 8s\n  interval: 2s\n  quiet_period: 2s\n  actions:\n")
	if p.multi {
		b.WriteString("    - type: cut_link\n      from: random\n      to: random\n      mode: reset\n    - type: kill_node\n      target: random\n      restart_delay: 1s\n    - type: pause_node\n      target: random\n      pause_duration: 2s\n")
	} else {
		b.WriteString("    - type: kill_node\n      target: \"0\"\n      restart_delay: 1s\n")
	}
	b.WriteString("workload:\n  driver: http_kv\n  timeout: 500ms\n  targets: \"${client_addrs}\"\n  put:\n    method: PUT\n    url: \"http://${target}/kv/${key}\" # TODO: match the target HTTP API\n    body: \"${value}\"\n  get:\n    method: GET\n    url: \"http://${target}/kv/${key}\" # TODO: match the target HTTP API\n")
	b.WriteString("check:\n  porcupine: true\nproperties:\n  eventually:\n    - eventually_available:\n        n: 1\n")
	if p.multi {
		b.WriteString("    - all_nodes_ready: true\n")
	}
	b.WriteString("  sometimes:\n    # sometimes checks exit 1 when workload concurrency is too low to overlap a fault; uncomment after basic runs pass\n    # - fault_during_inflight: {}\n")
	return b.String()
}

func (a *composeArgv) UnmarshalYAML(n *yaml.Node) error {
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Tag == "!!null" {
			*a = nil
			return nil
		}
		*a = splitShell(n.Value)
		return nil
	case yaml.SequenceNode:
		out := make([]string, 0, len(n.Content))
		for _, c := range n.Content {
			out = append(out, scalarString(c))
		}
		*a = out
		return nil
	case yaml.AliasNode:
		return a.UnmarshalYAML(n.Alias)
	default:
		return fmt.Errorf("line %d: command/entrypoint must be a string or list", n.Line)
	}
}

func (e *composeEnv) UnmarshalYAML(n *yaml.Node) error {
	out := composeEnv{}
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Tag == "!!null" {
			*e = out
			return nil
		}
		return fmt.Errorf("line %d: environment must be a map or list", n.Line)
	case yaml.MappingNode:
		for i := 0; i < len(n.Content); i += 2 {
			out[n.Content[i].Value] = scalarString(n.Content[i+1])
		}
	case yaml.SequenceNode:
		for _, c := range n.Content {
			k, v, ok := strings.Cut(scalarString(c), "=")
			if !ok {
				k, v = scalarString(c), ""
			}
			out[k] = v
		}
	case yaml.AliasNode:
		return e.UnmarshalYAML(n.Alias)
	default:
		return fmt.Errorf("line %d: environment must be a map or list", n.Line)
	}
	*e = out
	return nil
}

func (p *composePorts) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode && n.Tag == "!!null" {
		*p = nil
		return nil
	}
	if n.Kind != yaml.SequenceNode {
		return fmt.Errorf("line %d: ports must be a list", n.Line)
	}
	var out []int
	for _, c := range n.Content {
		port, err := parseComposePort(c)
		if err != nil {
			return err
		}
		if port > 0 {
			out = append(out, port)
		}
	}
	*p = out
	return nil
}

func (e *composeExpose) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind == yaml.ScalarNode && n.Tag == "!!null" {
		*e = nil
		return nil
	}
	if n.Kind != yaml.SequenceNode {
		return fmt.Errorf("line %d: expose must be a list", n.Line)
	}
	var out []int
	for _, c := range n.Content {
		s := strings.Split(scalarString(c), "/")[0]
		port, err := strconv.Atoi(s)
		if err != nil {
			return fmt.Errorf("line %d: invalid expose %q", c.Line, scalarString(c))
		}
		out = append(out, port)
	}
	*e = out
	return nil
}

func (t *composeHealthTest) UnmarshalYAML(n *yaml.Node) error {
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Tag == "!!null" {
			*t = nil
			return nil
		}
		*t = []string{n.Value}
		return nil
	case yaml.SequenceNode:
		out := make([]string, 0, len(n.Content))
		for _, c := range n.Content {
			out = append(out, scalarString(c))
		}
		*t = out
		return nil
	case yaml.AliasNode:
		return t.UnmarshalYAML(n.Alias)
	default:
		return fmt.Errorf("line %d: healthcheck.test must be a string or list", n.Line)
	}
}

func parseComposePort(n *yaml.Node) (int, error) {
	if n.Kind == yaml.MappingNode {
		var obj struct {
			Target    int `yaml:"target"`
			Published any `yaml:"published"`
		}
		if err := n.Decode(&obj); err != nil {
			return 0, err
		}
		return obj.Target, nil
	}
	s := scalarString(n)
	s = strings.Split(s, "/")[0]
	parts := strings.Split(s, ":")
	target := parts[len(parts)-1]
	port, err := strconv.Atoi(target)
	if err != nil {
		return 0, fmt.Errorf("line %d: invalid port %q", n.Line, scalarString(n))
	}
	return port, nil
}

func scalarString(n *yaml.Node) string {
	if n == nil {
		return ""
	}
	if n.Kind == yaml.AliasNode && n.Alias != nil {
		return scalarString(n.Alias)
	}
	return n.Value
}

func splitShell(s string) []string {
	var out []string
	var b strings.Builder
	quote := rune(0)
	flush := func() {
		if b.Len() > 0 {
			out = append(out, b.String())
			b.Reset()
		}
	}
	for _, r := range s {
		switch {
		case quote != 0:
			if r == quote {
				quote = 0
			} else {
				b.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
		case unicode.IsSpace(r):
			flush()
		default:
			b.WriteRune(r)
		}
	}
	flush()
	return out
}
