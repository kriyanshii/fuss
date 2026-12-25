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
type composeExpose []int
type composeHealthTest []string

type composeEnv struct {
	values      map[string]string
	passthrough []string
}

type composePorts struct {
	ports   []int
	skipped []string
}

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
			if replicaPrefixMatch(name, want) {
				matched = append(matched, name)
			}
		}
		if len(matched) == 0 {
			return nil, fmt.Errorf("compose service %q not found", want)
		}
		return largestImageGroup(services, matched), nil
	}
	var names []string
	for name := range services {
		names = append(names, name)
	}
	return largestImageGroup(services, names), nil
}

func replicaPrefixMatch(name, prefix string) bool {
	if name == prefix {
		return true
	}
	if !strings.HasPrefix(name, prefix) {
		return false
	}
	rest := name[len(prefix):]
	if rest == "" {
		return true
	}
	if rest[0] == '-' || rest[0] == '_' {
		rest = rest[1:]
	}
	if rest == "" {
		return false
	}
	for _, r := range rest {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func largestImageGroup(services map[string]composeService, names []string) []string {
	groups := map[string][]string{}
	for _, name := range names {
		key := normalizeImage(services[name].Image)
		if key == "" {
			key = "service:" + name
		}
		groups[key] = append(groups[key], name)
	}
	var best []string
	var bestKey string
	for key, group := range groups {
		sort.Strings(group)
		switch {
		case len(group) > len(best):
			best, bestKey = group, key
		case len(group) == len(best) && (bestKey == "" || group[0] < best[0] || (group[0] == best[0] && key < bestKey)):
			best, bestKey = group, key
		}
	}
	return best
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
	readyNote                string
	peerTODO                 bool
	shellTODO                string
	skippedPorts             []string
	passthrough              []string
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
	var skipped, passthrough []string
	for _, name := range names {
		svc := services[name]
		if svc.Deploy != nil && svc.Deploy.Replicas != nil && *svc.Deploy.Replicas > nodes {
			nodes = *svc.Deploy.Replicas
		}
		if svc.Scale != nil && *svc.Scale > nodes {
			nodes = *svc.Scale
		}
		skipped = append(skipped, svc.Ports.skipped...)
	}
	passthrough = append(passthrough, primary.Environment.passthrough...)
	sort.Strings(skipped)
	sort.Strings(passthrough)
	svcName := names[0]
	todo := ""
	if strings.TrimSpace(binary) == "" {
		binary = "./" + svcName
		todo = " # TODO: set local binary path"
	}
	ports := planComposePorts(services, names, primary, detectPeerPort(services, names))
	rw := composeRewriter{ports: ports, peers: peerIndex(names), viaProxy: nodes >= 2}
	start, shellTODO := composeStart(primary, binary, rw.rewrite)
	env := composeEnvList(primary.Environment, rw.rewrite)
	ready, readyTODO, readyNote := composeReady(primary.Healthcheck, rw.rewrite)
	return composePlan{
		name:         sanitizeName(svcName),
		binary:       binary,
		todoBinary:   todo,
		nodes:        nodes,
		services:     names,
		start:        start,
		env:          env,
		ports:        ports,
		readyCmd:     ready,
		readyTODO:    readyTODO,
		readyNote:    readyNote,
		peerTODO:     rw.peerTODO,
		shellTODO:    shellTODO,
		skippedPorts: uniqueStrings(skipped),
		passthrough:  uniqueStrings(passthrough),
		multi:        nodes >= 2,
	}
}

func uniqueStrings(in []string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, s := range in {
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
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
		for _, v := range svc.Environment.values {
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
		for _, p := range svc.Ports.ports {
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
	if u == "" || !safeHealthURL(u) {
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

func composeStart(svc composeService, binary string, rewrite func(string) string) ([]string, string) {
	entry, cmd := []string(svc.Entrypoint), []string(svc.Command)
	var argv []string
	switch {
	case len(entry) == 2 && isShell(entry[0]) && entry[1] == "-c" && len(cmd) > 0:
		script := cmd[0]
		if len(cmd) > 1 {
			script = strings.Join(cmd, " ")
		}
		argv = []string{entry[0], entry[1], script}
	case len(entry) > 0:
		argv = append(append([]string{}, entry...), cmd...)
	default:
		argv = append([]string{}, cmd...)
	}
	shellTODO := ""
	if inner, ok := unwrapShell(argv); ok {
		argv = inner
	} else if isShellWrapper(argv) {
		shellTODO = "# TODO: unwrap the shell entrypoint and exec the local binary so per_node_owned can see the node process"
	}
	if len(argv) == 0 {
		return []string{binary}, shellTODO
	}
	if strings.HasPrefix(argv[0], "-") {
		argv = append([]string{binary}, argv...)
	} else if isShell(argv[0]) {
		// Keep an un-unwrappable wrapper; --binary still names binary.default.
	} else {
		argv[0] = binary
	}
	for i := range argv {
		argv[i] = rewrite(argv[i])
	}
	return argv, shellTODO
}

func unwrapShell(argv []string) ([]string, bool) {
	if !isShellWrapper(argv) {
		return nil, false
	}
	script := argv[2]
	if len(argv) > 3 || hasShellOps(script) {
		return nil, false
	}
	inner := splitShell(script)
	if len(inner) > 0 && inner[0] == "exec" {
		inner = inner[1:]
	}
	if len(inner) == 0 || isShell(inner[0]) {
		return nil, false
	}
	return inner, true
}

func isShellWrapper(argv []string) bool {
	return len(argv) >= 3 && isShell(argv[0]) && argv[1] == "-c"
}

func hasShellOps(s string) bool {
	if strings.ContainsAny(s, "|&;<>()`$\n") {
		return true
	}
	return strings.Contains(s, "&&") || strings.Contains(s, "||")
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
	keys := make([]string, 0, len(env.values))
	for k := range env.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([][2]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, [2]string{k, rewrite(env.values[k])})
	}
	return out
}

func composeReady(h *composeHealth, rewrite func(string) string) ([]string, bool, string) {
	raw := healthcheckURL(h)
	if raw == "" {
		return nil, true, ""
	}
	if !safeHealthURL(raw) {
		return nil, true, "# TODO: healthcheck URL was rejected; replace this ready probe"
	}
	rewritten := rewrite(normalizeHealthHost(raw))
	if !safeRewrittenHealthURL(rewritten) {
		return nil, true, "# TODO: rewritten healthcheck URL was rejected; replace this ready probe"
	}
	return []string{"curl", "-fsS", "-o", "/dev/null", rewritten}, false, ""
}

func safeHealthURL(raw string) bool {
	if strings.ContainsAny(raw, ";|&$`\n\r\"' \t") {
		return false
	}
	return parseHealthURL(raw)
}

func safeRewrittenHealthURL(raw string) bool {
	stripped := raw
	for _, ph := range []string{"${port}", "${client_port}", "${data_dir}"} {
		stripped = strings.ReplaceAll(stripped, ph, "1")
	}
	stripped = portNameRE.ReplaceAllString(stripped, "1")
	if strings.ContainsAny(stripped, ";|&$`\n\r\"' \t") {
		return false
	}
	return parseHealthURL(stripped)
}

func parseHealthURL(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil {
		return false
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return false
	}
	return parsed.Host != ""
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
	if hostname == "0.0.0.0" || hostname == "localhost" || hostname == "" || hostname == "::" || hostname == "[::]" {
		hostname = "127.0.0.1"
	}
	if hostname == "::1" || hostname == "[::1]" {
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
	bindRE     = regexp.MustCompile(`(?i)(?:0\.0\.0\.0|localhost|127\.0\.0\.1|\[::1?\]):(\d+)`)
	peerRE     = regexp.MustCompile(`\b([A-Za-z0-9][A-Za-z0-9_.-]*):(\d+)\b`)
	portNameRE = regexp.MustCompile(`\$\{port_[A-Za-z0-9_]+\}`)
)

func (r *composeRewriter) rewrite(s string) string {
	s = bindRE.ReplaceAllStringFunc(s, func(m string) string {
		port := m[strings.LastIndex(m, ":")+1:]
		n, err := strconv.Atoi(port)
		if err != nil {
			return m
		}
		if v, ok := r.ports.byPort[n]; ok {
			return "127.0.0.1:" + v
		}
		return "127.0.0.1:" + port
	})
	s = rewriteDataPaths(s)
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

func rewriteDataPaths(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if _, n := dataPrefixAt(s, i); n > 0 {
			b.WriteString("${data_dir}")
			i += n
			for i < len(s) && (s[i] == '/' || isPathChar(rune(s[i]))) {
				b.WriteByte(s[i])
				i++
			}
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

func dataPrefixAt(s string, i int) (string, int) {
	if i > 0 && isPathChar(rune(s[i-1])) {
		return "", 0
	}
	rest := s[i:]
	switch {
	case strings.HasPrefix(rest, "/data") && pathBoundary(rest, len("/data")):
		return "/data", len("/data")
	case strings.HasPrefix(rest, "/var/lib/"):
		name := rest[len("/var/lib/"):]
		n := 0
		for n < len(name) && isPathChar(rune(name[n])) {
			n++
		}
		if n == 0 {
			return "", 0
		}
		end := len("/var/lib/") + n
		if pathBoundary(rest, end) {
			return rest[:end], end
		}
	}
	return "", 0
}

func pathBoundary(s string, end int) bool {
	if end >= len(s) {
		return true
	}
	return !isPathChar(rune(s[end]))
}

func isPathChar(r rune) bool {
	return r == '_' || r == '-' || r == '.' || unicode.IsLetter(r) || unicode.IsDigit(r)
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
	for _, skipped := range p.skippedPorts {
		fmt.Fprintf(&b, "# TODO: skipped port range %s\n", skipped)
	}
	fmt.Fprintf(&b, "name: %s\n", yamlQuote(p.name))
	fmt.Fprintf(&b, "binary:\n  default: %s%s\n", yamlQuote(p.binary), p.todoBinary)
	if len(p.env) > 0 || len(p.passthrough) > 0 {
		b.WriteString("env:\n")
		for _, kv := range p.env {
			fmt.Fprintf(&b, "  %s: %s\n", yamlQuote(kv[0]), yamlQuote(kv[1]))
		}
		if envHasPeerRewrite(p.env) {
			b.WriteString("  # TODO: verify rewritten peer addr\n")
		}
		for _, key := range p.passthrough {
			fmt.Fprintf(&b, "  # TODO: host-passthrough env %s omitted; set it explicitly if the process needs it\n", key)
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
	if p.shellTODO != "" {
		fmt.Fprintf(&b, "    %s\n", p.shellTODO)
	}
	if p.readyTODO {
		b.WriteString("  ready:\n    # Replace this with your server's readiness file or command.\n")
		if p.readyNote != "" {
			fmt.Fprintf(&b, "    %s\n", p.readyNote)
		}
		b.WriteString("    file: \"${data_dir}/ready\"\n    timeout: 10s\n")
	} else {
		b.WriteString("  ready:\n")
		for _, arg := range p.readyCmd {
			fmt.Fprintf(&b, "    - %s\n", yamlQuote(arg))
		}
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
	out := composeEnv{values: map[string]string{}}
	switch n.Kind {
	case yaml.ScalarNode:
		if n.Tag == "!!null" {
			*e = out
			return nil
		}
		return fmt.Errorf("line %d: environment must be a map or list", n.Line)
	case yaml.MappingNode:
		for i := 0; i < len(n.Content); i += 2 {
			key := n.Content[i].Value
			val := n.Content[i+1]
			if val.Tag == "!!null" {
				out.passthrough = append(out.passthrough, key)
				continue
			}
			out.values[key] = scalarString(val)
		}
	case yaml.SequenceNode:
		for _, c := range n.Content {
			raw := scalarString(c)
			k, v, ok := strings.Cut(raw, "=")
			if !ok {
				out.passthrough = append(out.passthrough, raw)
				continue
			}
			out.values[k] = v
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
		*p = composePorts{}
		return nil
	}
	if n.Kind != yaml.SequenceNode {
		return fmt.Errorf("line %d: ports must be a list", n.Line)
	}
	var out composePorts
	for _, c := range n.Content {
		port, skipped, err := parseComposePort(c)
		if err != nil {
			return err
		}
		if skipped != "" {
			out.skipped = append(out.skipped, skipped)
			continue
		}
		if port > 0 {
			out.ports = append(out.ports, port)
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
		if strings.Contains(s, "-") {
			continue
		}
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

func parseComposePort(n *yaml.Node) (int, string, error) {
	if n.Kind == yaml.MappingNode {
		var obj struct {
			Target    any `yaml:"target"`
			Published any `yaml:"published"`
		}
		if err := n.Decode(&obj); err != nil {
			return 0, "", err
		}
		target := strings.TrimSpace(fmt.Sprint(obj.Target))
		if strings.Contains(target, "-") {
			return 0, target, nil
		}
		port, err := strconv.Atoi(target)
		if err != nil {
			return 0, "", fmt.Errorf("line %d: invalid port %q", n.Line, target)
		}
		return port, "", nil
	}
	s := scalarString(n)
	raw := s
	s = strings.Split(s, "/")[0]
	parts := strings.Split(s, ":")
	target := parts[len(parts)-1]
	if strings.Contains(target, "-") || (len(parts) >= 2 && strings.Contains(parts[len(parts)-2], "-") && !strings.HasPrefix(parts[0], "[")) {
		return 0, raw, nil
	}
	port, err := strconv.Atoi(target)
	if err != nil {
		return 0, "", fmt.Errorf("line %d: invalid port %q", n.Line, scalarString(n))
	}
	return port, "", nil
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
	inToken := false
	flush := func() {
		if inToken {
			out = append(out, b.String())
			b.Reset()
			inToken = false
		}
	}
	for _, r := range s {
		switch {
		case quote != 0:
			inToken = true
			if r == quote {
				quote = 0
			} else {
				b.WriteRune(r)
			}
		case r == '\'' || r == '"':
			quote = r
			inToken = true
		case unicode.IsSpace(r):
			flush()
		default:
			inToken = true
			b.WriteRune(r)
		}
	}
	flush()
	return out
}
