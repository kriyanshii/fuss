package engine

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// yamlTopoRole defines one named role inside topology.roles.
type yamlTopoRole struct {
	Name           string            `yaml:"name"`
	Count          *int              `yaml:"count"`
	Sidecar        bool              `yaml:"sidecar"`
	Binary         string            `yaml:"binary"`
	DataDir        string            `yaml:"data_dir"`
	Ports          yamlTopoPorts     `yaml:"ports"`
	ClientViaProxy bool              `yaml:"client_via_proxy"`
	Start          []string          `yaml:"start"`
	Ready          yamlTopoReady     `yaml:"ready"`
	Env            map[string]string `yaml:"env"`
	StopGrace      string            `yaml:"stop_grace"`
}

// topologyNodeSpec is the compiled per-node configuration shared by both
// legacy homogeneous topology.nodes and heterogeneous topology.roles.
type topologyNodeSpec struct {
	Index          int
	ID             string
	Role           string
	RoleIndex      int
	RoleCount      int
	Sidecar        bool
	Binary         string
	DataDir        string
	Ports          yamlTopoPorts
	ClientViaProxy bool
	Start          []string
	Ready          yamlTopoReady
	Env            map[string]string
	StopGrace      string
}

func (s topologyNodeSpec) hasClientPorts() bool {
	return s.ClientViaProxy || s.Ports.hasClientBase()
}

var roleNameRE = regexp.MustCompile(`^[a-z][a-z0-9_-]*$`)

var reservedRoleNames = map[string]bool{
	"random":      true,
	"leader":      true,
	"none":        true,
	"all":         true,
	"majority":    true,
	"single":      true,
	"target":      true,
	"coordinator": true,
	"topology":    true,
}

// UnmarshalYAML accepts either a list of strings (shorthand argv where exit 0
// means ready even with empty stdout) or the mapping form
// {file, contains, command, timeout}. Unknown mapping keys are rejected.
func (r *yamlTopoReady) UnmarshalYAML(n *yaml.Node) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.AliasNode {
		if n.Alias == nil {
			return fmt.Errorf("ready: empty alias")
		}
		return r.UnmarshalYAML(n.Alias)
	}
	switch n.Kind {
	case yaml.SequenceNode:
		var argv []string
		if err := n.Decode(&argv); err != nil {
			return err
		}
		*r = yamlTopoReady{Command: argv, fromSeq: true}
		return nil
	case yaml.MappingNode:
		if err := rejectUnknownKeys(n, "engine.yamlTopoReady", "file", "contains", "command", "timeout"); err != nil {
			return err
		}
		type plain yamlTopoReady
		var tmp plain
		if err := n.Decode(&tmp); err != nil {
			return err
		}
		*r = yamlTopoReady(tmp)
		return nil
	default:
		return fmt.Errorf("line %d: ready must be a list of strings or a mapping", n.Line)
	}
}

func (t yamlTopology) isRoleBased() bool {
	return len(t.Roles) > 0
}

func (t yamlTopology) hasNodes() bool {
	return len(t.specs) > 0 || t.Nodes > 0
}

func (t yamlTopology) nodeSpecs() []topologyNodeSpec {
	if len(t.specs) > 0 {
		return t.specs
	}
	if t.Nodes <= 0 {
		return nil
	}
	specs := make([]topologyNodeSpec, t.Nodes)
	for i := range t.Nodes {
		specs[i] = topologyNodeSpec{
			Index:          i,
			ID:             nodeName(i),
			RoleIndex:      i,
			RoleCount:      t.Nodes,
			DataDir:        t.DataDir,
			Ports:          t.Ports,
			ClientViaProxy: t.ClientViaProxy,
			Start:          t.Start,
			Ready:          t.Ready,
			StopGrace:      t.StopGrace,
		}
	}
	return specs
}

func (t yamlTopology) specAt(i int) topologyNodeSpec {
	specs := t.nodeSpecs()
	if i >= 0 && i < len(specs) {
		return specs[i]
	}
	return topologyNodeSpec{
		Index:          i,
		ID:             nodeName(i),
		DataDir:        t.DataDir,
		Ports:          t.Ports,
		ClientViaProxy: t.ClientViaProxy,
		Start:          t.Start,
		Ready:          t.Ready,
		StopGrace:      t.StopGrace,
	}
}

func (t yamlTopology) nodeID(i int) string {
	return t.specAt(i).ID
}

func (t yamlTopology) isSidecar(i int) bool {
	specs := t.nodeSpecs()
	if i >= 0 && i < len(specs) {
		return specs[i].Sidecar
	}
	return false
}

func (t yamlTopology) clusterIndices() []int {
	specs := t.nodeSpecs()
	out := make([]int, 0, len(specs))
	for i, s := range specs {
		if !s.Sidecar {
			out = append(out, i)
		}
	}
	return out
}

func (t yamlTopology) sidecarIndices() []int {
	specs := t.nodeSpecs()
	var out []int
	for i, s := range specs {
		if s.Sidecar {
			out = append(out, i)
		}
	}
	return out
}

func (t yamlTopology) anyClientViaProxy() bool {
	if t.ClientViaProxy {
		return true
	}
	for _, s := range t.nodeSpecs() {
		if s.ClientViaProxy {
			return true
		}
	}
	return false
}

func (t yamlTopology) peerProxiesEnabled() bool {
	if t.Peers.ViaProxy {
		return true
	}
	return t.isRoleBased() && len(t.clusterIndices()) >= 2
}

func (t yamlTopology) hasFixedPorts() bool {
	for _, s := range t.nodeSpecs() {
		if s.Ports.Base > 0 {
			return true
		}
		if s.hasClientPorts() && s.Ports.clientBase() > 0 {
			return true
		}
	}
	return false
}

func (t yamlTopology) maxReadyTimeout() time.Duration {
	best := parseYAMLDuration(t.Ready.Timeout, 5*time.Second)
	for _, s := range t.nodeSpecs() {
		d := parseYAMLDuration(s.Ready.Timeout, best)
		if d > best {
			best = d
		}
	}
	return best
}

// resolveTargetCandidates resolves a target name to topology node indices.
// Exact node IDs match first, then role names (yielding all instances of that
// role). Legacy numeric or node_<index> refs are accepted only on non-role
// topologies.
func (t yamlTopology) resolveTargetCandidates(raw string) (indices []int, isRole bool, err error) {
	spec := strings.TrimSpace(raw)
	if spec == "" {
		return nil, false, fmt.Errorf("empty target")
	}
	specs := t.nodeSpecs()
	for i, s := range specs {
		if s.ID == spec {
			return []int{i}, false, nil
		}
	}
	if t.isRoleBased() {
		var roleIdx []int
		for i, s := range specs {
			if s.Role == spec {
				roleIdx = append(roleIdx, i)
			}
		}
		if len(roleIdx) > 0 {
			return roleIdx, true, nil
		}
		return nil, false, fmt.Errorf("unknown node or role %q", spec)
	}
	idx, perr := parseNodeRef(spec)
	if perr != nil {
		return nil, false, perr
	}
	if idx < 0 || idx >= len(specs) {
		return nil, false, fmt.Errorf("node %d outside 0..%d", idx, len(specs)-1)
	}
	return []int{idx}, false, nil
}

// resolveNodeID resolves an exact recorded node ID (e.g. "server", "worker_0",
// "node_0", or legacy numeric index) to a single topology index.
func (t yamlTopology) resolveNodeID(raw string) (int, error) {
	spec := strings.TrimSpace(raw)
	if spec == "" {
		return -1, fmt.Errorf("empty node")
	}
	specs := t.nodeSpecs()
	for i, s := range specs {
		if s.ID == spec {
			return i, nil
		}
	}
	if !t.isRoleBased() {
		idx, err := parseNodeRef(spec)
		if err != nil {
			return -1, err
		}
		if idx < 0 || idx >= len(specs) {
			return -1, fmt.Errorf("node %d outside 0..%d", idx, len(specs)-1)
		}
		return idx, nil
	}
	return -1, fmt.Errorf("unknown node %q", spec)
}

func (t yamlTopology) allSidecar(indices []int) bool {
	if len(indices) == 0 {
		return false
	}
	for _, i := range indices {
		if !t.isSidecar(i) {
			return false
		}
	}
	return true
}

func (t yamlTopology) allClientViaProxy(indices []int) bool {
	if len(indices) == 0 {
		return false
	}
	specs := t.nodeSpecs()
	for _, i := range indices {
		if i < 0 || i >= len(specs) || !specs[i].ClientViaProxy {
			return false
		}
	}
	return true
}

// compileAndValidateTopology validates both legacy topology.nodes and
// heterogeneous topology.roles and populates topo.specs (and topo.Nodes).
func compileAndValidateTopology(path string, topo *yamlTopology) error {
	if topo.Nodes < 0 {
		return fmt.Errorf("target-config %s: topology.nodes must be >= 0", path)
	}
	if topo.Nodes > 0 && len(topo.Roles) > 0 {
		return fmt.Errorf("target-config %s: topology.nodes and topology.roles are mutually exclusive", path)
	}
	if len(topo.Roles) == 0 {
		if topo.Ports.Base < 0 || topo.Ports.Base > 65535 {
			return fmt.Errorf("target-config %s: topology.ports.base must be between 0 and 65535", path)
		}
		if topo.Ports.hasClientBase() && (topo.Ports.clientBase() < 0 || topo.Ports.clientBase() > 65535) {
			return fmt.Errorf("target-config %s: topology.ports.client_base must be between 0 and 65535", path)
		}
		if topo.Nodes > 0 {
			baseSlots := topo.Nodes * (len(topo.Ports.Names) + 1)
			if topo.Ports.Base > 0 && topo.Ports.Base+baseSlots-1 > 65535 {
				return fmt.Errorf("target-config %s: topology.ports.base range exceeds 65535", path)
			}
			if topo.hasClientPorts() && topo.Ports.clientBase() > 0 {
				if topo.Ports.clientBase()+topo.Nodes-1 > 65535 {
					return fmt.Errorf("target-config %s: topology.ports.client_base range exceeds 65535", path)
				}
				if topo.Ports.Base > 0 && portSpansOverlap(topo.Ports.Base, baseSlots, topo.Ports.clientBase(), topo.Nodes) {
					return fmt.Errorf("target-config %s: topology.ports.base and topology.ports.client_base ranges overlap", path)
				}
			}
		}
		return nil
	}

	if len(topo.Start) > 0 {
		return fmt.Errorf("target-config %s: topology.start cannot be set when topology.roles is used (set start on each role)", path)
	}
	if topo.Ports.Base != 0 || topo.Ports.hasClientBase() || len(topo.Ports.Names) > 0 {
		return fmt.Errorf("target-config %s: topology.ports cannot be set when topology.roles is used (set ports on each role)", path)
	}

	seenRole := make(map[string]struct{}, len(topo.Roles))
	seenID := make(map[string]struct{})
	roleNames := make(map[string]struct{}, len(topo.Roles))
	for i, r := range topo.Roles {
		if r.Name == "" || strings.TrimSpace(r.Name) != r.Name {
			return fmt.Errorf("target-config %s: topology.roles[%d].name %q must be a non-empty identifier without whitespace", path, i, r.Name)
		}
		if !roleNameRE.MatchString(r.Name) {
			return fmt.Errorf("target-config %s: topology.roles[%d].name %q must match ^[a-z][a-z0-9_-]*$", path, i, r.Name)
		}
		if reservedRoleNames[r.Name] {
			return fmt.Errorf("target-config %s: topology.roles[%d].name %q is a reserved keyword", path, i, r.Name)
		}
		if _, dup := seenRole[r.Name]; dup {
			return fmt.Errorf("target-config %s: topology.roles: duplicate role name %q", path, r.Name)
		}
		seenRole[r.Name] = struct{}{}
		roleNames[r.Name] = struct{}{}
	}

	type portSpan struct {
		label string
		start int
		count int
	}
	var staticSpans []portSpan
	var specs []topologyNodeSpec
	clusterCount := 0

	for i, r := range topo.Roles {
		where := fmt.Sprintf("topology.roles[%s]", r.Name)
		count := 1
		if r.Count != nil {
			count = *r.Count
			if count <= 0 {
				return fmt.Errorf("target-config %s: %s.count must be >= 1 (got %d)", path, where, count)
			}
		}
		if r.Sidecar && r.ClientViaProxy {
			return fmt.Errorf("target-config %s: %s: sidecar role cannot enable client_via_proxy", path, where)
		}
		if len(r.Start) == 0 || strings.TrimSpace(r.Start[0]) == "" {
			return fmt.Errorf("target-config %s: %s.start is required", path, where)
		}
		if r.Ready.Timeout != "" {
			d, err := time.ParseDuration(strings.TrimSpace(r.Ready.Timeout))
			if err != nil || d <= 0 {
				return fmt.Errorf("target-config %s: %s.ready.timeout %q must be a positive duration", path, where, r.Ready.Timeout)
			}
		}
		if r.Ready.fromSeq && (len(r.Ready.Command) == 0 || strings.TrimSpace(r.Ready.Command[0]) == "") {
			return fmt.Errorf("target-config %s: %s.ready command cannot be empty", path, where)
		}
		if r.StopGrace != "" {
			d, err := time.ParseDuration(strings.TrimSpace(r.StopGrace))
			if err != nil || d < 0 {
				return fmt.Errorf("target-config %s: %s.stop_grace %q must be a non-negative duration", path, where, r.StopGrace)
			}
		}
		for k := range r.Env {
			if strings.TrimSpace(k) == "" || strings.Contains(k, "=") {
				return fmt.Errorf("target-config %s: %s.env key %q is invalid", path, where, k)
			}
		}
		if r.Ports.Base < 0 || r.Ports.Base > 65535 {
			return fmt.Errorf("target-config %s: %s.ports.base must be between 0 and 65535", path, where)
		}
		if r.Ports.hasClientBase() && (r.Ports.clientBase() < 0 || r.Ports.clientBase() > 65535) {
			return fmt.Errorf("target-config %s: %s.ports.client_base must be between 0 and 65535", path, where)
		}
		seenPortName := map[string]bool{}
		for _, pn := range r.Ports.Names {
			if !validPortName(pn) {
				return fmt.Errorf("target-config %s: %s.ports.names: invalid name %q", path, where, pn)
			}
			if seenPortName[pn] {
				return fmt.Errorf("target-config %s: %s.ports.names: duplicate %q", path, where, pn)
			}
			seenPortName[pn] = true
		}
		clientViaProxy := r.ClientViaProxy || (!r.Sidecar && topo.ClientViaProxy)
		hasClient := clientViaProxy || r.Ports.hasClientBase()
		if r.Ports.Base > 0 {
			slots := count * (len(r.Ports.Names) + 1)
			if r.Ports.Base+slots-1 > 65535 {
				return fmt.Errorf("target-config %s: %s.ports.base range exceeds 65535", path, where)
			}
			staticSpans = append(staticSpans, portSpan{label: where + ".ports.base", start: r.Ports.Base, count: slots})
		}
		if hasClient && r.Ports.clientBase() > 0 {
			if r.Ports.clientBase()+count-1 > 65535 {
				return fmt.Errorf("target-config %s: %s.ports.client_base range exceeds 65535", path, where)
			}
			staticSpans = append(staticSpans, portSpan{label: where + ".ports.client_base", start: r.Ports.clientBase(), count: count})
		}

		if !r.Sidecar {
			clusterCount += count
		}
		ready := r.Ready
		if strings.TrimSpace(ready.Timeout) == "" {
			ready.Timeout = topo.Ready.Timeout
		}
		stopGrace := r.StopGrace
		if strings.TrimSpace(stopGrace) == "" {
			stopGrace = topo.StopGrace
		}
		dataDir := r.DataDir
		if strings.TrimSpace(dataDir) == "" {
			dataDir = topo.DataDir
		}
		for k := range count {
			id := r.Name
			if count > 1 {
				id = fmt.Sprintf("%s_%d", r.Name, k)
			}
			if _, dup := seenID[id]; dup {
				return fmt.Errorf("target-config %s: topology.roles[%d] (%s): generated node id %q collides with another node", path, i, r.Name, id)
			}
			if id != r.Name {
				if _, collidesRole := roleNames[id]; collidesRole {
					return fmt.Errorf("target-config %s: topology.roles[%d] (%s): generated node id %q collides with role %q", path, i, r.Name, id, id)
				}
			}
			seenID[id] = struct{}{}
			specs = append(specs, topologyNodeSpec{
				Index:          len(specs),
				ID:             id,
				Role:           r.Name,
				RoleIndex:      k,
				RoleCount:      count,
				Sidecar:        r.Sidecar,
				Binary:         r.Binary,
				DataDir:        dataDir,
				Ports:          r.Ports,
				ClientViaProxy: clientViaProxy,
				Start:          r.Start,
				Ready:          ready,
				Env:            r.Env,
				StopGrace:      stopGrace,
			})
		}
	}
	if clusterCount == 0 {
		return fmt.Errorf("target-config %s: topology.roles requires at least one non-sidecar role", path)
	}
	for i := 0; i < len(staticSpans); i++ {
		for j := i + 1; j < len(staticSpans); j++ {
			a, b := staticSpans[i], staticSpans[j]
			if portSpansOverlap(a.start, a.count, b.start, b.count) {
				return fmt.Errorf("target-config %s: %s (%d..%d) and %s (%d..%d) overlap",
					path, a.label, a.start, a.start+a.count-1, b.label, b.start, b.start+b.count-1)
			}
		}
	}
	topo.specs = specs
	topo.Nodes = len(specs)
	return nil
}

// resolveRoleBinary resolves one role's binary specification (expanding env
// vars, anchoring repo-relative paths, or searching PATH). When raw is empty,
// fallback is returned.
func resolveRoleBinary(roleName, raw, fallback, scenarioPath string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback, nil
	}
	expanded := strings.TrimSpace(os.ExpandEnv(trimmed))
	if expanded == "" {
		return "", fmt.Errorf("role %q binary %q expanded to empty path", roleName, raw)
	}
	if strings.ContainsRune(expanded, filepath.Separator) || strings.ContainsRune(expanded, '/') {
		p, err := filepath.Abs(anchorYAMLRelative(expanded, scenarioPath))
		if err != nil {
			return "", fmt.Errorf("role %q binary %q: %w", roleName, expanded, err)
		}
		st, err := os.Stat(p)
		if err != nil {
			return "", fmt.Errorf("role %q binary %q: %w", roleName, expanded, err)
		}
		if st.IsDir() {
			return "", fmt.Errorf("role %q binary %q is a directory", roleName, p)
		}
		return p, nil
	}
	p, err := exec.LookPath(expanded)
	if err != nil {
		return "", fmt.Errorf("role %q binary %q: %w", roleName, expanded, err)
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", fmt.Errorf("role %q binary %q: %w", roleName, expanded, err)
	}
	return abs, nil
}

// resolveAllRoleBinaries resolves every role's binary path and computes
// SHA-256 checksums keyed by role name. Returns nil maps when topology.roles
// is not used.
func (y *YAMLAdapter) resolveAllRoleBinaries(fallback string) (perNode []string, checksums map[string]string, err error) {
	topo := y.cfg.Topology
	if !topo.isRoleBased() {
		return nil, nil, nil
	}
	specs := topo.nodeSpecs()
	perNode = make([]string, len(specs))
	byRole := make(map[string]string, len(topo.Roles))
	checksums = make(map[string]string, len(topo.Roles))
	for _, r := range topo.Roles {
		resolved, rerr := resolveRoleBinary(r.Name, r.Binary, fallback, y.path)
		if rerr != nil {
			return nil, nil, rerr
		}
		byRole[r.Name] = resolved
		if resolved != "" {
			sum, serr := fileSHA256(resolved)
			if serr != nil {
				return nil, nil, fmt.Errorf("role %q binary checksum: %w", r.Name, serr)
			}
			checksums[r.Name] = sum
		}
	}
	for i, s := range specs {
		perNode[i] = byRole[s.Role]
	}
	return perNode, checksums, nil
}
