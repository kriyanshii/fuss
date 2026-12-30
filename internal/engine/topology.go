package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
	"github.com/kriyanshii/fuss/proxy"
)

// topologyNode is one peer process in a topology trial.
type topologyNode struct {
	Index            int
	ID               string
	Role             string
	Sidecar          bool
	PID              int
	Port             int
	DataDir          string
	StartTime        time.Time
	ExitStatus       *int
	Ready            bool
	StopHow          string // "SIGTERM", "SIGKILL", or empty if not stopped by us
	cmd              *exec.Cmd
	waitDone         chan struct{}
	args             []string
	env              []string
	gen              int
	pauseGen         int
	pauseTimer       *time.Timer
	dead             bool
	paused           bool
	restarting       bool
	powerCutDone     chan struct{}
	cutFailed        bool
	gracefulStopping bool // watchCmd leaves the process group alive until grace_timeout
}

// topologyLink is one directed proxy.Link from node From to node To's peer port.
type topologyLink struct {
	From        int
	To          int
	Link        *proxy.Link
	Listen      string
	Upstream    string
	StatsBefore proxy.Stats
	StatsAfter  proxy.Stats
	tagBefore   map[int]proxy.Stats // per source, snapshotted at cut
	CutTime     time.Time
	cut         bool
	cutFrom     map[int]struct{} // per_node_owned: sources cut on this inbound proxy
	Kind        string           // "client" for a client-port proxy; empty for a peer proxy
}

// unknownOwner is a connection whose socket owner was not one of the topology PIDs.
type unknownOwner struct {
	To     int
	Listen string
	Remote string
	Cut    bool
}

type isolateState struct {
	Target       string
	Direction    string
	TriggerFired bool
	CutTime      time.Time
	Done         bool   // waiter finished (fired or timed out)
	Fault        string // set when the trigger fired but no node could be cut
}

type pauseState struct {
	Target       string
	Resume       string // "end" or "never"
	TriggerFired bool
	PauseTime    time.Time
	Paused       bool // SIGSTOP was sent
	Done         bool // waiter finished (fired or timed out)
}

type nodeCrashFS interface {
	Unmount() error
	Remount() error
	Freeze()
	Unfreeze()
	Rollback(crashfs.CutOptions) crashfs.DropStats
	Close() error
}

type topologyRuntime struct {
	cutMu     sync.Mutex // serializes mount replacement and teardown
	mu        sync.Mutex
	ProxyMode string
	Nodes     []*topologyNode
	Links     []*topologyLink
	// ClientLinks are proxies in front of each node's client port when
	// client_via_proxy is set. Peer isolate does not cut them; a nemesis can.
	ClientLinks   []*topologyLink
	ClientPorts   []int
	ClientProxies []string
	// ObjectLinks are one proxy per node in front of a shared object-store
	// upstream. Peer and client isolates do not cut them.
	ObjectLinks   []*topologyLink
	ObjectProxies []string
	// PeerAddrs and NodeProxies are the addresses start scripts and ready
	// probes expand. The post-quiet recheck has to see them too.
	PeerAddrs   [][]string
	NodeProxies []string
	// NamedPorts is port_<name> for each node. The quiet recheck expands
	// ready commands with the same names the start command saw.
	NamedPorts map[string][]int
	// NodePorts is the primary listen port per node, used to populate
	// ${addr_<id>} and role client addresses during ready probes and checks.
	NodePorts []int
	// specs is the compiled per-node specification from topology.nodes or
	// topology.roles. RoleBinaries maps role name -> sha256 when roles are used.
	specs        []topologyNodeSpec
	nodeBinaries []string
	RoleBinaries map[string]string
	// peerListen and clientListen are the ports the node itself binds.
	// clientProxySnap and peerProxySnap are the proxy listeners, copied
	// while those sockets are still open.
	peerListen      []string
	clientListen    []string
	clientProxySnap []string
	peerProxySnap   []string
	proxyCaptured   bool
	Unknown         []unknownOwner
	Isolate         *isolateState
	Pause           *pauseState
	Nemesis         *nemesisRun
	log             io.Writer
	// nodeLogs are node_<id>.log, opened append-only for the life of the
	// topology so a restart keeps the earlier output.
	nodeLogs []*os.File
	AllReady bool
	Stopped  bool
	// restarts are pending kill_node restart timers. stopTopology stops them
	// under mu before it snapshots node processes, so a delayed restart cannot
	// spawn a node after teardown begins.
	restarts      []*time.Timer
	crashMounts   []nodeCrashFS
	backingDirs   []string
	triggerWG     sync.WaitGroup
	triggerCancel context.CancelFunc
	portLeases    []portLease
	procs         *procTracker
	stopOnce      sync.Once
	stopErr       error
	// corruptAtNS is the scheduled fire offset used to seed kill_node
	// corruption. Replay restores it from event details so ddmin cannot
	// change the mutation by shifting action slice indices.
	corruptAtNS   int64
	corruptAtSet  bool
	corruptGuard  *minorityStorageGuard
	diskErrors    []activeDiskError
	slowDisks     []activeSlowDisk
	corruptReads  []activeCorruptRead
	nemesisOrigin time.Time
}

type activeCorruptRead struct {
	idx       int
	gen       uint64
	timer     *time.Timer
	cancel    context.CancelFunc
	done      chan struct{}
	finishing bool
}

type activeSlowDisk struct {
	idx       int
	gen       uint64
	timer     *time.Timer
	cancel    context.CancelFunc
	done      chan struct{}
	finishing bool
}

type activeDiskError struct {
	idx       int
	gen       uint64
	timer     *time.Timer
	cancel    context.CancelFunc
	done      chan struct{}
	finishing bool
}

func (rt *topologyRuntime) trackProc(cmd *exec.Cmd) {
	if rt == nil || rt.procs == nil || cmd == nil || cmd.Process == nil {
		return
	}
	rt.procs.track(cmd)
}

func (rt *topologyRuntime) noteProcWaited(pid int) {
	if rt == nil || rt.procs == nil {
		return
	}
	rt.procs.noteWaited(pid)
}

func (rt *topologyRuntime) auditProcs() error {
	if rt == nil || rt.procs == nil {
		return nil
	}
	return rt.procs.audit()
}

func (rt *topologyRuntime) reapProcs() {
	if rt == nil || rt.procs == nil {
		return
	}
	rt.procs.reap()
}

func (rt *topologyRuntime) nodeID(i int) string {
	if rt != nil && i >= 0 && i < len(rt.specs) && rt.specs[i].ID != "" {
		return rt.specs[i].ID
	}
	return nodeName(i)
}

func (rt *topologyRuntime) nodeSpec(i int) topologyNodeSpec {
	if rt != nil && i >= 0 && i < len(rt.specs) {
		return rt.specs[i]
	}
	return topologyNodeSpec{Index: i, ID: nodeName(i)}
}

func (rt *topologyRuntime) nodeList(idx []int) string {
	if len(idx) == 0 {
		return "-"
	}
	names := make([]string, len(idx))
	for i, n := range idx {
		names[i] = rt.nodeID(n)
	}
	return strings.Join(names, ",")
}

// evidence is the topology snapshot. Nodes are never dropped from this list:
// a later membership change may append a node, and a removed node's entry
// stays so ops from before it left can still resolve.
func (rt *topologyRuntime) evidence() []TopologyNode {
	if rt == nil {
		return nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	clientProxies := rt.ClientProxies
	peerProxies := rt.NodeProxies
	if rt.proxyCaptured {
		clientProxies = rt.clientProxySnap
		peerProxies = rt.peerProxySnap
	}
	out := make([]TopologyNode, 0, len(rt.Nodes))
	for _, n := range rt.Nodes {
		if n == nil {
			continue
		}
		var exit *int
		if n.ExitStatus != nil {
			v := *n.ExitStatus
			exit = &v
		}
		peer := listenAt(rt.peerListen, n.Index)
		client := listenAt(rt.clientListen, n.Index)
		clientProxy := listenAt(clientProxies, n.Index)
		// Legacy single-port topology (no distinct client port or proxy): the node's own listen is the lookup key.
		if client == "" && clientProxy == "" {
			client = peer
		}
		id := n.ID
		if id == "" {
			id = rt.nodeID(n.Index)
		}
		node := TopologyNode{
			I:               n.Index,
			ID:              id,
			Role:            n.Role,
			Sidecar:         n.Sidecar,
			PID:             n.PID,
			Port:            n.Port,
			DataDir:         n.DataDir,
			StartTime:       n.StartTime.UTC().Format(time.RFC3339Nano),
			Ready:           n.Ready,
			Stop:            n.StopHow,
			ExitStatus:      exit,
			ClientAddr:      client,
			PeerAddr:        peer,
			ClientProxyAddr: clientProxy,
			PeerProxyAddr:   listenAt(peerProxies, n.Index),
		}
		if n.Index < len(rt.backingDirs) {
			node.BackingDir = rt.backingDirs[n.Index]
		}
		out = append(out, node)
	}
	return out
}

func trialTopologyNodes(t *BaseTrial) []TopologyNode {
	if t == nil {
		return nil
	}
	rt, _ := t.Data()["topology"].(*topologyRuntime)
	if rt == nil {
		return nil
	}
	return rt.evidence()
}

func listenAt(addrs []string, i int) string {
	if i < 0 || i >= len(addrs) {
		return ""
	}
	return addrs[i]
}

// captureProxyListeners copies proxy listen addresses while the sockets are
// still bound. Close clears Link.Addr, so this runs before those listeners
// are torn down.
func (rt *topologyRuntime) captureProxyListeners() {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.proxyCaptured {
		return
	}
	rt.proxyCaptured = true
	rt.clientProxySnap = append([]string(nil), rt.ClientProxies...)
	for _, l := range rt.ClientLinks {
		addr := liveLinkAddr(l)
		if l == nil || l.To < 0 || addr == "" {
			continue
		}
		for len(rt.clientProxySnap) <= l.To {
			rt.clientProxySnap = append(rt.clientProxySnap, "")
		}
		rt.clientProxySnap[l.To] = addr
	}
	rt.peerProxySnap = append([]string(nil), rt.NodeProxies...)
	for _, l := range rt.Links {
		if l == nil || l.From != -1 || l.Kind == "client" || l.To < 0 {
			continue
		}
		addr := liveLinkAddr(l)
		if addr == "" {
			continue
		}
		for len(rt.peerProxySnap) <= l.To {
			rt.peerProxySnap = append(rt.peerProxySnap, "")
		}
		rt.peerProxySnap[l.To] = addr
	}
}

func liveLinkAddr(l *topologyLink) string {
	if l == nil {
		return ""
	}
	if l.Link != nil {
		if addr := l.Link.Addr(); addr != nil && addr.String() != "" {
			return addr.String()
		}
	}
	return l.Listen
}

func statsMap(s proxy.Stats) map[string]any {
	m := map[string]any{
		"open":              s.Open,
		"accepted":          s.Accepted,
		"closed_by_cut":     s.ClosedByCut,
		"refused_while_cut": s.RefusedWhileCut,
	}
	if !s.LastCut.IsZero() {
		m["last_cut"] = s.LastCut.UTC().Format(time.RFC3339Nano)
	}
	if !s.LastHeal.IsZero() {
		m["last_heal"] = s.LastHeal.UTC().Format(time.RFC3339Nano)
	}
	return m
}

func (rt *topologyRuntime) isolateEvidence() map[string]any {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Isolate == nil {
		return nil
	}
	if rt.ProxyMode == "per_node_owned" {
		return rt.ownedIsolateEvidence()
	}
	links := make([]map[string]any, 0, len(rt.Links))
	cutN := 0
	total := 0
	for _, l := range rt.Links {
		if l == nil || l.Link == nil {
			continue
		}
		total++
		after := l.StatsAfter
		if l.cut {
			cutN++
			after = l.Link.Stats()
			l.StatsAfter = after
		}
		m := map[string]any{
			"from":         l.From,
			"to":           l.To,
			"listen":       l.Listen,
			"cut":          l.cut,
			"stats_before": statsMap(l.StatsBefore),
			"stats_after":  statsMap(after),
		}
		if !l.CutTime.IsZero() {
			m["cut_time"] = l.CutTime.UTC().Format(time.RFC3339Nano)
		}
		links = append(links, m)
	}
	dir := rt.Isolate.Direction
	if dir == "" {
		dir = "both"
	}
	mode := rt.ProxyMode
	if mode == "" {
		mode = "per_pair"
	}
	out := map[string]any{
		"target":        rt.Isolate.Target,
		"trigger_fired": rt.Isolate.TriggerFired,
		"proxy_mode":    mode,
		"direction":     dir,
		"links_cut":     cutN,
		"links_total":   total,
		"links":         links,
	}
	if !rt.Isolate.CutTime.IsZero() {
		out["cut_time"] = rt.Isolate.CutTime.UTC().Format(time.RFC3339Nano)
	}
	return out
}

// ownedIsolateEvidence reports directed pairs, not the shared inbound proxies.
// Caller holds rt.mu.
func (rt *topologyRuntime) ownedIsolateEvidence() map[string]any {
	n := len(rt.Nodes)
	byTo := make(map[int]*topologyLink, len(rt.Links))
	for _, l := range rt.Links {
		if l == nil || l.Link == nil {
			continue
		}
		byTo[l.To] = l
	}
	clusterN := 0
	for i := 0; i < n; i++ {
		if !rt.nodeSpec(i).Sidecar {
			clusterN++
		}
	}
	total := clusterN * (clusterN - 1)
	if total < 0 {
		total = 0
	}
	links := make([]map[string]any, 0, total)
	cutN := 0
	for from := 0; from < n; from++ {
		if rt.nodeSpec(from).Sidecar {
			continue
		}
		for to := 0; to < n; to++ {
			if from == to || rt.nodeSpec(to).Sidecar {
				continue
			}
			phys := byTo[to]
			cut := false
			listen := ""
			var before, after proxy.Stats
			var cutTime time.Time
			if phys != nil {
				listen = phys.Listen
				if phys.tagBefore != nil {
					before = phys.tagBefore[from]
				}
				if phys.cut {
					cut = true
				}
				if _, ok := phys.cutFrom[from]; ok {
					cut = true
				}
				if phys.cut || len(phys.cutFrom) > 0 {
					after = phys.Link.TagStats(from)
				} else {
					after = before
				}
				if cut {
					cutTime = phys.CutTime
					cutN++
				}
			}
			m := map[string]any{
				"from":         from,
				"to":           to,
				"listen":       listen,
				"cut":          cut,
				"stats_before": statsMap(before),
				"stats_after":  statsMap(after),
			}
			if !cutTime.IsZero() {
				m["cut_time"] = cutTime.UTC().Format(time.RFC3339Nano)
			}
			links = append(links, m)
		}
	}
	dir := rt.Isolate.Direction
	if dir == "" {
		dir = "both"
	}
	unk := make([]map[string]any, 0, len(rt.Unknown))
	for _, u := range rt.Unknown {
		unk = append(unk, map[string]any{
			"to":     u.To,
			"listen": u.Listen,
			"remote": u.Remote,
			"cut":    u.Cut,
		})
	}
	out := map[string]any{
		"target":         rt.Isolate.Target,
		"trigger_fired":  rt.Isolate.TriggerFired,
		"proxy_mode":     "per_node_owned",
		"direction":      dir,
		"links_cut":      cutN,
		"links_total":    total,
		"links":          links,
		"unknown_owners": unk,
	}
	if !rt.Isolate.CutTime.IsZero() {
		out["cut_time"] = rt.Isolate.CutTime.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func (rt *topologyRuntime) pauseEvidence() map[string]any {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Pause == nil {
		return nil
	}
	out := map[string]any{
		"target":        rt.Pause.Target,
		"resume":        rt.Pause.Resume,
		"trigger_fired": rt.Pause.TriggerFired,
		"paused":        rt.Pause.Paused,
	}
	if !rt.Pause.PauseTime.IsZero() {
		out["pause_time"] = rt.Pause.PauseTime.UTC().Format(time.RFC3339Nano)
	}
	return out
}

func (rt *topologyRuntime) cutObserved() bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	for _, l := range rt.Links {
		if l == nil || l.Link == nil || (!l.cut && len(l.cutFrom) == 0) {
			continue
		}
		st := l.Link.Stats()
		l.StatsAfter = st
		if st.ClosedByCut > l.StatsBefore.ClosedByCut || st.RefusedWhileCut > l.StatsBefore.RefusedWhileCut {
			return true
		}
	}
	return false
}

func portRangesOverlap(a, b, n int) bool {
	return portSpansOverlap(a, n, b, n)
}

func portSpansOverlap(aStart, aCount, bStart, bCount int) bool {
	if aCount <= 0 || bCount <= 0 {
		return false
	}
	aEnd := aStart + aCount - 1
	bEnd := bStart + bCount - 1
	return aStart <= bEnd && bStart <= aEnd
}

// Reserve proxy ports until teardown finishes. The listener is bound directly
// inside [20000, 32767] and handed to proxy.Link without a close/rebind gap.
func (rt *topologyRuntime) startProxy(upstream string) (*proxy.Link, error) {
	lease, ln, err := freePort()
	if err != nil {
		return nil, err
	}
	link, err := proxy.New(ln.Addr().String(), upstream)
	if err == nil {
		err = link.StartListener(ln)
	}
	if err != nil {
		_ = ln.Close()
		lease.release()
		return nil, err
	}
	rt.portLeases = append(rt.portLeases, lease)
	return link, nil
}

func closeListeners(lns []net.Listener) {
	for _, ln := range lns {
		if ln != nil {
			_ = ln.Close()
		}
	}
}

func validPortName(name string) bool {
	if name == "" || name == "port" {
		return false
	}
	for i, r := range name {
		switch {
		case r >= 'a' && r <= 'z':
		case i > 0 && (r == '_' || (r >= '0' && r <= '9')):
		default:
			return false
		}
	}
	return true
}

func (y *YAMLAdapter) reserveFixedTopologyPorts() ([]portLease, error) {
	topo := y.cfg.Topology
	var ports []int
	if !topo.isRoleBased() {
		if topo.Ports.Base != 0 {
			for i := range topo.Nodes * (len(topo.Ports.Names) + 1) {
				ports = append(ports, topo.Ports.Base+i)
			}
		}
		if topo.hasClientPorts() && topo.Ports.clientBase() > 0 {
			for i := range topo.Nodes {
				ports = append(ports, topo.Ports.clientBase()+i)
			}
		}
	} else {
		for _, r := range topo.Roles {
			count := 1
			if r.Count != nil {
				count = *r.Count
			}
			if r.Ports.Base > 0 {
				for i := range count * (len(r.Ports.Names) + 1) {
					ports = append(ports, r.Ports.Base+i)
				}
			}
			clientViaProxy := r.ClientViaProxy || (!r.Sidecar && topo.ClientViaProxy)
			if (clientViaProxy || r.Ports.hasClientBase()) && r.Ports.clientBase() > 0 {
				for i := range count {
					ports = append(ports, r.Ports.clientBase()+i)
				}
			}
		}
	}
	return defaultPortAllocator.reserveFixed(ports)
}

func (y *YAMLAdapter) allocateNodePorts(n int) ([]int, map[string][]int, []net.Listener, []portLease, error) {
	specs := y.cfg.Topology.nodeSpecs()
	if len(specs) != n {
		specs = make([]topologyNodeSpec, n)
		for i := range n {
			specs[i] = topologyNodeSpec{
				Index:     i,
				ID:        nodeName(i),
				RoleIndex: i,
				RoleCount: n,
				Ports:     y.cfg.Topology.Ports,
			}
		}
	}
	named := map[string][]int{}
	for _, spec := range specs {
		seen := map[string]bool{}
		for _, name := range spec.Ports.Names {
			if !validPortName(name) {
				return nil, nil, nil, nil, fmt.Errorf("topology.ports.names: invalid name %q", name)
			}
			if seen[name] {
				return nil, nil, nil, nil, fmt.Errorf("topology.ports.names: duplicate %q", name)
			}
			seen[name] = true
			if _, ok := named[name]; !ok {
				named[name] = make([]int, n)
			}
		}
	}
	legacy := make([]int, n)
	var held []net.Listener
	var leases []portLease
	cleanupHeld := func() {
		closeListeners(held)
		releasePortLeases(leases)
	}
	for i, spec := range specs {
		p, ln, lease, err := onePortForSpec(spec, 0)
		if err != nil {
			cleanupHeld()
			return nil, nil, nil, nil, err
		}
		if ln != nil {
			held = append(held, ln)
			leases = append(leases, lease)
		}
		legacy[i] = p
		for slot, name := range spec.Ports.Names {
			p, ln, lease, err := onePortForSpec(spec, slot+1)
			if err != nil {
				cleanupHeld()
				return nil, nil, nil, nil, err
			}
			if ln != nil {
				held = append(held, ln)
				leases = append(leases, lease)
			}
			named[name][i] = p
		}
	}
	return legacy, named, held, leases, nil
}

func onePortForSpec(spec topologyNodeSpec, slot int) (int, net.Listener, portLease, error) {
	base := spec.Ports.Base
	if base == 0 {
		lease, ln, err := freePort()
		if err != nil {
			return 0, nil, portLease{}, fmt.Errorf("topology: free port: %w", err)
		}
		return lease.port, ln, lease, nil
	}
	count := spec.RoleCount
	if count <= 0 {
		count = 1
	}
	return base + count*slot + spec.RoleIndex, nil, portLease{}, nil
}

func setNodePortVars(vars map[string]string, port int, named map[string][]int, i int) {
	vars["port"] = strconv.Itoa(port)
	for name, row := range named {
		if i < 0 || i >= len(row) || row[i] <= 0 {
			continue
		}
		p := strconv.Itoa(row[i])
		vars["port_"+name] = p
		vars["addr_"+name] = "127.0.0.1:" + p
	}
	for name, row := range named {
		for node, port := range row {
			if port <= 0 {
				continue
			}
			key := "port_" + name + "_" + strconv.Itoa(node)
			// An explicitly named port takes precedence over an indexed alias.
			if _, exists := vars[key]; !exists {
				vars[key] = strconv.Itoa(port)
			}
		}
	}
}

func peerUpstreamPort(portName string, legacy []int, named map[string][]int, j int) int {
	if row, ok := named[portName]; ok && j >= 0 && j < len(row) && row[j] > 0 {
		return row[j]
	}
	return legacy[j]
}

func (y *YAMLAdapter) startTopology(t *BaseTrial, log *os.File) (holdCmd *exec.Cmd, startErr error) {
	ctx := t.Context()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	topo := y.cfg.Topology
	specs := topo.nodeSpecs()
	if !topo.isRoleBased() && len(topo.Start) == 0 {
		return nil, fmt.Errorf("topology.start is required when topology.nodes > 0")
	}
	n := len(specs)
	if n == 0 {
		return nil, fmt.Errorf("topology has no nodes")
	}
	nodeBins, roleSums, err := y.resolveAllRoleBinaries(t.BinaryPath())
	if err != nil {
		return nil, err
	}
	fixedLeases, err := y.reserveFixedTopologyPorts()
	if err != nil {
		return nil, err
	}
	ports, namedPorts, heldListeners, dynamicLeases, err := y.allocateNodePorts(n)
	if err != nil {
		releasePortLeases(fixedLeases)
		return nil, err
	}
	releaseHeldPorts := func() {
		closeListeners(heldListeners)
		heldListeners = nil
	}
	defer releaseHeldPorts()

	rt := &topologyRuntime{
		portLeases:   append(fixedLeases, dynamicLeases...),
		procs:        newProcTracker(),
		Nodes:        make([]*topologyNode, n),
		ProxyMode:    topo.ProxyMode,
		log:          log,
		NamedPorts:   namedPorts,
		NodePorts:    append([]int(nil), ports...),
		specs:        specs,
		nodeBinaries: nodeBins,
		RoleBinaries: roleSums,
	}
	t.Data()["topology"] = rt
	var backingRoot string
	var mountDirs []string
	defer func() {
		if holdCmd == nil {
			releaseHeldPorts()
			stopErr := y.stopTopology(rt)
			if stopErr == nil {
				for _, dir := range mountDirs {
					if dir != "" {
						_ = os.Remove(dir)
					}
				}
				if backingRoot != "" {
					stopErr = os.RemoveAll(backingRoot)
				}
			}
			startErr = errors.Join(startErr, stopErr)
		}
	}()
	if log != nil {
		rt.nodeLogs = make([]*os.File, n)
		logDir := filepath.Dir(log.Name())
		for i := 0; i < n; i++ {
			f, openErr := os.OpenFile(filepath.Join(logDir, specs[i].ID+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
			if openErr != nil {
				return nil, fmt.Errorf("topology node %s log: %w", specs[i].ID, openErr)
			}
			rt.nodeLogs[i] = f
		}
	}
	dataDirs := make([]string, n)
	for i := range dataDirs {
		base := y.vars(t, "")
		base["i"] = strconv.Itoa(i)
		base["id"] = specs[i].ID
		base["role"] = specs[i].Role
		template := specs[i].DataDir
		if template == "" {
			if topo.isRoleBased() {
				template = "${dir}/${id}"
			} else {
				template = "${dir}/node${i}"
			}
		}
		dataDirs[i] = filepath.Clean(expandTemplates(template, base))
	}
	if topo.CrashFS {
		backingRoot, err = os.MkdirTemp(t.Dir(), ".crashfs-")
		if err != nil {
			return nil, err
		}
		mountDirs = make([]string, n)
		rt.crashMounts = make([]nodeCrashFS, n)
		rt.backingDirs = make([]string, n)
		for i, dir := range dataDirs {
			if specs[i].Sidecar {
				continue
			}
			if err := makeTopologyMountDir(t.Dir(), dir); err != nil {
				return nil, fmt.Errorf("topology node %s crashfs mount directory: %w", specs[i].ID, err)
			}
			mountDirs[i] = dir
		}
		for i, dir := range mountDirs {
			if dir == "" {
				continue
			}
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			backing := filepath.Join(backingRoot, strconv.Itoa(i))
			if err := os.Mkdir(backing, 0o755); err != nil {
				return nil, err
			}
			ioMode := crashfs.IOMode(topo.CrashFSIOMode)
			mount, err := crashfs.MountWithOptions(backing, dir, crashfs.MountOptions{IOMode: ioMode})
			if err != nil {
				return nil, fmt.Errorf("topology node %s: %w", specs[i].ID, err)
			}
			rt.crashMounts[i] = &topologyMount{FS: mount, backing: backing, path: dir, ioMode: ioMode}
			rt.backingDirs[i] = backing
		}
	}
	peerAddrs := make([][]string, n) // peerAddrs[i][j] = addr node i uses to reach j
	var nodeProxies []string         // per_node: inbound proxy listen for node k
	var clientPorts []int
	var clientProxies []string
	if topo.peerProxiesEnabled() {
		for i := 0; i < n; i++ {
			peerAddrs[i] = make([]string, n)
		}
		switch topo.ProxyMode {
		case "per_node", "per_node_owned":
			nodeProxies = make([]string, n)
			for j := 0; j < n; j++ {
				if specs[j].Sidecar {
					continue
				}
				upstream := "127.0.0.1:" + strconv.Itoa(peerUpstreamPort(topo.Peers.PortName, ports, namedPorts, j))
				link, err := rt.startProxy(upstream)
				if err != nil {
					return nil, fmt.Errorf("topology proxy node %s: %w", specs[j].ID, err)
				}
				addr := link.Addr().String()
				// From=-1: shared inbound proxy; every peer dials this listen addr.
				rt.Links = append(rt.Links, &topologyLink{From: -1, To: j, Link: link, Listen: addr, Upstream: upstream})
				nodeProxies[j] = addr
			}
			for i := 0; i < n; i++ {
				if specs[i].Sidecar {
					continue
				}
				for j := 0; j < n; j++ {
					if i == j || specs[j].Sidecar {
						continue
					}
					peerAddrs[i][j] = nodeProxies[j]
				}
			}
		default: // per_pair
			for i := 0; i < n; i++ {
				if specs[i].Sidecar {
					continue
				}
				for j := 0; j < n; j++ {
					if i == j || specs[j].Sidecar {
						continue
					}
					upstream := "127.0.0.1:" + strconv.Itoa(peerUpstreamPort(topo.Peers.PortName, ports, namedPorts, j))
					link, err := rt.startProxy(upstream)
					if err != nil {
						return nil, fmt.Errorf("topology proxy %s->%s: %w", specs[i].ID, specs[j].ID, err)
					}
					addr := link.Addr().String()
					tl := &topologyLink{From: i, To: j, Link: link, Listen: addr, Upstream: upstream}
					rt.Links = append(rt.Links, tl)
					peerAddrs[i][j] = addr
				}
			}
		}
	}
	anyClient := false
	anyClientProxy := false
	for _, spec := range specs {
		if spec.hasClientPorts() {
			anyClient = true
		}
		if spec.ClientViaProxy && !spec.Sidecar {
			anyClientProxy = true
		}
	}
	if anyClient {
		clientPorts = make([]int, n)
		if anyClientProxy {
			clientProxies = make([]string, n)
		}
		for i, spec := range specs {
			if !spec.hasClientPorts() {
				continue
			}
			clientBase := spec.Ports.clientBase()
			p := clientBase + spec.RoleIndex
			if clientBase == 0 {
				lease, ln, err := freePort()
				if err != nil {
					return nil, fmt.Errorf("topology: free client port: %w", err)
				}
				heldListeners = append(heldListeners, ln)
				rt.portLeases = append(rt.portLeases, lease)
				p = lease.port
			}
			clientPorts[i] = p
			if spec.ClientViaProxy && !spec.Sidecar {
				upstream := "127.0.0.1:" + strconv.Itoa(p)
				link, err := rt.startProxy(upstream)
				if err != nil {
					return nil, fmt.Errorf("topology client proxy %s: %w", spec.ID, err)
				}
				tl := &topologyLink{From: -1, To: i, Kind: "client", Link: link}
				rt.ClientLinks = append(rt.ClientLinks, tl)
				tl.Listen = link.Addr().String()
				clientProxies[i] = tl.Listen
			}
		}
		rt.ClientPorts = clientPorts
		rt.ClientProxies = clientProxies
	}
	var objectProxies []string
	if up := strings.TrimSpace(topo.ObjectStore.Upstream); up != "" {
		objectProxies = make([]string, n)
		for i := 0; i < n; i++ {
			if specs[i].Sidecar {
				continue
			}
			link, err := rt.startProxy(up)
			if err != nil {
				return nil, fmt.Errorf("topology object store proxy %s: %w", specs[i].ID, err)
			}
			tl := &topologyLink{From: -1, To: i, Kind: "object_store", Link: link, Upstream: up}
			tl.Listen = link.Addr().String()
			rt.ObjectLinks = append(rt.ObjectLinks, tl)
			objectProxies[i] = tl.Listen
		}
		rt.ObjectProxies = objectProxies
	}
	rt.PeerAddrs = peerAddrs
	rt.NodeProxies = nodeProxies
	rt.peerListen = make([]string, n)
	for j := 0; j < n; j++ {
		p := peerUpstreamPort(topo.Peers.PortName, ports, namedPorts, j)
		if p > 0 {
			rt.peerListen[j] = net.JoinHostPort("127.0.0.1", strconv.Itoa(p))
		}
	}
	if len(clientPorts) > 0 {
		rt.clientListen = make([]string, len(clientPorts))
		for i, p := range clientPorts {
			if p > 0 {
				rt.clientListen[i] = net.JoinHostPort("127.0.0.1", strconv.Itoa(p))
			}
		}
	}
	// Release probe listeners right before spawning nodes, now that every
	// proxy listener has bound its own port.
	releaseHeldPorts()

	var mu sync.Mutex
	startGroup := func(indices []int) error {
		var wg sync.WaitGroup
		errs := make([]error, len(indices))
		for pos, i := range indices {
			wg.Add(1)
			go func(pos, i int) {
				defer wg.Done()
				if err := ctx.Err(); err != nil {
					errs[pos] = err
					return
				}
				spec := specs[i]
				dataDir := dataDirs[i]
				if !topo.CrashFS || spec.Sidecar {
					if err := os.MkdirAll(dataDir, 0o755); err != nil {
						errs[pos] = err
						return
					}
				}
				vars := y.buildNodeVars(t, rt, i, dataDir, ports[i], ports, namedPorts, peerAddrs, nodeProxies, clientPorts, clientProxies, objectProxies)
				args := y.anchorArgv(y.expandSlice(spec.Start, vars))
				if len(args) == 0 {
					errs[pos] = fmt.Errorf("topology.start expanded empty for node %s", spec.ID)
					return
				}
				cmd := exec.Command(args[0], args[1:]...)
				cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
				if w := rt.nodeWriter(i); w != nil {
					cmd.Stdout = w
					cmd.Stderr = w
				}
				y.applyEnvWithExtra(cmd, vars, spec.Env)
				startTime := time.Now()
				if err := cmd.Start(); err != nil {
					errs[pos] = fmt.Errorf("topology node %s: %w", spec.ID, err)
					return
				}
				trackProc(cmd)
				rt.trackProc(cmd)
				done := make(chan struct{})
				node := &topologyNode{
					Index:     i,
					ID:        spec.ID,
					Role:      spec.Role,
					Sidecar:   spec.Sidecar,
					PID:       cmd.Process.Pid,
					Port:      ports[i],
					DataDir:   dataDir,
					StartTime: startTime,
					cmd:       cmd,
					waitDone:  done,
					args:      append([]string(nil), args...),
					env:       append([]string(nil), cmd.Env...),
				}
				go y.watchCmd(rt, node, cmd, done, node.PID)
				mu.Lock()
				rt.Nodes[i] = node
				mu.Unlock()
			}(pos, i)
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				return err
			}
		}
		return nil
	}

	waitGroupReady := func(indices []int) (bool, error) {
		groupReady := true
		var firstErr error
		var readyWG sync.WaitGroup
		defaultTimeout := parseYAMLDuration(topo.Ready.Timeout, 5*time.Second)
		for _, i := range indices {
			readyWG.Add(1)
			go func(i int) {
				defer readyWG.Done()
				spec := specs[i]
				node := rt.Nodes[i]
				vars := y.buildNodeVars(t, rt, i, node.DataDir, node.Port, ports, namedPorts, peerAddrs, nodeProxies, clientPorts, clientProxies, objectProxies)
				to := parseYAMLDuration(spec.Ready.Timeout, defaultTimeout)
				if err := y.waitTopologyReadyFor(ctx, node, spec.Ready, spec.Env, vars, to); err != nil {
					mu.Lock()
					groupReady = false
					if firstErr == nil {
						firstErr = err
					}
					mu.Unlock()
					return
				}
				mu.Lock()
				node.Ready = true
				mu.Unlock()
			}(i)
		}
		readyWG.Wait()
		return groupReady, firstErr
	}

	// Sidecars start and must pass ready before any cluster role launches.
	if sidecars := topo.sidecarIndices(); len(sidecars) > 0 {
		if err := startGroup(sidecars); err != nil {
			return nil, err
		}
		ok, readyErr := waitGroupReady(sidecars)
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("topology sidecar failed ready check: %w", readyErr)
		}
	}

	clusters := topo.clusterIndices()
	if err := startGroup(clusters); err != nil {
		return nil, err
	}
	if topo.ProxyMode == "per_node_owned" {
		for _, l := range rt.Links {
			if l == nil || l.Link == nil {
				continue
			}
			l.Link.SetTagger(y.ownedTagger(rt, l.To, l.Listen))
		}
	}

	allReady, _ := waitGroupReady(clusters)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rt.AllReady = allReady
	// Set before the trigger watchers start. They read this map, and a later
	// write would race with that read.
	t.Data()["topology_hold"] = true

	hold := exec.Command("sleep", "3600")
	hold.Stdout = log
	hold.Stderr = log
	if err := hold.Start(); err != nil {
		return nil, err
	}
	triggerCtx, triggerCancel := context.WithCancel(ctx)
	rt.triggerCancel = triggerCancel
	if y.cfg.Fault.Isolate.active() {
		rt.Isolate = &isolateState{
			Target:    y.cfg.Fault.Isolate.Node,
			Direction: y.cfg.Fault.Isolate.direction(),
		}
		rt.triggerWG.Go(func() { y.watchIsolate(triggerCtx, t, rt) })
	}
	if y.cfg.Fault.Pause.active() {
		rt.Pause = &pauseState{
			Target: y.cfg.Fault.Pause.Node,
			Resume: y.cfg.Fault.Pause.resume(),
		}
		rt.triggerWG.Go(func() { y.watchPause(triggerCtx, t, rt) })
	}
	// The hold is fuss's sleep, not a target node. Calibration (-kill=false)
	// stops it after the schedule so the trial can reach its checks.
	return hold, nil
}

func (y *YAMLAdapter) buildNodeVars(t *BaseTrial, rt *topologyRuntime, i int, dataDir string, port int, nodePorts []int, named map[string][]int, peerAddrs [][]string, nodeProxies []string, clientPorts []int, clientProxies []string, objectProxies []string) map[string]string {
	spec := y.cfg.Topology.specAt(i)
	vars := y.vars(t, "")
	vars["i"] = strconv.Itoa(i)
	vars["id"] = spec.ID
	vars["role"] = spec.Role
	vars["data_dir"] = dataDir
	if rt != nil && i >= 0 && i < len(rt.nodeBinaries) && rt.nodeBinaries[i] != "" {
		vars["binary"] = rt.nodeBinaries[i]
	}
	specs := y.cfg.Topology.nodeSpecs()
	for j, sj := range specs {
		if j < len(nodePorts) && nodePorts[j] > 0 {
			vars["addr_"+sj.ID] = "127.0.0.1:" + strconv.Itoa(nodePorts[j])
		}
	}
	setNodePortVars(vars, port, named, i)
	y.addPeerVars(vars, peerAddrs, nodeProxies, i)
	y.addClientVars(vars, clientPorts, clientProxies, i)
	if y.cfg.Topology.isRoleBased() {
		var clusterClientAddrs []string
		for j, sj := range specs {
			caddr := ""
			if j < len(clientProxies) && clientProxies[j] != "" {
				caddr = clientProxies[j]
			} else if j < len(clientPorts) && clientPorts[j] > 0 {
				caddr = "127.0.0.1:" + strconv.Itoa(clientPorts[j])
			} else if j < len(nodePorts) && nodePorts[j] > 0 {
				caddr = "127.0.0.1:" + strconv.Itoa(nodePorts[j])
			}
			if caddr != "" {
				vars["client_addr_"+sj.ID] = caddr
				if !sj.Sidecar {
					clusterClientAddrs = append(clusterClientAddrs, caddr)
				}
			}
		}
		vars["client_addrs"] = strings.Join(clusterClientAddrs, ",")
	}
	y.addObjectStoreVars(vars, objectProxies, i)
	return vars
}

func (y *YAMLAdapter) addPeerVars(vars map[string]string, peerAddrs [][]string, nodeProxies []string, i int) {
	if len(peerAddrs) == 0 || i < 0 || i >= len(peerAddrs) {
		return
	}
	specs := y.cfg.Topology.nodeSpecs()
	var peers []string
	for j, addr := range peerAddrs[i] {
		key := "peer_addr_" + strconv.Itoa(j)
		vars[key] = addr
		if addr != "" {
			peers = append(peers, addr)
			if j < len(specs) && specs[j].ID != "" {
				vars["peer_proxy_to_"+specs[j].ID] = addr
				if y.cfg.Topology.isRoleBased() {
					vars["peer_addr_"+specs[j].ID] = addr
				}
			}
		}
	}
	vars["peers"] = strings.Join(peers, ",")
	if len(nodeProxies) > 0 {
		for k, addr := range nodeProxies {
			vars["node_proxy_addr_"+strconv.Itoa(k)] = addr
		}
		vars["peers_via_proxy"] = vars["peers"]
	}
}

// addClientVars exposes the real client listen port and the addresses clients dial.
// client_port is what the node binds. client_addr_j and client_addrs point at the
// client proxies when client_via_proxy is set, or directly at 127.0.0.1:<client_port>
// when client_base is configured without client_via_proxy. client_proxy is set only
// when client_via_proxy is enabled.
func (y *YAMLAdapter) addClientVars(vars map[string]string, ports []int, proxies []string, i int) {
	if i < 0 || i >= len(ports) {
		return
	}
	if ports[i] > 0 {
		vars["client_port"] = strconv.Itoa(ports[i])
	}
	specs := y.cfg.Topology.nodeSpecs()
	addrs := make([]string, 0, len(ports))
	for j, port := range ports {
		addr := ""
		if j < len(proxies) && proxies[j] != "" {
			addr = proxies[j]
		} else if port > 0 {
			addr = "127.0.0.1:" + strconv.Itoa(port)
		}
		if addr == "" {
			continue
		}
		vars["client_addr_"+strconv.Itoa(j)] = addr
		if j >= len(specs) || !specs[j].Sidecar {
			addrs = append(addrs, addr)
		}
	}
	if i < len(proxies) && proxies[i] != "" {
		vars["client_proxy"] = proxies[i]
	}
	vars["client_addrs"] = strings.Join(addrs, ",")
}

// addObjectStoreVars exposes each node's proxy in front of the shared upstream.
// object_store_addr is host:port. object_store_url is that address with http://.
func (y *YAMLAdapter) addObjectStoreVars(vars map[string]string, proxies []string, i int) {
	if i < 0 || i >= len(proxies) {
		return
	}
	for j, addr := range proxies {
		vars["object_store_addr_"+strconv.Itoa(j)] = addr
		if addr != "" {
			vars["object_store_url_"+strconv.Itoa(j)] = "http://" + addr
		}
	}
	vars["object_store_addr"] = proxies[i]
	if proxies[i] != "" {
		vars["object_store_url"] = "http://" + proxies[i]
	}
}
func (y *YAMLAdapter) waitTopologyReady(ctx context.Context, node *topologyNode, vars map[string]string, timeout time.Duration) error {
	return y.waitTopologyReadyFor(ctx, node, y.cfg.Topology.Ready, nil, vars, timeout)
}

func (y *YAMLAdapter) waitTopologyReadyFor(ctx context.Context, node *topologyNode, ready yamlTopoReady, roleEnv map[string]string, vars map[string]string, timeout time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	label := node.ID
	if label == "" {
		label = strconv.Itoa(node.Index)
	}
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(0)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-node.waitDone:
			return fmt.Errorf("topology node %s exited before ready", label)
		default:
		}
		if ok, _, _ := y.topologyReadyProbeFor(ctx, ready, roleEnv, vars, deadline); ok {
			return nil
		}
		timer.Reset(10 * time.Millisecond)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-node.waitDone:
			return fmt.Errorf("topology node %s exited before ready", label)
		case <-timer.C:
		}
	}
	return fmt.Errorf("topology node %s not ready in %v", label, timeout)
}

func (y *YAMLAdapter) topologyReadyOnce(ctx context.Context, vars map[string]string, deadline time.Time) bool {
	ok, _, _ := y.topologyReadyProbe(ctx, vars, deadline)
	return ok
}

func (y *YAMLAdapter) topologyReadyProbe(ctx context.Context, vars map[string]string, deadline time.Time) (bool, string, bool) {
	return y.topologyReadyProbeFor(ctx, y.cfg.Topology.Ready, nil, vars, deadline)
}

func (y *YAMLAdapter) topologyReadyProbeFor(ctx context.Context, r yamlTopoReady, roleEnv map[string]string, vars map[string]string, deadline time.Time) (bool, string, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err.Error(), false
	}
	if r.File != "" {
		p := expandTemplates(r.File, vars)
		b, err := os.ReadFile(p)
		if err != nil {
			return false, err.Error(), false
		}
		if r.Contains == "" {
			return true, "", false
		}
		want := expandTemplates(r.Contains, vars)
		if strings.Contains(string(b), want) {
			return true, "", false
		}
		return false, fmt.Sprintf("ready file %s missing %q", p, want), false
	}
	if len(r.Command) > 0 {
		args := y.anchorArgv(y.expandSlice(r.Command, vars))
		cmdCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		cmd := y.trialCommand(cmdCtx, args[0], args[1:]...)
		y.applyEnvWithExtra(cmd, vars, roleEnv)
		if y.allNodesReadyEnabled() || y.cfg.Topology.isRoleBased() {
			nodeID := vars["id"]
			if nodeID == "" && vars["i"] != "" {
				nodeID = "node_" + vars["i"]
			}
			if nodeID != "" {
				baseEnv := cmd.Env
				if baseEnv == nil {
					baseEnv = os.Environ()
				}
				cmd.Env = withEnvVar(baseEnv, "FUSS_NODE_ID", nodeID)
			}
		}
		var out bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &out
		if err := cmd.Start(); err != nil {
			timedOut := cmdCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil
			return false, err.Error(), timedOut
		}
		if err := waitTrialCommand(cmd); err != nil {
			timedOut := cmdCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil
			detail := err.Error()
			if tail := compactProbeOutput(out.String()); tail != "" {
				detail += ": " + tail
			}
			return false, detail, timedOut
		}
		if r.Contains == "" {
			if r.fromSeq || out.Len() > 0 {
				return true, "", false
			}
			return false, "empty probe output", false
		}
		want := expandTemplates(r.Contains, vars)
		if strings.Contains(out.String(), want) {
			return true, "", false
		}
		detail := fmt.Sprintf("probe output missing %q", want)
		if tail := compactProbeOutput(out.String()); tail != "" {
			detail += " (got: " + tail + ")"
		}
		return false, detail, false
	}
	// No ready check configured: treat as ready once started.
	return true, "", false
}

func compactProbeOutput(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 160 {
		s = s[:160] + "..."
	}
	return s
}

// topologyStop is a node's process as published before teardown. Later
// restarts see Stopped and do not replace these fields.
type topologyStop struct {
	n        *topologyNode
	cmd      *exec.Cmd
	waitDone chan struct{}
	skipTerm bool
}

func (y *YAMLAdapter) stopTopology(rt *topologyRuntime) error {
	if rt == nil {
		return nil
	}
	rt.stopOnce.Do(func() { rt.stopErr = y.teardownTopology(rt) })
	return rt.stopErr
}

func (y *YAMLAdapter) teardownTopology(rt *topologyRuntime) error {
	defer func() {
		releasePortLeases(rt.portLeases)
		rt.portLeases = nil
	}()
	rt.captureProxyListeners()
	if rt.triggerCancel != nil {
		rt.triggerCancel()
		rt.triggerWG.Wait()
	}
	y.clearDiskErrors(rt)
	y.clearSlowDisks(rt)
	y.clearCorruptReads(rt)
	rt.cutMu.Lock()
	defer rt.cutMu.Unlock()
	rt.mu.Lock()
	rt.Stopped = true
	healWaits := rt.pendingHealWaitsLocked()
	for _, timer := range rt.restarts {
		if timer != nil {
			timer.Stop()
		}
	}
	rt.restarts = nil
	nodes := append([]*topologyNode(nil), rt.Nodes...)
	for _, n := range nodes {
		if n != nil {
			n.finishPowerCut()
		}
	}
	links := append([]*topologyLink(nil), rt.Links...)
	links = append(links, rt.ClientLinks...)
	links = append(links, rt.ObjectLinks...)
	for _, n := range nodes {
		if n == nil {
			continue
		}
		if n.pauseTimer != nil {
			n.pauseTimer.Stop()
			n.pauseTimer = nil
		}
		if n.paused {
			n.paused = false
			n.pauseGen++
			if !n.dead && n.cmd != nil && n.cmd.Process != nil {
				_ = signalTopologyCmd(n.cmd, syscall.SIGCONT)
			}
		}
	}
	pausedIdx := -1
	resume := "end"
	paused := false
	if rt.Pause != nil && rt.Pause.Paused {
		paused = true
		resume = rt.Pause.Resume
		if idx, err := y.resolveIsolateTarget(rt.Pause.Target); err == nil {
			pausedIdx = idx
		}
	}
	snaps := make([]topologyStop, len(nodes))
	for i, n := range nodes {
		if n == nil {
			continue
		}
		snaps[i] = topologyStop{n: n, cmd: n.cmd, waitDone: n.waitDone}
		if paused && resume == "never" && i == pausedIdx {
			snaps[i].skipTerm = true
		}
	}
	var endCont *exec.Cmd
	if paused && resume == "end" && pausedIdx >= 0 && pausedIdx < len(snaps) {
		endCont = snaps[pausedIdx].cmd
	}
	rt.mu.Unlock()

	for _, l := range links {
		if l != nil && l.Link != nil {
			_ = l.Link.Close()
		}
	}

	// A SIGSTOP'd process ignores SIGTERM until continued. resume:end sends
	// SIGCONT first; resume:never leaves it stopped and relies on SIGKILL.
	if endCont != nil && endCont.Process != nil {
		_ = signalTopologyCmd(endCont, syscall.SIGCONT)
	}

	defaultGrace := parseYAMLDuration(y.cfg.Topology.StopGrace, 2*time.Second)
	stopBatch := func(batch []topologyStop) {
		if len(batch) == 0 {
			return
		}
		deadlines := make([]time.Time, len(batch))
		now := time.Now()
		for i, snap := range batch {
			if snap.cmd == nil || snap.cmd.Process == nil {
				continue
			}
			grace := defaultGrace
			if snap.n != nil {
				if spec := rt.nodeSpec(snap.n.Index); strings.TrimSpace(spec.StopGrace) != "" {
					grace = parseYAMLDuration(spec.StopGrace, defaultGrace)
				}
			}
			deadlines[i] = now.Add(grace)
			select {
			case <-snap.waitDone:
				continue
			default:
			}
			if snap.skipTerm {
				_ = signalTopologyCmd(snap.cmd, syscall.SIGKILL)
				rt.mu.Lock()
				snap.n.StopHow = "SIGKILL"
				rt.mu.Unlock()
			} else {
				_ = signalTopologyCmd(snap.cmd, syscall.SIGTERM)
			}
		}
		for i, snap := range batch {
			if snap.n == nil || snap.waitDone == nil {
				continue
			}
			remaining := time.Until(deadlines[i])
			if remaining < 0 {
				remaining = 0
			}
			select {
			case <-snap.waitDone:
				rt.mu.Lock()
				if snap.n.StopHow == "" {
					snap.n.StopHow = "SIGTERM"
				}
				rt.mu.Unlock()
			case <-time.After(remaining):
			}
		}
		for _, snap := range batch {
			if snap.cmd == nil || snap.cmd.Process == nil {
				continue
			}
			exited := false
			if snap.waitDone != nil {
				select {
				case <-snap.waitDone:
					exited = true
				default:
				}
			}
			if !exited {
				_ = signalTopologyCmd(snap.cmd, syscall.SIGKILL)
				if snap.waitDone != nil {
					<-snap.waitDone
				}
				if snap.n != nil {
					rt.mu.Lock()
					snap.n.StopHow = "SIGKILL"
					rt.mu.Unlock()
				}
			}
			if snap.cmd.SysProcAttr != nil && snap.cmd.SysProcAttr.Setpgid && snap.cmd.Process.Pid > 0 {
				_ = waitProcessGroupGoneFn(snap.cmd.Process.Pid, 2*time.Second)
			}
		}
	}
	var clusterSnaps, sidecarSnaps []topologyStop
	for _, snap := range snaps {
		if snap.n != nil && snap.n.Sidecar {
			sidecarSnaps = append(sidecarSnaps, snap)
		} else {
			clusterSnaps = append(clusterSnaps, snap)
		}
	}
	// Stop cluster roles first so they can flush/drain cleanly before sidecars exit.
	stopBatch(clusterSnaps)
	stopBatch(sidecarSnaps)
	var err error
	for _, f := range rt.nodeLogs {
		if f != nil {
			err = errors.Join(err, f.Close())
		}
	}
	// Unfired heal timers are already stopped. Wait for a callback that
	// already started without holding rt.mu: the callback records the heal
	// under that lock, and waiting here would deadlock.
	for _, ch := range healWaits {
		if ch != nil {
			<-ch
		}
	}
	for i := len(rt.crashMounts) - 1; i >= 0; i-- {
		if mount := rt.crashMounts[i]; mount != nil {
			if closeErr := mount.Close(); closeErr != nil {
				err = errors.Join(err, fmt.Errorf("topology node %d unmount: %w", i, closeErr))
			}
		}
	}
	return err
}

// nodeWriter is the append-only log for one node. A nil writer means the
// node shares the combined trial log.
func (rt *topologyRuntime) nodeWriter(i int) io.Writer {
	if rt != nil && i >= 0 && i < len(rt.nodeLogs) && rt.nodeLogs[i] != nil {
		return rt.nodeLogs[i]
	}
	if rt != nil {
		return rt.log
	}
	return nil
}

func signalTopologyCmd(cmd *exec.Cmd, signal syscall.Signal) error {
	if cmd == nil || cmd.Process == nil || cmd.Process.Pid <= 0 {
		return nil
	}
	if cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid {
		return syscall.Kill(-cmd.Process.Pid, signal)
	}
	return cmd.Process.Signal(signal)
}

func (y *YAMLAdapter) watchCmd(rt *topologyRuntime, n *topologyNode, cmd *exec.Cmd, done chan struct{}, pid int) {
	_ = cmd.Wait()
	// A launcher can exit before its children. The mount belongs to the
	// whole process group and must outlive it. graceful_stop keeps that
	// group alive until grace_timeout so children can finish flushing.
	holdGroup := false
	if rt != nil {
		rt.mu.Lock()
		holdGroup = n != nil && n.cmd == cmd && n.gracefulStopping
		rt.mu.Unlock()
	}
	if !holdGroup && cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid {
		_ = signalTopologyCmd(cmd, syscall.SIGKILL)
	}
	noteProcWaited(pid)
	rt.noteProcWaited(pid)
	code := -1
	if cmd.ProcessState != nil {
		code = cmd.ProcessState.ExitCode()
	}
	rt.mu.Lock()
	if n != nil && n.cmd == cmd {
		n.ExitStatus = &code
		n.dead = true
		if n.pauseTimer != nil {
			n.pauseTimer.Stop()
			n.pauseTimer = nil
		}
		n.paused = false
		n.pauseGen++
	}
	rt.mu.Unlock()
	close(done)
}
func (y *YAMLAdapter) nodeNeedsRestart(rt *topologyRuntime, i int) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if i < 0 || i >= len(rt.Nodes) || rt.Nodes[i] == nil {
		return false
	}
	n := rt.Nodes[i]
	if n.cutFailed || n.restarting || n.powerCutDone != nil {
		return false
	}
	if n.paused && pidLive(n.PID) {
		return false
	}
	return n.dead || n.ExitStatus != nil || !pidLive(n.PID)
}

func pidLive(pid int) bool {
	if pid <= 0 {
		return false
	}
	return syscall.Kill(pid, 0) == nil
}
func (y *YAMLAdapter) killNode(rt *topologyRuntime, idx int, powerCut bool) (int, error) {
	rt.mu.Lock()
	if rt.Stopped || idx < 0 || idx >= len(rt.Nodes) || rt.Nodes[idx] == nil {
		rt.mu.Unlock()
		return 0, fmt.Errorf("no running topology node %d", idx)
	}
	n := rt.Nodes[idx]
	cmd, done := n.cmd, n.waitDone
	if n.powerCutDone != nil || n.restarting || cmd == nil || cmd.Process == nil || (powerCut && (n.dead || done == nil)) {
		rt.mu.Unlock()
		return 0, fmt.Errorf("node %d has no killable process", idx)
	}
	if err := signalTopologyCmd(cmd, syscall.SIGKILL); err != nil && (powerCut || (!errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH))) {
		rt.mu.Unlock()
		return 0, fmt.Errorf("kill node %d: %w", idx, err)
	}
	n.gen++
	gen := n.gen
	n.dead = true
	if powerCut {
		n.powerCutDone = make(chan struct{})
	}
	if n.pauseTimer != nil {
		n.pauseTimer.Stop()
		n.pauseTimer = nil
	}
	n.paused = false
	n.pauseGen++
	n.StopHow = "SIGKILL"
	rt.mu.Unlock()

	if done != nil {
		var err error
		select {
		case <-done:
			if powerCut && !diedOfKill(cmd) {
				err = fmt.Errorf("node %d exited before SIGKILL", idx)
			}
		case <-time.After(2 * time.Second):
			err = fmt.Errorf("node %d did not exit after SIGKILL", idx)
		}
		if err == nil && cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid && cmd.Process != nil {
			err = waitProcessGroupGoneFn(cmd.Process.Pid, 2*time.Second)
		}
		if err != nil {
			rt.mu.Lock()
			if n.gen == gen {
				n.cutFailed = powerCut
				n.finishPowerCut()
			}
			rt.mu.Unlock()
			return gen, err
		}
	}
	return gen, nil
}

// gracefulStopNode sends SIGTERM to the node process group, waits up to grace
// for the leader and remaining group members to exit, and escalates to SIGKILL
// if either is still alive. crashfs mounts are left intact so unsynced writes
// stay on disk.
func (y *YAMLAdapter) gracefulStopNode(rt *topologyRuntime, idx int, grace time.Duration) (int, string, error) {
	rt.mu.Lock()
	if rt.Stopped || idx < 0 || idx >= len(rt.Nodes) || rt.Nodes[idx] == nil {
		rt.mu.Unlock()
		return 0, "", fmt.Errorf("no running topology node %d", idx)
	}
	n := rt.Nodes[idx]
	cmd, done := n.cmd, n.waitDone
	if n.powerCutDone != nil || n.restarting || cmd == nil || cmd.Process == nil || done == nil {
		rt.mu.Unlock()
		return 0, "", fmt.Errorf("node %d has no stoppable process", idx)
	}
	if n.paused {
		if n.pauseTimer != nil {
			n.pauseTimer.Stop()
			n.pauseTimer = nil
		}
		n.paused = false
		n.pauseGen++
		_ = signalTopologyCmd(cmd, syscall.SIGCONT)
	}
	started := time.Now()
	// Hold the process group before SIGTERM so watchCmd cannot reap the
	// leader and immediately SIGKILL children that are still flushing.
	n.gracefulStopping = true
	if err := signalTopologyCmd(cmd, syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
		n.gracefulStopping = false
		rt.mu.Unlock()
		return 0, "", fmt.Errorf("graceful_stop node %d: %w", idx, err)
	}
	n.gen++
	gen := n.gen
	n.dead = true
	n.StopHow = "SIGTERM"
	pgid := 0
	if cmd.Process != nil {
		pgid = cmd.Process.Pid
	}
	rt.mu.Unlock()
	defer func() {
		rt.mu.Lock()
		if n.cmd == cmd {
			n.gracefulStopping = false
		}
		rt.mu.Unlock()
	}()

	escalated := false
	deadline := started.Add(grace)
	leaderDone := false
	for {
		if !leaderDone {
			select {
			case <-done:
				leaderDone = true
			default:
			}
		}
		groupAlive := false
		if cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid && pgid > 0 {
			groupAlive = processGroupAlive(pgid)
		}
		if leaderDone && !groupAlive {
			break
		}
		if !time.Now().Before(deadline) {
			escalated = true
			_ = signalTopologyCmd(cmd, syscall.SIGKILL)
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				return gen, "", fmt.Errorf("node %d did not exit after SIGKILL", idx)
			}
			rt.mu.Lock()
			if n.gen == gen {
				n.StopHow = "SIGKILL"
			}
			rt.mu.Unlock()
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid && cmd.Process != nil {
		if err := waitProcessGroupGoneFn(cmd.Process.Pid, 2*time.Second); err != nil {
			return gen, "", err
		}
	}
	rt.mu.Lock()
	stopped := rt.Stopped
	status := -1
	if n.ExitStatus != nil {
		status = *n.ExitStatus
	}
	rt.mu.Unlock()
	if stopped {
		return gen, "", fmt.Errorf("topology stopped")
	}
	detail := fmt.Sprintf("signal=SIGTERM exit_ms=%d exit_status=%d escalated_to_sigkill=%t",
		time.Since(started).Milliseconds(), status, escalated)
	return gen, detail, nil
}

var waitProcessGroupGoneFn = waitProcessGroupGone

func processGroupAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(-pid, 0)
	if errors.Is(err, syscall.ESRCH) {
		return false
	}
	if gone, inspected := processGroupOnlyZombies(pid); inspected && gone {
		return false
	}
	return true
}

func waitProcessGroupGone(pid int, timeout time.Duration) error {
	if pid <= 0 {
		return nil
	}
	deadline := time.Now().Add(timeout)
	for {
		err := syscall.Kill(-pid, 0)
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		if err != nil && !errors.Is(err, syscall.EPERM) {
			return err
		}
		if gone, inspected := processGroupOnlyZombies(pid); inspected && gone {
			return nil
		}
		_ = syscall.Kill(-pid, syscall.SIGKILL)
		if time.Now().After(deadline) {
			return fmt.Errorf("process group %d still alive after SIGKILL", pid)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// finishPowerCut releases recovery after restart or teardown. Hold rt.mu.
func (n *topologyNode) finishPowerCut() {
	if n.powerCutDone != nil {
		close(n.powerCutDone)
		n.powerCutDone = nil
	}
}

func (y *YAMLAdapter) restartNode(rt *topologyRuntime, idx, expectGen int, force bool) error {
	rt.mu.Lock()
	if rt.Stopped || idx < 0 || idx >= len(rt.Nodes) || rt.Nodes[idx] == nil {
		rt.mu.Unlock()
		return nil
	}
	n := rt.Nodes[idx]
	if n.cutFailed || n.restarting || (force && n.powerCutDone != nil) {
		rt.mu.Unlock()
		return nil
	}
	if !force && n.gen != expectGen {
		rt.mu.Unlock()
		return nil
	}
	alive := n.PID > 0 && !n.dead && n.ExitStatus == nil && pidLive(n.PID)
	if alive {
		rt.mu.Unlock()
		return nil
	}
	n.restarting = true
	cut := n.powerCutDone
	if cut != nil {
		defer func() {
			rt.mu.Lock()
			if n.powerCutDone == cut {
				n.finishPowerCut()
			}
			rt.mu.Unlock()
		}()
	}
	n.gen++
	args := append([]string(nil), n.args...)
	env := append([]string(nil), n.env...)
	dataDir := n.DataDir
	port := n.Port
	rt.mu.Unlock()
	return y.spawnClaimed(rt, idx, args, env, dataDir, port)
}

func (y *YAMLAdapter) spawnClaimed(rt *topologyRuntime, idx int, args, env []string, dataDir string, port int) error {
	clearRestarting := func() {
		rt.mu.Lock()
		if idx >= 0 && idx < len(rt.Nodes) && rt.Nodes[idx] != nil {
			rt.Nodes[idx].restarting = false
		}
		rt.mu.Unlock()
	}
	args = y.anchorArgv(args)
	if len(args) == 0 {
		clearRestarting()
		return fmt.Errorf("node %d: no start args", idx)
	}
	cmd := exec.Command(args[0], args[1:]...)
	if len(env) > 0 {
		cmd.Env = append([]string(nil), env...)
	}
	if w := rt.nodeWriter(idx); w != nil {
		cmd.Stdout = w
		cmd.Stderr = w
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	rt.mu.Lock()
	if rt.Stopped || idx < 0 || idx >= len(rt.Nodes) || rt.Nodes[idx] == nil {
		rt.mu.Unlock()
		clearRestarting()
		return nil
	}
	n := rt.Nodes[idx]
	if err := cmd.Start(); err != nil {
		n.dead = true
		n.restarting = false
		rt.mu.Unlock()
		return err
	}
	pid := cmd.Process.Pid
	done := make(chan struct{})
	n.cmd = cmd
	n.PID = pid
	n.Port = port
	n.DataDir = dataDir
	n.StartTime = time.Now()
	n.ExitStatus = nil
	if n.pauseTimer != nil {
		n.pauseTimer.Stop()
		n.pauseTimer = nil
	}
	n.dead = false
	n.paused = false
	n.pauseGen++
	n.Ready = false
	n.StopHow = ""
	n.gracefulStopping = false
	n.waitDone = done
	n.args = args
	n.env = env
	n.restarting = false
	// Start the waiter before releasing mu so stopTopology cannot wait on
	// done before watchCmd exists.
	noteRestartedProc(cmd)
	rt.trackProc(cmd)
	go y.watchCmd(rt, n, cmd, done, pid)
	rt.mu.Unlock()
	return nil
}
func (y *YAMLAdapter) contNode(rt *topologyRuntime, idx, gen int) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.Stopped || idx < 0 || idx >= len(rt.Nodes) || rt.Nodes[idx] == nil {
		return
	}
	n := rt.Nodes[idx]
	if n.pauseGen != gen || !n.paused {
		return
	}
	n.paused = false
	n.pauseTimer = nil
	if !n.dead && n.cmd != nil && n.cmd.Process != nil {
		_ = signalTopologyCmd(n.cmd, syscall.SIGCONT)
	}
}

type nodeReadyFailure struct {
	Index  int
	NodeID string
	Err    string
}

func (y *YAMLAdapter) waitAllNodesReady(t *BaseTrial, rt *topologyRuntime, timeout time.Duration) []nodeReadyFailure {
	rt.mu.Lock()
	n := len(rt.Nodes)
	rt.mu.Unlock()
	if n == 0 {
		return []nodeReadyFailure{{Index: -1, NodeID: "topology", Err: "no topology nodes"}}
	}
	deadline := time.Now().Add(timeout)
	results := make([]*nodeReadyFailure, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if ok, lastErr := y.waitNodeReadyAliveDetailed(t, rt, i, deadline); !ok {
				if lastErr == "" {
					lastErr = "readiness probe timed out"
				}
				rt.mu.Lock()
				if i >= 0 && i < len(rt.Nodes) && rt.Nodes[i] != nil {
					rt.Nodes[i].Ready = false
				}
				rt.mu.Unlock()
				results[i] = &nodeReadyFailure{Index: i, NodeID: rt.nodeID(i), Err: lastErr}
			}
		}(i)
	}
	wg.Wait()
	var failures []nodeReadyFailure
	for _, r := range results {
		if r != nil {
			failures = append(failures, *r)
		}
	}
	return failures
}

func (y *YAMLAdapter) waitNodeReadyAlive(t *BaseTrial, rt *topologyRuntime, i int, deadline time.Time) bool {
	spec := y.cfg.Topology.specAt(i)
	for {
		rt.mu.Lock()
		var n *topologyNode
		if i >= 0 && i < len(rt.Nodes) {
			n = rt.Nodes[i]
		}
		var pid int
		var dataDir string
		var port int
		paused := false
		if n != nil {
			pid = n.PID
			dataDir = n.DataDir
			port = n.Port
			paused = n.paused
		}
		rt.mu.Unlock()
		alive, zombie := inspectProc(pid)
		if n != nil && alive && !zombie && !paused {
			rt.mu.Lock()
			nodePorts := append([]int(nil), rt.NodePorts...)
			clientPorts := append([]int(nil), rt.ClientPorts...)
			clientProxies := append([]string(nil), rt.ClientProxies...)
			objectProxies := append([]string(nil), rt.ObjectProxies...)
			peerAddrs := rt.PeerAddrs
			nodeProxies := rt.NodeProxies
			named := rt.NamedPorts
			rt.mu.Unlock()
			vars := y.buildNodeVars(t, rt, i, dataDir, port, nodePorts, named, peerAddrs, nodeProxies, clientPorts, clientProxies, objectProxies)
			if ok, _, _ := y.topologyReadyProbeFor(t.Context(), spec.Ready, spec.Env, vars, deadline); ok {
				rt.mu.Lock()
				same := i < len(rt.Nodes) && rt.Nodes[i] == n && n.PID == pid && !n.dead && !n.paused
				if same {
					n.Ready = true
				}
				rt.mu.Unlock()
				if same {
					return true
				}
			}
		}
		if time.Now().After(deadline) || !waitTrial(t.Context(), 10*time.Millisecond) {
			return false
		}
	}
}

func (y *YAMLAdapter) waitNodeReadyAliveDetailed(t *BaseTrial, rt *topologyRuntime, i int, deadline time.Time) (bool, string) {
	ctx := t.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	spec := y.cfg.Topology.specAt(i)
	lastErr := ""
	for {
		if err := ctx.Err(); err != nil {
			return false, err.Error()
		}
		rt.mu.Lock()
		var n *topologyNode
		if i >= 0 && i < len(rt.Nodes) {
			n = rt.Nodes[i]
		}
		var pid int
		var dataDir string
		var port int
		paused := false
		if n != nil {
			pid = n.PID
			dataDir = n.DataDir
			port = n.Port
			paused = n.paused
		}
		rt.mu.Unlock()
		alive, zombie := inspectProc(pid)
		switch {
		case n == nil:
			lastErr = "node not started"
		case paused:
			lastErr = "node process is paused"
		case !alive || zombie:
			lastErr = "node process is not running"
		default:
			rt.mu.Lock()
			nodePorts := append([]int(nil), rt.NodePorts...)
			clientPorts := append([]int(nil), rt.ClientPorts...)
			clientProxies := append([]string(nil), rt.ClientProxies...)
			objectProxies := append([]string(nil), rt.ObjectProxies...)
			peerAddrs := rt.PeerAddrs
			nodeProxies := rt.NodeProxies
			named := rt.NamedPorts
			rt.mu.Unlock()
			vars := y.buildNodeVars(t, rt, i, dataDir, port, nodePorts, named, peerAddrs, nodeProxies, clientPorts, clientProxies, objectProxies)
			ok, probeErr, timedOut := y.topologyReadyProbeFor(ctx, spec.Ready, spec.Env, vars, deadline)
			if ok {
				rt.mu.Lock()
				same := i < len(rt.Nodes) && rt.Nodes[i] == n && n.PID == pid && !n.dead && !n.paused
				if same {
					n.Ready = true
				}
				rt.mu.Unlock()
				if same {
					return true, ""
				}
				lastErr = "node restarted during readiness probe"
			} else if probeErr != "" && (!timedOut || lastErr == "") {
				lastErr = probeErr
			}
		}
		if time.Now().After(deadline) || !waitTrial(ctx, 10*time.Millisecond) {
			if err := ctx.Err(); err != nil && lastErr == "" {
				lastErr = err.Error()
			}
			return false, lastErr
		}
	}
}
