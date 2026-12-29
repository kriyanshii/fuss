package engine

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// yamlCorruptSpec mutates one regular file under a killed replica's DataDir.
// mode is bitflip or truncate. glob is relative to DataDir.
type yamlCorruptSpec struct {
	Mode string `yaml:"mode"`
	Glob string `yaml:"glob"`
}

type corruptResult struct {
	Path   string
	Mode   string
	Offset int64
	Bytes  int
}

// minorityStorageGuard tracks distinct replicas that received a storage fault
// (kill_node corrupt or disk_error) in one trial. Re-faulting a node already
// in the set is allowed. A new node is refused once the set would exceed (N-1)/2.
type minorityStorageGuard struct {
	mu        sync.Mutex
	replicas  int
	corrupted map[int]bool
}

// minorityCorruptGuard is the historical name for the shared storage-fault guard.
type minorityCorruptGuard = minorityStorageGuard

func newMinorityStorageGuard(replicas int) *minorityStorageGuard {
	return &minorityStorageGuard{replicas: replicas, corrupted: map[int]bool{}}
}

func newMinorityCorruptGuard(replicas int) *minorityCorruptGuard {
	return newMinorityStorageGuard(replicas)
}

func storageFaultBudget(n int) int {
	if n < 1 {
		return 0
	}
	budget := (n - 1) / 2
	if budget < 1 {
		return 1
	}
	return budget
}

func (g *minorityStorageGuard) budget() int {
	if g == nil {
		return 0
	}
	return storageFaultBudget(g.replicas)
}

func (g *minorityStorageGuard) Allow(nodeIdx int) error {
	if g == nil {
		return fmt.Errorf("corrupt refused: minority guard is missing")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.replicas < 3 {
		return fmt.Errorf("corrupt refused: cluster size %d is below 3", g.replicas)
	}
	if g.corrupted[nodeIdx] {
		return nil
	}
	if len(g.corrupted) >= g.budget() {
		return fmt.Errorf("corrupt refused: node %d would exceed minority budget %d", nodeIdx, g.budget())
	}
	return nil
}

func (g *minorityStorageGuard) exceeds(nodeIdx int) (int, bool) {
	if g == nil {
		return 0, true
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.corrupted[nodeIdx] {
		return g.budget(), false
	}
	return g.budget(), len(g.corrupted) >= g.budget()
}

func (g *minorityStorageGuard) Mark(nodeIdx int) {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.corrupted[nodeIdx] = true
	g.mu.Unlock()
}

func (s *yamlCorruptSpec) validate() error {
	if s == nil {
		return fmt.Errorf("corrupt spec is missing")
	}
	switch strings.TrimSpace(s.Mode) {
	case "bitflip", "truncate":
		s.Mode = strings.TrimSpace(s.Mode)
	case "":
		return fmt.Errorf("corrupt.mode is required (bitflip or truncate)")
	default:
		return fmt.Errorf("corrupt.mode %q is not supported (bitflip or truncate)", s.Mode)
	}
	glob := strings.TrimSpace(s.Glob)
	if glob == "" {
		return fmt.Errorf("corrupt.glob is required")
	}
	if strings.ContainsAny(glob, " \t\n") {
		return fmt.Errorf("corrupt.glob %q must not contain whitespace", glob)
	}
	if filepath.IsAbs(glob) {
		return fmt.Errorf("corrupt.glob %q must be relative to the node data directory", glob)
	}
	cleaned := filepath.Clean(glob)
	if cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(os.PathSeparator)) || strings.Contains(glob, "..") {
		return fmt.Errorf("corrupt.glob %q must not contain ..", glob)
	}
	if _, err := filepath.Match(glob, "x"); err != nil {
		return fmt.Errorf("corrupt.glob %q: %w", glob, err)
	}
	s.Glob = glob
	return nil
}

// corruptRand seeds mutations from trial seed, scheduled fire offset, node,
// mode, and glob. The action's slice index is not an input, so ddmin can drop
// earlier actions without changing the chosen file or offset.
func corruptRand(trialSeed, atNS int64, nodeIdx int, mode, glob string) *rand.Rand {
	h := fnv.New64a()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(trialSeed))
	_, _ = h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], uint64(atNS))
	_, _ = h.Write(buf[:])
	binary.LittleEndian.PutUint64(buf[:], uint64(nodeIdx))
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(mode))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(glob))
	return rand.New(rand.NewSource(int64(h.Sum64())))
}

func listCorruptCandidates(dataDir, glob string) ([]string, error) {
	root, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		return nil, fmt.Errorf("corrupt data dir: %w", err)
	}
	info, err := os.Stat(root)
	if err != nil {
		return nil, fmt.Errorf("corrupt data dir: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("corrupt data dir %q is not a directory", dataDir)
	}
	var matches []string
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		ok, err := globMatch(glob, rel)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		if fi.Size() == 0 {
			return nil
		}
		if err := containedIn(root, path); err != nil {
			return nil
		}
		matches = append(matches, path)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(matches)
	return matches, nil
}

func globMatch(glob, rel string) (bool, error) {
	ok, err := filepath.Match(glob, rel)
	if err != nil || ok {
		return ok, err
	}
	return filepath.Match(glob, filepath.Base(rel))
}

func containedIn(root, path string) error {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil {
		return err
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return fmt.Errorf("path %q escapes data directory", path)
	}
	return nil
}

func applyCorrupt(dataDir string, spec *yamlCorruptSpec, rng *rand.Rand) (corruptResult, error) {
	if spec == nil {
		return corruptResult{}, fmt.Errorf("corrupt spec is missing")
	}
	if err := spec.validate(); err != nil {
		return corruptResult{}, err
	}
	if rng == nil {
		return corruptResult{}, fmt.Errorf("corrupt rng is missing")
	}
	matches, err := listCorruptCandidates(dataDir, spec.Glob)
	if err != nil {
		return corruptResult{}, err
	}
	if len(matches) == 0 {
		return corruptResult{}, fmt.Errorf("corrupt glob %q matched no regular files", spec.Glob)
	}
	chosen := matches[rng.Intn(len(matches))]
	root, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		return corruptResult{}, err
	}
	if err := containedIn(root, chosen); err != nil {
		return corruptResult{}, err
	}
	rel, err := filepath.Rel(root, chosen)
	if err != nil {
		return corruptResult{}, err
	}
	switch spec.Mode {
	case "bitflip":
		return bitflipFile(chosen, rel, rng)
	case "truncate":
		return truncateFile(chosen, rel, rng)
	default:
		return corruptResult{}, fmt.Errorf("corrupt.mode %q is not supported (bitflip or truncate)", spec.Mode)
	}
}

func bitflipFile(path, rel string, rng *rand.Rand) (corruptResult, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return corruptResult{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return corruptResult{}, err
	}
	if info.Size() <= 0 {
		return corruptResult{}, fmt.Errorf("corrupt file %q is empty", rel)
	}
	offset := rng.Int63n(info.Size())
	var b [1]byte
	if _, err := f.ReadAt(b[:], offset); err != nil {
		return corruptResult{}, err
	}
	b[0] ^= 0xFF
	if _, err := f.WriteAt(b[:], offset); err != nil {
		return corruptResult{}, err
	}
	if err := f.Sync(); err != nil {
		return corruptResult{}, err
	}
	return corruptResult{Path: rel, Mode: "bitflip", Offset: offset, Bytes: 1}, nil
}

func truncateFile(path, rel string, rng *rand.Rand) (corruptResult, error) {
	info, err := os.Stat(path)
	if err != nil {
		return corruptResult{}, err
	}
	if info.Size() <= 0 {
		return corruptResult{}, fmt.Errorf("corrupt file %q is empty", rel)
	}
	newSize := rng.Int63n(info.Size())
	if err := os.Truncate(path, newSize); err != nil {
		return corruptResult{}, err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return corruptResult{}, err
	}
	defer f.Close()
	if err := f.Sync(); err != nil {
		return corruptResult{}, err
	}
	return corruptResult{Path: rel, Mode: "truncate", Offset: newSize, Bytes: int(info.Size() - newSize)}, nil
}

func formatCorruptDetails(atNS int64, spec *yamlCorruptSpec, res corruptResult) string {
	parts := []string{fmt.Sprintf("corrupt_at=%d", atNS)}
	if spec != nil {
		parts = append(parts, "corrupt_mode="+spec.Mode, "corrupt_glob="+spec.Glob)
	}
	if res.Path != "" {
		parts = append(parts,
			"corrupt_path="+res.Path,
			fmt.Sprintf("corrupt_offset=%d", res.Offset),
			fmt.Sprintf("corrupt_bytes=%d", res.Bytes),
		)
	}
	return strings.Join(parts, " ")
}

func validateCorruptActions(path string, cfg *yamlTarget) error {
	return validateStorageFaultActions(path, cfg)
}

func validateStorageFaultActions(path string, cfg *yamlTarget) error {
	n := len(cfg.Topology.clusterIndices())
	explicit := map[int]bool{}
	sawCorrupt := false
	sawDisk := false
	for i := range cfg.Nemesis.Actions {
		a := &cfg.Nemesis.Actions[i]
		storage := a.Type == "disk_error" || a.Type == "corrupt_read" || a.Corrupt != nil
		if !storage {
			continue
		}
		if a.Corrupt != nil {
			sawCorrupt = true
			if a.Type != "kill_node" {
				return fmt.Errorf("target-config %s: corrupt is only valid on kill_node", path)
			}
		}
		if a.Type == "disk_error" || a.Type == "corrupt_read" {
			sawDisk = true
		}
		target := strings.TrimSpace(a.Target)
		if target == "random" || target == "leader" {
			continue
		}
		candidates, isRole, err := cfg.Topology.resolveTargetCandidates(target)
		if err != nil {
			return fmt.Errorf("target-config %s: nemesis target %q: %w", path, a.Target, err)
		}
		if isRole || len(candidates) != 1 {
			continue
		}
		idx := candidates[0]
		if cfg.Topology.isSidecar(idx) {
			if a.Type == "disk_error" {
				return fmt.Errorf("target-config %s: disk_error cannot target sidecar %q", path, a.Target)
			}
			if a.Type == "corrupt_read" {
				return fmt.Errorf("target-config %s: corrupt_read cannot target sidecar %q", path, a.Target)
			}
			return fmt.Errorf("target-config %s: corrupt cannot target sidecar %q", path, a.Target)
		}
		explicit[idx] = true
	}
	if !sawCorrupt && !sawDisk {
		return nil
	}
	if n < 3 && sawCorrupt {
		if sawDisk {
			return fmt.Errorf("target-config %s: storage faults require a cluster of at least 3 nodes", path)
		}
		return fmt.Errorf("target-config %s: corrupt requires a cluster of at least 3 nodes", path)
	}
	budget := storageFaultBudget(n)
	if len(explicit) > budget {
		if sawDisk {
			return fmt.Errorf("target-config %s: disk_error, corrupt_read, and kill_node corrupt target %d distinct replicas, minority budget is %d", path, len(explicit), budget)
		}
		return fmt.Errorf("target-config %s: corrupt targets %d distinct replicas, minority budget is %d", path, len(explicit), budget)
	}
	return nil
}

func (y *YAMLAdapter) replicaCount() int {
	if y == nil {
		return 0
	}
	return len(y.cfg.Topology.clusterIndices())
}

func (rt *topologyRuntime) setCorruptAt(ns int64) {
	if rt == nil {
		return
	}
	rt.mu.Lock()
	rt.corruptAtNS = ns
	rt.corruptAtSet = true
	rt.mu.Unlock()
}

func (rt *topologyRuntime) corruptAt() int64 {
	if rt == nil {
		return 0
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.corruptAtSet {
		return rt.corruptAtNS
	}
	return 0
}

func (rt *topologyRuntime) ensureCorruptGuard(replicas int) *minorityStorageGuard {
	return rt.ensureStorageGuard(replicas)
}

func (rt *topologyRuntime) ensureStorageGuard(replicas int) *minorityStorageGuard {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.corruptGuard == nil {
		rt.corruptGuard = newMinorityStorageGuard(replicas)
	}
	return rt.corruptGuard
}

func (y *YAMLAdapter) corruptKilledNode(t *BaseTrial, rt *topologyRuntime, idx int, spec *yamlCorruptSpec, atNS int64) (string, error) {
	if spec == nil {
		return "", nil
	}
	if y.cfg.Topology.isSidecar(idx) {
		return "", fmt.Errorf("corrupt refused: sidecar %s", rt.nodeID(idx))
	}
	guard := rt.ensureCorruptGuard(y.replicaCount())
	if err := guard.Allow(idx); err != nil {
		return "", err
	}
	rt.mu.Lock()
	var dataDir string
	if idx >= 0 && idx < len(rt.Nodes) && rt.Nodes[idx] != nil {
		dataDir = rt.Nodes[idx].DataDir
	}
	rt.mu.Unlock()
	if strings.TrimSpace(dataDir) == "" {
		return "", fmt.Errorf("corrupt: node %d has no data directory", idx)
	}
	seed := int64(0)
	if t != nil {
		seed = t.Seed()
	}
	res, err := applyCorrupt(dataDir, spec, corruptRand(seed, atNS, idx, spec.Mode, spec.Glob))
	if err != nil {
		return "", err
	}
	guard.Mark(idx)
	return formatCorruptDetails(atNS, spec, res), nil
}
