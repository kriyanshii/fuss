package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kriyanshii/fuss/pkg/elle"
	"gopkg.in/yaml.v3"
)

const (
	verdictIsolationViolation = "ISOLATION VIOLATION"
	verdictIsolationUnknown   = "ISOLATION UNKNOWN"
	reasonIsolationViolation  = "isolation_violation"
	reasonIsolationUnknown    = "isolation_unknown"
	reasonMinOkTxns           = "min_ok_txns"
	reasonCycleSearchTimeout  = "cycle_search_timeout"

	listAppendDefaultModels             = "strict-serializable"
	listAppendDefaultConcurrency        = 8
	listAppendDefaultOpsPerTxn          = 4
	listAppendDefaultKeyCount           = 8
	listAppendDefaultMaxWrites          = 32
	listAppendDefaultTxns               = 200
	listAppendDefaultTxnTimeout         = 2 * time.Second
	listAppendDefaultCycleSearchTimeout = time.Second
	listAppendDefaultMinOkTxns          = 10
)

// yamlListAppend is check.list_append. Presence of endpoint enables the check.
type yamlListAppend struct {
	Endpoint           string   `yaml:"endpoint"`
	Models             []string `yaml:"models"`
	Concurrency        int      `yaml:"concurrency,omitempty"`
	OpsPerTxn          int      `yaml:"ops_per_txn"`
	KeyCount           int      `yaml:"key_count"`
	MaxWritesPerKey    int      `yaml:"max_writes_per_key"`
	Txns               int      `yaml:"txns"`
	TxnTimeout         string   `yaml:"txn_timeout"`
	CycleSearchTimeout string   `yaml:"cycle_search_timeout"`
	MinOkTxns          *int     `yaml:"min_ok_txns"`

	present             bool
	models              []elle.Model
	txnTimeout          time.Duration
	txnTimeoutExplicit  bool
	concurrencyExplicit bool
	cycleSearchTimeout  time.Duration
	minOkTxns           int
}

func (c *yamlListAppend) UnmarshalYAML(n *yaml.Node) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.AliasNode {
		if n.Alias == nil {
			return fmt.Errorf("list_append: empty alias")
		}
		return c.UnmarshalYAML(n.Alias)
	}
	if n.Kind != yaml.MappingNode {
		return fmt.Errorf("list_append: want a mapping")
	}
	if err := rejectUnknownKeys(n, "engine.yamlListAppend",
		"endpoint", "models", "concurrency", "ops_per_txn", "key_count",
		"max_writes_per_key", "txns", "txn_timeout", "cycle_search_timeout", "min_ok_txns"); err != nil {
		return err
	}
	type plain yamlListAppend
	var tmp plain
	if err := n.Decode(&tmp); err != nil {
		return err
	}
	*c = yamlListAppend(tmp)
	c.present = true
	return nil
}

// MarshalYAML omits the default concurrency filled in during load. An omitted
// value reloads as the same default; emitting 8 would look explicit and then
// fail the pipe_op workers match.
func (c yamlListAppend) MarshalYAML() (interface{}, error) {
	type plain yamlListAppend
	p := plain(c)
	if p.Concurrency == listAppendDefaultConcurrency && !c.concurrencyExplicit {
		p.Concurrency = 0
	}
	return p, nil
}

func (c *yamlListAppend) enabled() bool {
	return c != nil && strings.TrimSpace(c.Endpoint) != ""
}

func (c *yamlListAppend) configured() bool {
	if c == nil {
		return false
	}
	if c.present || strings.TrimSpace(c.Endpoint) != "" {
		return true
	}
	return len(c.Models) > 0 || c.Concurrency != 0 || c.OpsPerTxn != 0 || c.KeyCount != 0 ||
		c.MaxWritesPerKey != 0 || c.Txns != 0 || strings.TrimSpace(c.TxnTimeout) != "" ||
		strings.TrimSpace(c.CycleSearchTimeout) != "" || c.MinOkTxns != nil
}

// ListAppendReport is the structured checker output recorded on a trial.
type ListAppendReport struct {
	Valid     bool                      `json:"valid"`
	Unknown   bool                      `json:"unknown"`
	Models    []string                  `json:"models"`
	NotModels []string                  `json:"not_models,omitempty"`
	Anomalies map[string][]elle.Anomaly `json:"anomalies,omitempty"`
	Stats     elle.CheckStats           `json:"stats"`
	Proof     string                    `json:"proof,omitempty"`
	Explain   string                    `json:"explain,omitempty"`
	OkTxns    int                       `json:"ok_txns,omitempty"`
	History   []elle.Op                 `json:"-"`
	Kinds     []string                  `json:"-"`
}

func (r ListAppendReport) json() map[string]any {
	out := map[string]any{
		"valid":   r.Valid,
		"unknown": r.Unknown,
		"models":  r.Models,
		"stats":   r.Stats,
	}
	if len(r.NotModels) > 0 {
		out["not_models"] = r.NotModels
	}
	if len(r.Anomalies) > 0 {
		out["anomalies"] = r.Anomalies
	}
	if r.Proof != "" {
		out["proof"] = r.Proof
	}
	return out
}

type listAppendRun struct {
	report      ListAppendReport
	stop        func()
	workersDone <-chan struct{}
}

// testListAppendBeforeElle is set by tests to observe pool teardown order.
var testListAppendBeforeElle func()

func validateListAppend(path string, cfg *yamlTarget) error {
	if cfg == nil || cfg.Check.ListAppend == nil {
		return nil
	}
	c := cfg.Check.ListAppend
	if !c.configured() {
		return nil
	}
	if strings.TrimSpace(c.Endpoint) == "" {
		if cfg.Workload.Driver != "pipe_op" {
			return fmt.Errorf("target-config %s: check.list_append endpoint is required", path)
		}
	} else if err := validateListAppendTemplates(path, c.Endpoint); err != nil {
		return err
	}
	if cfg.Workload.Driver == "pipe_op" && (cfg.Check.Porcupine != nil || cfg.Check.Set != nil) {
		return fmt.Errorf("target-config %s: check.porcupine and check.set cannot be combined with workload.driver pipe_op and check.list_append", path)
	}
	if len(c.Models) == 0 {
		c.Models = []string{listAppendDefaultModels}
	}
	c.models = c.models[:0]
	for _, raw := range c.Models {
		m := elle.Model(strings.TrimSpace(raw))
		if !knownElleModel(m) {
			return fmt.Errorf("target-config %s: check.list_append models %q is not supported", path, raw)
		}
		c.models = append(c.models, m)
	}
	if c.Concurrency != 0 {
		c.concurrencyExplicit = true
	}
	if c.Concurrency == 0 {
		c.Concurrency = listAppendDefaultConcurrency
	}
	if c.Concurrency < 1 {
		return fmt.Errorf("target-config %s: check.list_append concurrency must be >= 1", path)
	}
	if cfg.Workload.Driver == "pipe_op" && c.concurrencyExplicit {
		workers := cfg.Workload.Workers
		if workers <= 0 {
			workers = 1
		}
		if c.Concurrency != workers {
			return fmt.Errorf("target-config %s: check.list_append concurrency %d does not match workload.workers %d; configure workload.workers", path, c.Concurrency, workers)
		}
	}
	if c.OpsPerTxn == 0 {
		c.OpsPerTxn = listAppendDefaultOpsPerTxn
	}
	if c.OpsPerTxn < 1 {
		return fmt.Errorf("target-config %s: check.list_append ops_per_txn must be >= 1", path)
	}
	if c.KeyCount == 0 {
		c.KeyCount = listAppendDefaultKeyCount
	}
	if c.KeyCount < 1 {
		return fmt.Errorf("target-config %s: check.list_append key_count must be >= 1", path)
	}
	if c.MaxWritesPerKey == 0 {
		c.MaxWritesPerKey = listAppendDefaultMaxWrites
	}
	if c.MaxWritesPerKey < 1 {
		return fmt.Errorf("target-config %s: check.list_append max_writes_per_key must be >= 1", path)
	}
	if c.Txns == 0 {
		c.Txns = listAppendDefaultTxns
	}
	if c.Txns < 1 {
		return fmt.Errorf("target-config %s: check.list_append txns must be >= 1", path)
	}
	if strings.TrimSpace(c.TxnTimeout) == "" {
		c.txnTimeout = listAppendDefaultTxnTimeout
	} else {
		d, err := time.ParseDuration(c.TxnTimeout)
		if err != nil || d <= 0 {
			return fmt.Errorf("target-config %s: check.list_append txn_timeout %q must be > 0", path, c.TxnTimeout)
		}
		c.txnTimeout = d
		c.txnTimeoutExplicit = true
	}
	if strings.TrimSpace(c.CycleSearchTimeout) == "" {
		c.cycleSearchTimeout = listAppendDefaultCycleSearchTimeout
	} else {
		d, err := time.ParseDuration(c.CycleSearchTimeout)
		if err != nil || d <= 0 {
			return fmt.Errorf("target-config %s: check.list_append cycle_search_timeout %q must be > 0", path, c.CycleSearchTimeout)
		}
		c.cycleSearchTimeout = d
	}
	if c.MinOkTxns == nil {
		c.minOkTxns = listAppendDefaultMinOkTxns
	} else if *c.MinOkTxns < 0 {
		return fmt.Errorf("target-config %s: check.list_append min_ok_txns must be >= 0", path)
	} else {
		c.minOkTxns = *c.MinOkTxns
	}
	return nil
}

func knownElleModel(m elle.Model) bool {
	switch m {
	case elle.ModelReadUncommitted, elle.ModelReadCommitted, elle.ModelRepeatableRead,
		elle.ModelSnapshotIsolation, elle.ModelStrongSessionSnapshotIso, elle.ModelStrongSnapshotIsolation,
		elle.ModelSerializable, elle.ModelStrictSerializable:
		return true
	default:
		return false
	}
}

func validateListAppendTemplates(path, endpoint string) error {
	rest := endpoint
	for {
		start := strings.Index(rest, "${")
		if start < 0 {
			if strings.Contains(rest, "}") && strings.Contains(endpoint, "${") {
				// leftover closing braces after a complete placeholder are fine
			}
			return nil
		}
		rest = rest[start+2:]
		end := strings.Index(rest, "}")
		if end < 0 {
			return fmt.Errorf("target-config %s: check.list_append endpoint has unclosed placeholder in %q", path, endpoint)
		}
		name := rest[:end]
		if !listAppendPlaceholderOK(name) {
			return fmt.Errorf("target-config %s: check.list_append endpoint placeholder ${%s} is not supported", path, name)
		}
		rest = rest[end+1:]
	}
}

func listAppendPlaceholderOK(name string) bool {
	if name == "addr" || name == "id" {
		return true
	}
	if strings.HasPrefix(name, "addr_") && len(name) > len("addr_") {
		return true
	}
	return convergencePlaceholderOK(name)
}

func (y *YAMLAdapter) listAppendEnabled() bool {
	if y == nil || y.cfg.Check.ListAppend == nil {
		return false
	}
	if y.cfg.Check.ListAppend.enabled() {
		return true
	}
	return y.cfg.Workload.Driver == "pipe_op" && y.cfg.Check.ListAppend.configured()
}

func (y *YAMLAdapter) startListAppend(t *BaseTrial, rng *rand.Rand) (func(), error) {
	if !y.listAppendEnabled() {
		return func() {}, nil
	}
	if rng == nil {
		return nil, fmt.Errorf("list_append: trial rng is missing")
	}
	if existing, ok := t.Data()["list_append_run"].(*listAppendRun); ok && existing != nil {
		return existing.stop, nil
	}
	cfg := y.cfg.Check.ListAppend
	pool, _ := t.Data()["pipe_pool"].(*pipePool)
	usePipe := y.cfg.Workload.Driver == "pipe_op"
	endpoint := ""
	if !usePipe {
		endpoint = expandTemplates(cfg.Endpoint, y.vars(t, ""))
		if strings.Contains(endpoint, "${") {
			return nil, fmt.Errorf("list_append: endpoint %q still has an unexpanded placeholder", endpoint)
		}
	} else if pool == nil {
		return nil, fmt.Errorf("list_append: pipe_op pool is missing")
	}
	ctx, cancel := context.WithCancel(t.Context())
	if usePipe && pool != nil {
		pool.setCancel(cancel)
	}
	state := newListAppendState(cfg.KeyCount, cfg.MaxWritesPerKey)
	var (
		index   atomic.Int64
		issued  atomic.Int64
		okTxns  atomic.Int64
		history []elle.Op
		mu      sync.Mutex
		wg      sync.WaitGroup
	)
	client := &http.Client{Timeout: cfg.txnTimeout}
	workers := cfg.Concurrency
	if usePipe {
		workers = y.cfg.Workload.Workers
		if workers <= 0 {
			workers = 1
		}
	}
	record := func(op elle.Op) {
		mu.Lock()
		op.Index = int(index.Add(1) - 1)
		history = append(history, op)
		mu.Unlock()
	}

	workerRNG := make([]*rand.Rand, workers)
	for w := 0; w < workers; w++ {
		workerRNG[w] = deriveRand(rng)
	}
	targetSpec := y.cfg.Workload.Targets
	if usePipe && strings.TrimSpace(targetSpec) == "" {
		targetSpec = "${client_addrs}"
	}
	targets := splitTargets(expandWorkload(targetSpec, y.workloadVars(t, nil)))
	if rt, ok := t.Data()["topology"].(*topologyRuntime); ok {
		targets = splitTargets(expandWorkload(targetSpec, y.workloadVars(t, rt)))
	}
	if len(targets) == 0 {
		targets = []string{""}
	}
	txnTimeout := cfg.txnTimeout
	if usePipe && !cfg.txnTimeoutExplicit {
		if y.cfg.Workload.timeout > 0 {
			txnTimeout = y.cfg.Workload.timeout
		} else {
			txnTimeout = pipeDefaultOpTimeout
		}
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		wr := workerRNG[w]
		go func(slot int, wr *rand.Rand) {
			defer wg.Done()
			proc := slot
			if usePipe {
				proc = pool.PID(slot)
			}
			for {
				if ctx.Err() != nil {
					return
				}
				n := issued.Add(1)
				if n > int64(cfg.Txns) {
					return
				}
				invoke := state.plan(wr, cfg.OpsPerTxn)
				record(elle.Op{Type: elle.OpInvoke, Process: proc, Value: cloneElleMops(invoke)})
				var completed []elle.MicroOp
				var status elle.OpType
				if usePipe {
					target := targets[slot%len(targets)]
					txnCtx, txnCancel := context.WithTimeout(ctx, txnTimeout)
					completed, status, proc = pool.txnTimeout(txnCtx, slot, target, invoke, txnTimeout)
					txnCancel()
				} else {
					completed, status = postListAppendTxn(ctx, client, endpoint, invoke, cfg.txnTimeout)
				}
				switch status {
				case elle.OpOk:
					okTxns.Add(1)
					record(elle.Op{Type: elle.OpOk, Process: proc, Value: completed})
				case elle.OpFail:
					record(elle.Op{Type: elle.OpFail, Process: proc, Value: cloneElleMops(invoke)})
				default:
					record(elle.Op{Type: elle.OpInfo, Process: proc, Value: cloneElleMops(invoke)})
				}
				if usePipe {
					proc = pool.PID(slot)
				}
			}
		}(w, wr)
	}

	workersDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(workersDone)
	}()

	var once sync.Once
	done := make(chan struct{})
	stop := func() {
		once.Do(func() {
			cancel()
			timer := time.NewTimer(txnTimeout)
			defer timer.Stop()
			select {
			case <-workersDone:
			case <-timer.C:
				<-workersDone
			}
			if usePipe && pool != nil {
				_ = pool.Close()
			}
			if usePipe && pool != nil {
				if fatal := pool.FatalErr(); fatal != nil {
					t.Data()["pipe_fatal"] = fatal
					t.Data()["list_append_skipped"] = true
					close(done)
					return
				}
			}
			if testListAppendBeforeElle != nil {
				testListAppendBeforeElle()
			}
			mu.Lock()
			hist := append([]elle.Op(nil), history...)
			mu.Unlock()
			report := evaluateListAppend(t, cfg, hist, int(okTxns.Load()))
			run := &listAppendRun{report: report}
			t.Data()["list_append_run"] = run
			t.Data()["list_append"] = report
			close(done)
		})
		<-done
	}
	run := &listAppendRun{stop: stop, workersDone: workersDone}
	t.Data()["list_append_run"] = run
	return stop, nil
}

func (y *YAMLAdapter) waitListAppendTxns(t *BaseTrial) {
	if t == nil {
		return
	}
	run, _ := t.Data()["list_append_run"].(*listAppendRun)
	if run == nil || run.workersDone == nil {
		return
	}
	select {
	case <-run.workersDone:
	case <-t.Context().Done():
	}
}

func (y *YAMLAdapter) ensureListAppendStopped(t *BaseTrial) {
	if t == nil {
		return
	}
	if run, ok := t.Data()["list_append_run"].(*listAppendRun); ok && run != nil && run.stop != nil {
		run.stop()
	}
}

type listAppendState struct {
	mu        sync.Mutex
	active    []string
	nextKeyID int
	writes    map[string]int
	nextVal   map[string]int64
	weights   []float64
	maxWrites int
}

func newListAppendState(keyCount, maxWrites int) *listAppendState {
	active := make([]string, keyCount)
	for i := 0; i < keyCount; i++ {
		active[i] = fmt.Sprintf("k%d", i)
	}
	return &listAppendState{
		active:    active,
		nextKeyID: keyCount,
		writes:    make(map[string]int, keyCount),
		nextVal:   make(map[string]int64, keyCount),
		weights:   listAppendSkewWeights(keyCount),
		maxWrites: maxWrites,
	}
}

func (s *listAppendState) plan(rng *rand.Rand, opsPerTxn int) []elle.MicroOp {
	s.mu.Lock()
	defer s.mu.Unlock()
	nKeys := 2
	if len(s.active) < 2 {
		nKeys = 1
	}
	keys := make([]string, 0, nKeys)
	seen := map[string]bool{}
	for len(keys) < nKeys {
		k := s.active[pickListAppendSlot(rng, s.weights)]
		if seen[k] {
			if len(seen) >= len(s.active) {
				break
			}
			continue
		}
		seen[k] = true
		keys = append(keys, k)
	}
	if len(keys) == 0 {
		keys = []string{s.active[0]}
	}
	mops := make([]elle.MicroOp, 0, opsPerTxn)
	for _, k := range keys {
		if len(mops) >= opsPerTxn {
			break
		}
		mops = append(mops, elle.MicroOp{Kind: elle.MicroRead, Key: k})
	}
	for len(mops) < opsPerTxn {
		k := keys[rng.Intn(len(keys))]
		if !s.activeLocked(k) {
			k = s.active[pickListAppendSlot(rng, s.weights)]
		}
		s.nextVal[k]++
		v := s.nextVal[k]
		s.writes[k]++
		mops = append(mops, elle.MicroOp{Kind: elle.MicroAppend, Key: k, Append: v})
		if s.writes[k] >= s.maxWrites {
			s.rotateLocked(k)
		}
	}
	return mops
}

func (s *listAppendState) activeLocked(key string) bool {
	for _, cur := range s.active {
		if cur == key {
			return true
		}
	}
	return false
}

func (s *listAppendState) rotateLocked(key string) {
	for i, cur := range s.active {
		if cur != key {
			continue
		}
		nk := fmt.Sprintf("k%d", s.nextKeyID)
		s.nextKeyID++
		s.active[i] = nk
		return
	}
}

func listAppendSkewWeights(n int) []float64 {
	weights := make([]float64, n)
	sum := 0.0
	for i := 0; i < n; i++ {
		weights[i] = math.Exp(-float64(i))
		sum += weights[i]
	}
	for i := range weights {
		weights[i] /= sum
	}
	return weights
}

func pickListAppendSlot(rng *rand.Rand, weights []float64) int {
	x := rng.Float64()
	for i, w := range weights {
		if x < w {
			return i
		}
		x -= w
	}
	return len(weights) - 1
}

type listAppendWireOp struct {
	Op string          `json:"op"`
	K  string          `json:"k"`
	V  json.RawMessage `json:"v,omitempty"`
}

type listAppendWireReq struct {
	Ops []listAppendWireOp `json:"ops"`
}

type listAppendWireResp struct {
	Status string             `json:"status"`
	Ops    []listAppendWireOp `json:"ops"`
}

func postListAppendTxn(ctx context.Context, client *http.Client, endpoint string, invoke []elle.MicroOp, timeout time.Duration) ([]elle.MicroOp, elle.OpType) {
	reqOps := make([]listAppendWireOp, 0, len(invoke))
	for _, mop := range invoke {
		op := listAppendWireOp{K: mop.Key}
		if mop.Kind == elle.MicroRead {
			op.Op = "r"
		} else {
			op.Op = "append"
			raw, _ := json.Marshal(mop.Append)
			op.V = raw
		}
		reqOps = append(reqOps, op)
	}
	body, err := json.Marshal(listAppendWireReq{Ops: reqOps})
	if err != nil {
		return nil, elle.OpInfo
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, elle.OpInfo
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, elle.OpInfo
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, elle.OpInfo
	}
	if resp.StatusCode == http.StatusConflict {
		return nil, elle.OpFail
	}
	if resp.StatusCode != http.StatusOK {
		return nil, elle.OpInfo
	}
	var out listAppendWireResp
	if err := json.Unmarshal(payload, &out); err != nil {
		return nil, elle.OpInfo
	}
	if out.Status == "fail" {
		return nil, elle.OpFail
	}
	if out.Status != "ok" {
		return nil, elle.OpInfo
	}
	completed, ok := matchListAppendOps(invoke, out.Ops)
	if !ok {
		return nil, elle.OpInfo
	}
	return completed, elle.OpOk
}

func matchListAppendOps(invoke []elle.MicroOp, got []listAppendWireOp) ([]elle.MicroOp, bool) {
	if len(got) != len(invoke) {
		return nil, false
	}
	out := make([]elle.MicroOp, len(invoke))
	for i, want := range invoke {
		g := got[i]
		if g.K != want.Key {
			return nil, false
		}
		switch want.Kind {
		case elle.MicroRead:
			if g.Op != "r" {
				return nil, false
			}
			var vals []int64
			if len(g.V) > 0 && string(g.V) != "null" {
				if err := json.Unmarshal(g.V, &vals); err != nil {
					return nil, false
				}
			}
			out[i] = elle.MicroOp{Kind: elle.MicroRead, Key: want.Key, Read: vals}
		case elle.MicroAppend:
			if g.Op != "append" {
				return nil, false
			}
			var v int64
			if err := json.Unmarshal(g.V, &v); err != nil || v != want.Append {
				return nil, false
			}
			out[i] = elle.MicroOp{Kind: elle.MicroAppend, Key: want.Key, Append: v}
		default:
			return nil, false
		}
	}
	return out, true
}

func evaluateListAppend(t *BaseTrial, cfg *yamlListAppend, hist []elle.Op, okTxns int) ListAppendReport {
	models := make([]string, len(cfg.models))
	for i, m := range cfg.models {
		models[i] = string(m)
	}
	report := ListAppendReport{
		Models:  models,
		OkTxns:  okTxns,
		History: hist,
	}
	cancelled := t != nil && t.Context() != nil && t.Context().Err() != nil
	if okTxns < cfg.minOkTxns && !cancelled {
		report.Unknown = true
		report.Valid = false
		report.Proof = fmt.Sprintf("ok_txns %d < min_ok_txns %d", okTxns, cfg.minOkTxns)
		return report
	}
	sort.SliceStable(hist, func(i, j int) bool { return hist[i].Index < hist[j].Index })
	res := elle.Check(hist, elle.Options{
		ConsistencyModels:  cfg.models,
		CycleSearchTimeout: cfg.cycleSearchTimeout,
	})
	report.Valid = res.Valid
	report.Unknown = res.Unknown
	report.Stats = res.Stats
	report.Explain = elle.Explain(res)
	report.Anomalies = anomalyJSON(res.Anomalies)
	for _, m := range res.NotModels {
		report.NotModels = append(report.NotModels, string(m))
	}
	report.Kinds = anomalyKinds(res)
	report.Proof = shortestListAppendProof(res)
	if res.Unknown && report.Proof == "" {
		report.Proof = res.UnknownReason
	}
	return report
}

func anomalyJSON(in map[elle.AnomalyKind][]elle.Anomaly) map[string][]elle.Anomaly {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string][]elle.Anomaly, len(in))
	for k, v := range in {
		if len(v) == 0 {
			continue
		}
		out[string(k)] = v
	}
	return out
}

func anomalyKinds(res elle.Result) []string {
	var out []string
	for k, v := range res.Anomalies {
		if len(v) > 0 {
			out = append(out, string(k))
		}
	}
	return out
}

func shortestListAppendProof(res elle.Result) string {
	bestLen := int(^uint(0) >> 1)
	best := ""
	for _, list := range res.Anomalies {
		for _, a := range list {
			if len(a.Cycle) == 0 {
				if best == "" && a.Detail != "" {
					best = a.Detail
				}
				continue
			}
			if len(a.Cycle) < bestLen {
				bestLen = len(a.Cycle)
				best = elle.ExplainCycle(a.Cycle)
			}
		}
	}
	return best
}

func (y *YAMLAdapter) checkListAppend(t *BaseTrial) CheckResult {
	y.ensureListAppendStopped(t)
	raw, ok := t.Data()["list_append"]
	if !ok {
		// Control runs call CheckNamed without starting list_append workers.
		return CheckResult{}
	}
	rep, _ := raw.(ListAppendReport)
	cr := CheckResult{Evidence: rep.OkTxns, Summary: rep.Proof}
	if rep.Proof != "" {
		cr.Problems = []error{fmt.Errorf("%s", rep.Proof)}
	}
	switch {
	case rep.Unknown:
		cr.Verdict = verdictIsolationUnknown
		cr.Reason = reasonIsolationUnknown
		if strings.Contains(rep.Proof, "min_ok_txns") {
			cr.Reason = reasonMinOkTxns
		} else if strings.Contains(rep.Proof, "timeout") || rep.Stats.TimedOutSCCs > 0 {
			cr.Reason = reasonCycleSearchTimeout
		}
		return cr
	case !rep.Valid:
		cr.Verdict = verdictIsolationViolation
		cr.Reason = reasonIsolationViolation
		return cr
	default:
		cr.Verdict = "PASS"
		cr.Problems = nil
		return cr
	}
}

func mergeListAppend(primary, la CheckResult) CheckResult {
	if la.Verdict == "" {
		return primary
	}
	acks := primary.Evidence + la.Evidence
	switch primary.Verdict {
	case "NONLINEARIZABLE", "LOST WRITE", "FAIL":
		primary.Evidence = acks
		return primary
	}
	if la.Verdict == verdictIsolationViolation {
		la.Evidence = acks
		la.Problems = append(la.Problems, primary.Problems...)
		return la
	}
	if la.Verdict == verdictIsolationUnknown {
		if primary.Verdict == "" || primary.Verdict == "PASS" || primary.Verdict == "UNKNOWN" || primary.Verdict == "UNAVAILABLE" || primary.Verdict == verdictIsolationUnknown {
			la.Evidence = acks
			if primary.Verdict != "" && primary.Verdict != "PASS" {
				la.Problems = append(la.Problems, primary.Problems...)
			}
			return la
		}
		primary.Evidence = acks
		return primary
	}
	primary.Evidence = acks
	return primary
}

func cloneElleMops(in []elle.MicroOp) []elle.MicroOp {
	out := make([]elle.MicroOp, len(in))
	for i, m := range in {
		out[i] = m
		if m.Read != nil {
			out[i].Read = append([]int64(nil), m.Read...)
		}
	}
	return out
}

func writeListAppendBundle(dir string, facts replayFacts) error {
	if !facts.HasListAppend {
		return nil
	}
	hist, err := encodeJepsenHistory(facts.ListAppendHistory)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "list_append_history.json"), hist, 0o644); err != nil {
		return err
	}
	body, err := json.MarshalIndent(facts.ListAppend, "", "  ")
	if err != nil {
		return err
	}
	body = append(body, '\n')
	return os.WriteFile(filepath.Join(dir, "list_append.json"), body, 0o644)
}

func encodeJepsenHistory(ops []elle.Op) ([]byte, error) {
	type row struct {
		Type    string `json:"type"`
		F       string `json:"f"`
		Process int    `json:"process"`
		Index   int    `json:"index"`
		Value   []any  `json:"value"`
	}
	out := make([]row, 0, len(ops))
	for _, op := range ops {
		val := make([]any, 0, len(op.Value))
		for _, mop := range op.Value {
			if mop.Kind == elle.MicroRead {
				var rd any
				if mop.Read != nil {
					rd = mop.Read
				}
				val = append(val, []any{"r", mop.Key, rd})
				continue
			}
			val = append(val, []any{"append", mop.Key, mop.Append})
		}
		out = append(out, row{Type: string(op.Type), F: "txn", Process: op.Process, Index: op.Index, Value: val})
	}
	body, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(body, '\n'), nil
}

func loadListAppendBundle(dir string) (ListAppendReport, []elle.Op, error) {
	var report ListAppendReport
	body, err := os.ReadFile(filepath.Join(dir, "list_append.json"))
	if err != nil {
		return report, nil, err
	}
	if err := json.Unmarshal(body, &report); err != nil {
		return report, nil, err
	}
	hf, err := os.Open(filepath.Join(dir, "list_append_history.json"))
	if err != nil {
		return report, nil, err
	}
	defer hf.Close()
	hist, err := elle.ParseJSONHistory(hf)
	return report, hist, err
}

func overlappingAnomaly(want, got []string) bool {
	if len(want) == 0 {
		return len(got) > 0
	}
	seen := make(map[string]struct{}, len(got))
	for _, k := range got {
		seen[k] = struct{}{}
	}
	for _, k := range want {
		if _, ok := seen[k]; ok {
			return true
		}
	}
	return false
}

func listAppendMarkdown(proof string, notModels []string) string {
	proof = strings.ReplaceAll(proof, "\n", " ")
	proof = strings.ReplaceAll(proof, "|", "\\|")
	proof = strings.ReplaceAll(proof, "`", "'")
	models := strings.Join(notModels, ", ")
	models = strings.ReplaceAll(models, "|", "\\|")
	models = strings.ReplaceAll(models, "`", "'")
	if proof == "" && models == "" {
		return ""
	}
	if models == "" {
		return proof
	}
	if proof == "" {
		return "not_models: " + models
	}
	return proof + " not_models: " + models
}
