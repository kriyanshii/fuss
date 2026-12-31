package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/kriyanshii/fuss/history"
)

// workloadSettle is how long to wait after cancelling workers so an
// in-flight server-side commit can finish before read-back.
const workloadSettle = 200 * time.Millisecond

// ExecOpInfoExitCode is the explicit exit status an exec_op adapter returns to
// classify a mutating operation as indeterminate (history.StatusInfo) without
// blocking until workload.timeout.
const ExecOpInfoExitCode = 120

// EnvInfoExitCode is exported to exec_op subprocesses with ExecOpInfoExitCode.
const EnvInfoExitCode = "FUSS_INFO_EXIT_CODE"

const (
	execStderrCaptureLimit = 4096
	execDetailMaxBytes     = 512
)

func (y *YAMLAdapter) workloadActive() bool {
	return strings.TrimSpace(y.cfg.Workload.Driver) != ""
}

func (y *YAMLAdapter) historyChecks() bool {
	c := y.cfg.Check
	return c.Porcupine != nil || c.Set != nil || c.Eventually != nil || c.VerifyAcks.enabled()
}

func (w yamlWorkload) isBank() bool {
	return w.Driver == "exec_op" && w.Exec.Mode == "bank"
}

func s3KVHasChecker(cfg *yamlTarget) bool {
	if cfg.Check.Porcupine != nil {
		return true
	}
	for _, p := range cfg.Properties.Always {
		if p.Porcupine != nil {
			return true
		}
	}
	return false
}

func validateWorkload(path string, cfg *yamlTarget) error {
	checkers := cfg.Check.Porcupine != nil || cfg.Check.Set != nil || cfg.Check.Eventually != nil || cfg.Check.VerifyAcks.enabled()
	w := &cfg.Workload
	if w.Exec.Mode == "" && (w.Exec.TransferCmd != nil || w.Exec.ReadAllCmd != nil) {
		w.Exec.Mode = "bank"
	}
	if w.Exec.Mode != "" && !w.isBank() {
		return fmt.Errorf("target-config %s: workload.exec.mode %q requires exec_op with mode bank", path, w.Exec.Mode)
	}
	if checkers && strings.TrimSpace(w.Driver) == "" {
		return fmt.Errorf("target-config %s: porcupine, set, eventually_available, and verify_acks require workload.driver", path)
	}
	if err := validatePipeOnlyFields(path, w); err != nil {
		return err
	}
	if strings.TrimSpace(w.Driver) == "" {
		return nil
	}
	switch w.Driver {
	case "http_kv", "exec_op", "resp_kv", "pipe_kv", "pipe_op", "s3_kv":
	default:
		return fmt.Errorf("target-config %s: workload.driver %q not supported (http_kv, exec_op, resp_kv, pipe_kv, pipe_op, or s3_kv)", path, w.Driver)
	}
	if !cfg.Nemesis.active() {
		return fmt.Errorf("target-config %s: workload.driver requires nemesis", path)
	}
	if w.Workers <= 0 {
		w.Workers = 1
	}
	if w.Workers > 1024 {
		return fmt.Errorf("target-config %s: workload.workers %d is too large", path, w.Workers)
	}
	keyspaceExplicit := w.Keyspace > 0
	if w.Keyspace <= 0 {
		w.Keyspace = 1
	}
	if w.MaxInFlightPerKey < 0 {
		return fmt.Errorf("target-config %s: workload.max_in_flight_per_key must be >= 0, got %d", path, w.MaxInFlightPerKey)
	}
	if w.Rate <= 0 {
		w.Rate = 10
	}
	if strings.TrimSpace(w.Timeout) == "" {
		if isPipeDriver(w.Driver) {
			w.timeout = pipeDefaultOpTimeout
		} else if w.Driver == "s3_kv" {
			w.timeout = 3 * time.Second
		} else {
			w.timeout = 200 * time.Millisecond
		}
	} else {
		d, err := time.ParseDuration(w.Timeout)
		if err != nil || d <= 0 {
			return fmt.Errorf("target-config %s: workload.timeout %q", path, w.Timeout)
		}
		w.timeout = d
	}
	if isPipeDriver(w.Driver) {
		if err := validatePipeWorkload(path, w); err != nil {
			return err
		}
	}
	switch w.Driver {
	case "http_kv":
		if strings.TrimSpace(w.Targets) == "" {
			return fmt.Errorf("target-config %s: workload.targets is required", path)
		}
		if w.Put.URL == "" && w.Get.URL == "" && w.Cas.URL == "" && w.VCas.URL == "" {
			return fmt.Errorf("target-config %s: http_kv needs a put, get, cas, or vcas template", path)
		}
	case "resp_kv":
		if strings.TrimSpace(w.Targets) == "" {
			return fmt.Errorf("target-config %s: workload.targets is required", path)
		}
	case "s3_kv":
		if strings.TrimSpace(w.Targets) == "" {
			return fmt.Errorf("target-config %s: workload.targets is required", path)
		}
		if strings.TrimSpace(w.S3.Bucket) == "" || strings.TrimSpace(w.S3.AccessKey) == "" || strings.TrimSpace(w.S3.SecretKey) == "" {
			return fmt.Errorf("target-config %s: s3_kv requires workload.s3.bucket, access_key, and secret_key", path)
		}
		if !s3KVHasChecker(cfg) {
			return fmt.Errorf("target-config %s: s3_kv requires check.porcupine or properties.always porcupine", path)
		}
		if w.S3.KeyCount <= 0 {
			if keyspaceExplicit {
				w.S3.KeyCount = w.Keyspace
			} else {
				w.S3.KeyCount = 6
			}
		}
	case "exec_op":
		hasKVCommands := len(w.Exec.Command)+len(w.Exec.Put)+len(w.Exec.Get)+len(w.Exec.Cas) > 0
		if w.isBank() {
			if len(w.Exec.TransferCmd) == 0 || strings.TrimSpace(w.Exec.TransferCmd[0]) == "" ||
				len(w.Exec.ReadAllCmd) == 0 || strings.TrimSpace(w.Exec.ReadAllCmd[0]) == "" {
				return fmt.Errorf("target-config %s: exec_op bank mode requires workload.exec.transfer_cmd and workload.exec.read_all_cmd", path)
			}
			if hasKVCommands {
				return fmt.Errorf("target-config %s: exec_op bank mode uses only transfer_cmd and read_all_cmd", path)
			}
			if strings.TrimSpace(w.Targets) == "" {
				w.Targets = "${client_addrs}"
			}
		} else if !hasKVCommands {
			return fmt.Errorf("target-config %s: exec_op needs a command", path)
		}
	}
	needsRead := cfg.Check.Porcupine != nil || cfg.Check.Set != nil
	if needsRead && w.Driver == "pipe_op" && cfg.Check.ListAppend != nil && cfg.Check.ListAppend.configured() {
		return fmt.Errorf("target-config %s: check.porcupine and check.set cannot be combined with workload.driver pipe_op and check.list_append", path)
	}
	if needsRead && w.Driver == "http_kv" && w.Get.URL == "" {
		return fmt.Errorf("target-config %s: porcupine and set need workload.get", path)
	}
	if needsRead && w.Driver == "exec_op" && len(w.Exec.Get) == 0 && len(w.Exec.Command) == 0 {
		return fmt.Errorf("target-config %s: porcupine and set need workload.exec.get", path)
	}
	if cfg.Check.Set != nil && w.Driver == "s3_kv" {
		return fmt.Errorf("target-config %s: check.set is not supported for s3_kv", path)
	}
	for _, call := range []yamlKVCall{w.Put, w.Get, w.Cas, w.VCas} {
		switch strings.TrimSpace(call.ValueEncoding) {
		case "", "base64":
		default:
			return fmt.Errorf("target-config %s: value_encoding %q (want base64)", path, call.ValueEncoding)
		}
		if call.ValueEncoding != "" && strings.TrimSpace(call.ValueFrom) == "" {
			return fmt.Errorf("target-config %s: value_encoding requires value_from", path)
		}
	}
	if p := cfg.Check.Porcupine; p != nil {
		if strings.TrimSpace(p.Timeout) == "" {
			p.timeout = 5 * time.Second
		} else {
			d, err := time.ParseDuration(p.Timeout)
			if err != nil || d < 0 {
				return fmt.Errorf("target-config %s: check.porcupine.timeout %q", path, p.Timeout)
			}
			p.timeout = d
		}
	}
	return nil
}

func (w yamlWorkload) opNames() []string {
	if w.isBank() {
		return []string{history.OpTransfer, history.OpReadAll}
	}
	var ops []string
	switch w.Driver {
	case "http_kv":
		if w.Put.URL != "" {
			ops = append(ops, history.OpPut)
		}
		if w.Get.URL != "" {
			ops = append(ops, history.OpGet)
		}
		if w.Cas.URL != "" {
			ops = append(ops, history.OpCas)
		}
		if w.VCas.URL != "" {
			ops = append(ops, history.OpVCas)
		}
	case "resp_kv":
		ops = append(ops, history.OpPut, history.OpGet)
	case "exec_op":
		if len(w.Exec.Put) > 0 || len(w.Exec.Command) > 0 {
			ops = append(ops, history.OpPut)
		}
		if len(w.Exec.Get) > 0 || len(w.Exec.Command) > 0 {
			ops = append(ops, history.OpGet)
		}
		if len(w.Exec.Cas) > 0 {
			ops = append(ops, history.OpCas)
		}
	case "pipe_kv", "pipe_op":
		ops = append(ops, history.OpPut, history.OpGet, history.OpCas)
	case "s3_kv":
		ops = append(ops, history.OpPut, history.OpGet, history.OpPutIfAbsent, history.OpPutIfMatch, history.OpDelete, history.OpListV2)
	}
	return ops
}

func validatePipeOnlyFields(path string, w *yamlWorkload) error {
	if w == nil || isPipeDriver(w.Driver) {
		return nil
	}
	if strings.TrimSpace(w.StartTimeout) != "" {
		return fmt.Errorf("target-config %s: workload.start_timeout requires pipe_kv or pipe_op", path)
	}
	if strings.TrimSpace(w.StopGrace) != "" {
		return fmt.Errorf("target-config %s: workload.stop_grace requires pipe_kv or pipe_op", path)
	}
	if w.MaxLineBytes != 0 {
		return fmt.Errorf("target-config %s: workload.max_line_bytes requires pipe_kv or pipe_op", path)
	}
	if len(w.Cmd) > 0 {
		return fmt.Errorf("target-config %s: workload.cmd requires pipe_kv or pipe_op", path)
	}
	if len(w.Env) > 0 {
		return fmt.Errorf("target-config %s: workload.env requires pipe_kv or pipe_op", path)
	}
	return nil
}

func validatePipeWorkload(path string, w *yamlWorkload) error {
	if len(w.Cmd) == 0 || strings.TrimSpace(w.Cmd[0]) == "" {
		return fmt.Errorf("target-config %s: workload.cmd is required for %s", path, w.Driver)
	}
	if strings.TrimSpace(w.StartTimeout) == "" {
		w.startTimeout = pipeDefaultStartTimeout
	} else {
		d, err := time.ParseDuration(w.StartTimeout)
		if err != nil || d <= 0 {
			return fmt.Errorf("target-config %s: workload.start_timeout %q must be > 0", path, w.StartTimeout)
		}
		w.startTimeout = d
	}
	if strings.TrimSpace(w.StopGrace) == "" {
		w.stopGrace = pipeDefaultStopGrace
	} else {
		d, err := time.ParseDuration(w.StopGrace)
		if err != nil || d <= 0 {
			return fmt.Errorf("target-config %s: workload.stop_grace %q must be > 0", path, w.StopGrace)
		}
		w.stopGrace = d
	}
	if w.MaxLineBytes == 0 {
		w.maxLineBytes = pipeDefaultMaxLineBytes
	} else if w.MaxLineBytes < pipeMinLineBytes {
		return fmt.Errorf("target-config %s: workload.max_line_bytes must be >= %d", path, pipeMinLineBytes)
	} else {
		w.maxLineBytes = w.MaxLineBytes
	}
	return nil
}

func (w yamlWorkload) pipeConfig() PipeConfig {
	return PipeConfig{
		Cmd:          append([]string(nil), w.Cmd...),
		Env:          w.Env,
		StartTimeout: w.startTimeout,
		OpTimeout:    w.timeout,
		StopGrace:    w.stopGrace,
		MaxLineBytes: w.maxLineBytes,
	}.withDefaults()
}

func (y *YAMLAdapter) pipeConfig() PipeConfig {
	cfg := y.cfg.Workload.pipeConfig()
	cfg.Cmd = y.anchorArgv(cfg.Cmd)
	return cfg
}

func clientTrialVars(rt *topologyRuntime) map[string]string {
	if rt == nil {
		return map[string]string{}
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	n := len(rt.ClientPorts)
	if len(rt.ClientProxies) > n {
		n = len(rt.ClientProxies)
	}
	if len(rt.specs) > n {
		n = len(rt.specs)
	}
	m := map[string]string{}
	for i, addr := range rt.NodeProxies {
		m["node_proxy_addr_"+strconv.Itoa(i)] = addr
	}
	roleBased := false
	for _, s := range rt.specs {
		if s.Role != "" {
			roleBased = true
			break
		}
	}
	addrs := make([]string, 0, n)
	for i := 0; i < n; i++ {
		var spec topologyNodeSpec
		if i < len(rt.specs) {
			spec = rt.specs[i]
		}
		nodePort := 0
		if i < len(rt.NodePorts) {
			nodePort = rt.NodePorts[i]
		} else if i < len(rt.Nodes) && rt.Nodes[i] != nil {
			nodePort = rt.Nodes[i].Port
		}
		if spec.ID != "" && nodePort > 0 {
			m["addr_"+spec.ID] = "127.0.0.1:" + strconv.Itoa(nodePort)
		}
		addr := ""
		if i < len(rt.ClientProxies) && rt.ClientProxies[i] != "" {
			addr = rt.ClientProxies[i]
		} else if i < len(rt.ClientPorts) && rt.ClientPorts[i] > 0 {
			addr = "127.0.0.1:" + strconv.Itoa(rt.ClientPorts[i])
		} else if roleBased && nodePort > 0 {
			addr = "127.0.0.1:" + strconv.Itoa(nodePort)
		}
		if addr == "" {
			continue
		}
		m["client_addr_"+strconv.Itoa(i)] = addr
		if spec.ID != "" {
			m["client_addr_"+spec.ID] = addr
		}
		if !spec.Sidecar {
			addrs = append(addrs, addr)
		}
	}
	m["client_addrs"] = strings.Join(addrs, ",")
	return m
}

func (y *YAMLAdapter) workloadVars(t *BaseTrial, rt *topologyRuntime) map[string]string {
	vars := y.vars(t, "")
	for k, v := range clientTrialVars(rt) {
		vars[k] = v
	}
	return vars
}

func expandWorkload(s string, vars map[string]string) string {
	s = expandTemplates(s, vars)
	for _, k := range []string{"target", "key", "value", "old", "op", "process", "key_b64", "value_b64", "old_b64", "expected_version"} {
		s = strings.ReplaceAll(s, "${"+k+"}", vars[k])
	}
	return s
}

func addKVEncodings(vars map[string]string) {
	if vars == nil {
		return
	}
	vars["key_b64"] = base64.StdEncoding.EncodeToString([]byte(vars["key"]))
	vars["value_b64"] = base64.StdEncoding.EncodeToString([]byte(vars["value"]))
	vars["old_b64"] = base64.StdEncoding.EncodeToString([]byte(vars["old"]))
}

func splitTargets(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// startWorkload runs workers from now until stop. Each worker's RNG is
// derived from the trial RNG, so the op stream replays with the seed.
// The caller must invoke this only when a driver is configured: deriving
// here consumes the trial RNG before nemesis actions draw their targets.
func (y *YAMLAdapter) startWorkload(t *BaseTrial, rt *topologyRuntime, rng *rand.Rand, origin time.Time) (func(), error) {
	if !y.workloadActive() {
		return func() {}, nil
	}
	if rng == nil {
		return nil, fmt.Errorf("workload: trial rng is missing")
	}
	spec := y.cfg.Workload
	ops := spec.opNames()
	pipeListAppend := spec.Driver == "pipe_op" && y.listAppendEnabled()
	if len(ops) == 0 && !pipeListAppend {
		return nil, fmt.Errorf("workload: no operations configured")
	}
	base := y.workloadVars(t, rt)
	targets := splitTargets(expandWorkload(spec.Targets, base))
	if spec.Driver == "s3_kv" {
		return y.startS3Workload(t, rt, rng, origin, targets)
	}
	if (spec.Driver == "http_kv" || spec.Driver == "resp_kv") && len(targets) == 0 {
		return nil, fmt.Errorf("workload: no targets from %q", spec.Targets)
	}
	if spec.Driver == "exec_op" && strings.TrimSpace(spec.Targets) != "" && len(targets) == 0 {
		return nil, fmt.Errorf("workload: no targets from %q", spec.Targets)
	}
	if isPipeDriver(spec.Driver) && strings.TrimSpace(spec.Targets) == "" {
		spec.Targets = "${client_addrs}"
		targets = splitTargets(expandWorkload(spec.Targets, base))
	}
	if isPipeDriver(spec.Driver) && strings.TrimSpace(spec.Targets) != "" && len(targets) == 0 {
		return nil, fmt.Errorf("workload: no targets from %q", spec.Targets)
	}
	if len(targets) == 0 {
		targets = []string{""}
	}
	var pool *pipePool
	if isPipeDriver(spec.Driver) {
		cfg := y.pipeConfig()
		cfg.Cmd = expandPipeCmd(cfg.Cmd, base)
		cfg.Env = expandPipeEnv(cfg.Env, base)
		var err error
		pool, err = startPipePool(cfg, spec.Workers, targets)
		if err != nil {
			return nil, fmt.Errorf("workload: %w", err)
		}
		t.Data()["pipe_pool"] = pool
		if pipeListAppend {
			var once sync.Once
			stop := func() {
				once.Do(func() {
					_ = pool.Close()
					if err := pool.Fatal(); err != nil {
						t.Data()["pipe_fatal"] = err
					}
				})
			}
			return stop, nil
		}
	}
	log := history.NewLog(origin)
	t.Data()["history"] = log
	t.Data()["workload_targets"] = targets
	limiter := newKeyLimiter(spec.MaxInFlightPerKey)
	keys := kvKeyNames(spec.Keyspace)
	client := &http.Client{Timeout: spec.timeout}
	ctx, cancel := context.WithCancel(t.Context())
	if pool != nil {
		pool.setCancel(cancel)
	}
	var wg sync.WaitGroup
	interval := time.Duration(float64(time.Second) / spec.Rate)
	if interval <= 0 {
		interval = time.Microsecond
	}
	tokens := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				select {
				case tokens <- struct{}{}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	for i := 0; i < spec.Workers; i++ {
		process := i + 1
		slot := i
		if pool != nil {
			process = pool.PID(slot)
		}
		wr := deriveRand(rng)
		wg.Add(1)
		go func(process int, slot int, wr *rand.Rand) {
			defer wg.Done()
			w := &opRunner{
				process:  process,
				rng:      wr,
				log:      log,
				keyspace: spec.Keyspace,
				keys:     keys,
				limiter:  limiter,
				ops:      ops,
				targets:  targets,
				timeout:  spec.timeout,
				last:     map[string]string{},
				versions: map[string]int64{},
				invokeDetail: func(ctx context.Context, op, key, value, old, target string, expectedVersion int64) (string, string, bool, *int64, string) {
					if pool != nil {
						status, got, absent, detail := pool.kv(ctx, slot, op, key, value, old, target)
						return status, got, absent, nil, detail
					}
					return y.doOpDetail(ctx, base, client, op, key, value, old, target, process, expectedVersion)
				},
			}
			if pool != nil {
				w.refreshProcess = func() int { return pool.PID(slot) }
			}
			if spec.isBank() {
				w.bankAccounts = spec.bankAccounts
				w.invokeBank = func(ctx context.Context, op history.OpRecord) history.OpRecord {
					return y.runBankOp(ctx, base, log, op)
				}
			}
			w.loop(ctx, tokens)
		}(process, slot, wr)
	}
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			wg.Wait()
			if pool != nil {
				_ = pool.Close()
				if err := pool.Fatal(); err != nil {
					t.Data()["pipe_fatal"] = err
				}
			}
			time.Sleep(workloadSettle)
		})
	}
	return stop, nil
}

type opRunner struct {
	process        int
	rng            *rand.Rand
	log            *history.Log
	keyspace       int
	keys           []string
	limiter        *keyLimiter
	ops            []string
	targets        []string
	timeout        time.Duration
	last           map[string]string
	versions       map[string]int64
	seq            int
	invoke         func(ctx context.Context, op, key, value, old, target string, expectedVersion int64) (status, got string, absent bool, version *int64)
	invokeDetail   func(ctx context.Context, op, key, value, old, target string, expectedVersion int64) (status, got string, absent bool, version *int64, detail string)
	refreshProcess func() int
	bankAccounts   int
	invokeBank     func(context.Context, history.OpRecord) history.OpRecord
}

func (w *opRunner) loop(ctx context.Context, tokens <-chan struct{}) {
	first := true
	for {
		select {
		case <-ctx.Done():
			return
		case <-tokens:
			if ctx.Err() != nil {
				return
			}
			force, pin := false, ""
			if first && w.process == 1 && w.hasOp(history.OpPut) {
				force = true
				if len(w.targets) > 0 {
					pin = w.targets[0]
				}
			}
			first = false
			w.once(ctx, force, pin)
		}
	}
}

func (w *opRunner) hasOp(name string) bool {
	for _, op := range w.ops {
		if op == name {
			return true
		}
	}
	return false
}

func (w *opRunner) once(ctx context.Context, forcePut bool, pinTarget string) {
	if w.invokeBank != nil {
		w.bankOnce(ctx)
		return
	}
	if ctx.Err() != nil || len(w.ops) == 0 || len(w.targets) == 0 || w.keyspace <= 0 {
		return
	}
	op := w.ops[w.rng.Intn(len(w.ops))]
	if forcePut {
		op = history.OpPut
	}
	start := w.rng.Intn(w.keyspace)
	keys := w.keys
	if len(keys) != w.keyspace {
		keys = kvKeyNames(w.keyspace)
	}
	key, release, acquired := acquireHotKey(ctx, w.limiter, keys, start)
	if !acquired {
		return
	}
	defer release()
	value := fmt.Sprintf("v%d-%d", w.process, w.seq)
	w.seq++
	target := w.targets[w.rng.Intn(len(w.targets))]
	if pinTarget != "" {
		target = pinTarget
	}
	old := w.last[key]
	expectedVersion := w.versions[key]
	call := w.log.Now()
	reqCtx, cancel := context.WithTimeout(ctx, w.timeout)
	var status, got, detail string
	var absent bool
	var version *int64
	if w.invokeDetail != nil {
		status, got, absent, version, detail = w.invokeDetail(reqCtx, op, key, value, old, target, expectedVersion)
	} else {
		status, got, absent, version = w.invoke(reqCtx, op, key, value, old, target, expectedVersion)
	}
	cancel()
	ret := w.log.Now()
	recVal := value
	found := false
	if op == history.OpGet {
		recVal = got
		if absent || status != history.StatusOK {
			recVal = ""
		} else {
			found = true
		}
	}
	if status == history.StatusOK {
		if op == history.OpPut || op == history.OpCas || op == history.OpVCas {
			w.last[key] = value
		}
		if version != nil {
			w.versions[key] = *version
		} else if op == history.OpGet && absent {
			delete(w.versions, key)
		}
	}
	rec := history.OpRecord{
		Process:  w.process,
		Op:       op,
		Key:      key,
		Value:    recVal,
		Found:    found,
		Target:   target,
		CallNS:   call,
		ReturnNS: ret,
		Status:   status,
		Version:  version,
	}
	if status != history.StatusOK && detail != "" {
		rec.Error = detail
	}
	if op == history.OpCas {
		rec.OldValue = old
	}
	if op == history.OpVCas {
		rec.ExpectedVersion = &expectedVersion
	}
	w.log.Append(rec)
	if w.refreshProcess != nil {
		w.process = w.refreshProcess()
	}
}

func (w *opRunner) bankOnce(ctx context.Context) {
	op := history.OpRecord{
		Process: w.process,
		Target:  w.targets[w.rng.Intn(len(w.targets))],
		Op:      history.OpReadAll,
	}
	if w.seq%2 == 0 {
		from := w.rng.Intn(w.bankAccounts)
		to := w.rng.Intn(w.bankAccounts - 1)
		if to >= from {
			to++
		}
		op.Op = history.OpTransfer
		op.From = "a" + strconv.Itoa(from)
		op.To = "a" + strconv.Itoa(to)
		op.Amount = int64(1 + w.rng.Intn(5))
	}
	w.seq++
	w.log.Append(w.invokeBank(ctx, op))
}

func (y *YAMLAdapter) runBankOp(ctx context.Context, base map[string]string, log *history.Log, op history.OpRecord) history.OpRecord {
	w := y.cfg.Workload
	vars := maps.Clone(base)
	vars["target"] = op.Target
	vars["op"] = op.Op
	vars["process"] = strconv.Itoa(op.Process)
	args := w.Exec.ReadAllCmd
	if op.Op == history.OpTransfer {
		args = w.Exec.TransferCmd
	}
	args = y.anchorArgv(expandStringList(args, vars))
	if op.Op == history.OpTransfer {
		replace := strings.NewReplacer("${from}", op.From, "${to}", op.To, "${amount}", strconv.FormatInt(op.Amount, 10))
		for i, arg := range args {
			args[i] = replace.Replace(arg)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	op.CallNS = log.Now()
	status, output, _, detail := applyExecOpWithDetail(ctx, args, op.Op)
	op.ReturnNS = log.Now()
	op.Status = status
	if op.Status != history.StatusOK && detail != "" {
		op.Error = detail
	}
	if op.Op == history.OpReadAll && op.Status == history.StatusOK {
		op.Balances = decodeBankBalances(output)
		if op.Balances == nil {
			op.Status = history.StatusFail
		}
	}
	return op
}

func decodeBankBalances(output string) map[string]int64 {
	var raw map[string]*int64
	if err := json.Unmarshal([]byte(output), &raw); err != nil || raw == nil {
		return nil
	}
	balances := make(map[string]int64, len(raw))
	for key, balance := range raw {
		if balance == nil {
			return nil
		}
		balances[key] = *balance
	}
	return balances
}

func (y *YAMLAdapter) doOp(ctx context.Context, base map[string]string, client *http.Client, op, key, value, old, target string, process int, expectedVersion int64) (string, string, bool, *int64) {
	status, got, absent, version, _ := y.doOpDetail(ctx, base, client, op, key, value, old, target, process, expectedVersion)
	return status, got, absent, version
}

func (y *YAMLAdapter) doOpDetail(ctx context.Context, base map[string]string, client *http.Client, op, key, value, old, target string, process int, expectedVersion int64) (string, string, bool, *int64, string) {
	vars := maps.Clone(base)
	if vars == nil {
		vars = map[string]string{}
	}
	vars["target"] = target
	vars["key"] = key
	vars["value"] = value
	vars["old"] = old
	vars["op"] = op
	vars["process"] = strconv.Itoa(process)
	if op == history.OpVCas {
		vars["expected_version"] = strconv.FormatInt(expectedVersion, 10)
	}
	addKVEncodings(vars)
	if y.cfg.Workload.Driver == "exec_op" {
		status, value, absent, detail := applyExecOpWithDetail(ctx, y.execArgs(op, vars), op)
		return status, value, absent, nil, detail
	}
	if y.cfg.Workload.Driver == "resp_kv" {
		infoSubstrs := append(
			expandStringList(y.cfg.Workload.InfoOnErrorContains, vars),
			expandStringList(y.cfg.Workload.Put.InfoOnErrorContains, vars)...,
		)
		status, got, absent := applyRESPOp(ctx, target, op, key, value, y.cfg.Workload.timeout, infoSubstrs)
		return status, got, absent, nil, ""
	}
	spec := y.cfg.Workload.Put
	switch op {
	case history.OpGet:
		spec = y.cfg.Workload.Get
	case history.OpCas:
		spec = y.cfg.Workload.Cas
	case history.OpVCas:
		spec = y.cfg.Workload.VCas
	}
	method := spec.Method
	if method == "" {
		switch op {
		case history.OpGet:
			method = http.MethodGet
		case history.OpCas, history.OpVCas:
			method = http.MethodPost
		default:
			method = http.MethodPut
		}
	}
	headers := make(map[string]string, len(spec.Headers))
	for k, v := range spec.Headers {
		headers[k] = expandWorkload(v, vars)
	}
	status, got, absent, version := applyHTTPCall(ctx, client, httpCall{
		Method:              method,
		URL:                 expandWorkload(spec.URL, vars),
		Body:                expandWorkload(spec.Body, vars),
		Headers:             headers,
		ValueFrom:           expandWorkload(spec.ValueFrom, vars),
		VersionFrom:         expandWorkload(spec.VersionFrom, vars),
		ValueEncoding:       spec.ValueEncoding,
		ErrorFrom:           expandStringList(spec.ErrorFrom, vars),
		InfoOnErrorContains: expandStringList(spec.InfoOnErrorContains, vars),
	}, op)
	return status, got, absent, version, ""
}

func expandStringList(in []string, vars map[string]string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = expandWorkload(s, vars)
	}
	return out
}

func (y *YAMLAdapter) execArgs(op string, vars map[string]string) []string {
	spec := y.cfg.Workload.Exec
	var argv []string
	switch op {
	case history.OpPut:
		argv = spec.Put
	case history.OpGet:
		argv = spec.Get
	case history.OpCas:
		argv = spec.Cas
	}
	if len(argv) == 0 {
		argv = spec.Command
	}
	out := make([]string, len(argv))
	for i, a := range argv {
		out[i] = expandWorkload(a, vars)
	}
	return y.anchorArgv(out)
}

// workloadExecArgv0 lists configured exec_op command argv[0] values with their
// YAML field names for preflight checks.
func (y *YAMLAdapter) workloadExecArgv0() [][2]string {
	if y.cfg.Workload.Driver != "exec_op" {
		return nil
	}
	e := y.cfg.Workload.Exec
	var out [][2]string
	add := func(field string, argv []string) {
		if len(argv) == 0 {
			return
		}
		a := strings.TrimSpace(argv[0])
		if a == "" {
			return
		}
		out = append(out, [2]string{field, a})
	}
	add("workload.exec.command", e.Command)
	add("workload.exec.put", e.Put)
	add("workload.exec.get", e.Get)
	add("workload.exec.cas", e.Cas)
	add("workload.exec.transfer_cmd", e.TransferCmd)
	add("workload.exec.read_all_cmd", e.ReadAllCmd)
	return out
}

// preflightWorkloadExecs fails before cluster start when an exec_op argv[0]
// cannot be resolved the same way applyExecOp will (cwd, scenario ancestors,
// PATH, or next to fuss). argv[0] values containing "{{" are skipped
// (runtime templates).
func (y *YAMLAdapter) preflightWorkloadExecs() error {
	for _, item := range y.workloadExecArgv0() {
		if err := y.preflightWorkloadExecutable(item[0], item[1]); err != nil {
			return err
		}
	}
	return nil
}

// preflightWorkloadExecutable validates one workload argv[0] with the same
// scenario-relative fallback used at execution time, then exec.LookPath.
func (y *YAMLAdapter) preflightWorkloadExecutable(field, argv0 string) error {
	if argv0 == "" || strings.Contains(argv0, "{{") {
		return nil
	}
	resolved := anchorYAMLRelative(argv0, y.scenarioPath())
	if _, err := exec.LookPath(resolved); err != nil {
		cwd, cwdErr := os.Getwd()
		if cwdErr != nil {
			cwd = "<unknown>"
		}
		return fmt.Errorf("%s: executable %q not available (cwd %s): %w; copy the script into the bundle directory or place it on PATH", field, argv0, cwd, err)
	}
	return nil
}

// httpCall is one http_kv request. ValueFrom and VersionFrom are dotted JSON
// paths (kvs.0.value). ValueEncoding base64 decodes the value. ErrorFrom is one
// or more dotted paths. On a 2xx body, a present value at any path is a
// refusal (fail): a non-empty string, any finite number, true, a non-empty
// array, or a non-empty object. A missing path, null, "", or false is not
// an error. InfoOnErrorContains, when it matches that error text, records
// info instead of fail. Redirects are followed with the original method and
// body, including 301.
type httpCall struct {
	Method              string
	URL                 string
	Body                string
	Headers             map[string]string
	ValueFrom           string
	VersionFrom         string
	ValueEncoding       string
	ErrorFrom           []string
	InfoOnErrorContains []string
}

const httpRedirectHops = 5

// applyHTTPOp maps transport errors (timeout, EOF, reset, refused) to info
// and a received status line through ClassifyHTTP. A 5xx on a write is
// info there, so a Raft server that answers 500 after the write may have
// committed is not recorded as a definite failure. info_on_error_contains
// still applies to a 2xx body; a 5xx write is already info.
func applyHTTPOp(ctx context.Context, client *http.Client, method, url, body, op string) (status, value string, absent bool) {
	status, value, absent, _ = applyHTTPCall(ctx, client, httpCall{Method: method, URL: url, Body: body}, op)
	return
}

func applyHTTPCall(ctx context.Context, client *http.Client, call httpCall, op string) (status, value string, absent bool, version *int64) {
	if client == nil {
		client = &http.Client{}
	}
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	resp, err := doHTTPFollow(ctx, &c, call)
	if err != nil {
		return history.StatusInfo, "", false, nil
	}
	defer resp.Body.Close()
	status, absent = history.ClassifyHTTP(op, resp.StatusCode)
	buf, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if status != history.StatusOK {
		return status, "", absent, nil
	}
	needJSON := len(call.ErrorFrom) > 0 || call.VersionFrom != "" || (op == history.OpGet && call.ValueFrom != "")
	if readErr != nil && (op == history.OpGet || needJSON) {
		return history.StatusInfo, "", false, nil
	}
	var doc any
	if !absent && needJSON {
		if err := decodeHTTPBody(buf, call.VersionFrom != "", &doc); err != nil {
			return history.StatusInfo, "", false, nil
		}
		if errStatus, ok := httpErrorStatus(doc, call.ErrorFrom, call.InfoOnErrorContains); ok {
			return errStatus, "", false, nil
		}
	}
	if op == history.OpGet && !absent {
		if call.ValueFrom == "" {
			value = strings.TrimRight(string(buf), "\r\n")
		} else {
			value, _ = lookupJSON(doc, call.ValueFrom)
			if call.ValueEncoding == "base64" {
				decoded, err := base64.StdEncoding.DecodeString(value)
				if err != nil {
					return history.StatusInfo, "", false, nil
				}
				value = string(decoded)
			}
			absent = value == ""
		}
	}
	version, ok := httpResponseVersion(doc, call.VersionFrom, absent)
	if !ok {
		return history.StatusInfo, "", false, nil
	}
	return status, value, absent, version
}

func decodeHTTPBody(buf []byte, versioned bool, doc *any) error {
	if !versioned {
		return json.Unmarshal(buf, doc)
	}
	decoder := json.NewDecoder(bytes.NewReader(buf))
	decoder.UseNumber()
	if err := decoder.Decode(doc); err != nil {
		return err
	}
	if len(bytes.TrimSpace(buf[decoder.InputOffset():])) != 0 {
		return fmt.Errorf("trailing data after JSON response")
	}
	return nil
}

// An absent read can omit the version. Other successful calls with a
// configured path must return a version, so a malformed response is info.
func httpResponseVersion(doc any, path string, absent bool) (*int64, bool) {
	if path == "" {
		return nil, true
	}
	value, ok := walkJSON(doc, path)
	if !ok || value == nil {
		if absent {
			return new(int64), true
		}
		return nil, false
	}
	switch v := value.(type) {
	case json.Number:
		version, err := v.Int64()
		return &version, err == nil
	case string:
		version, err := strconv.ParseInt(v, 10, 64)
		return &version, err == nil
	default:
		return nil, false
	}
}

func doHTTPFollow(ctx context.Context, client *http.Client, call httpCall) (*http.Response, error) {
	next := call.URL
	var resp *http.Response
	for hop := 0; hop <= httpRedirectHops; hop++ {
		var rdr io.Reader
		if call.Body != "" {
			rdr = strings.NewReader(call.Body)
		}
		req, err := http.NewRequestWithContext(ctx, call.Method, next, rdr)
		if err != nil {
			return nil, err
		}
		for k, v := range call.Headers {
			req.Header.Set(k, v)
		}
		resp, err = client.Do(req)
		if err != nil {
			return nil, err
		}
		if hop == httpRedirectHops || !isRedirect(resp.StatusCode) {
			return resp, nil
		}
		loc := resp.Header.Get("Location")
		if loc == "" {
			return resp, nil
		}
		resp.Body.Close()
		resolved, err := resolveRedirect(next, loc)
		if err != nil {
			return nil, err
		}
		next = resolved
	}
	return resp, nil
}

func isRedirect(code int) bool {
	switch code {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	default:
		return false
	}
}

func resolveRedirect(current, location string) (string, error) {
	base, err := url.Parse(current)
	if err != nil {
		return "", err
	}
	ref, err := url.Parse(location)
	if err != nil {
		return "", err
	}
	return base.ResolveReference(ref).String(), nil
}

func lookupJSON(v any, path string) (string, bool) {
	cur, ok := walkJSON(v, path)
	if !ok {
		return "", false
	}
	return jsonScalar(cur)
}

// walkJSON returns the value at a dotted path. A missing path or a null
// along the path returns false. Array indexes are decimal segments.
func walkJSON(v any, path string) (any, bool) {
	cur := v
	for _, p := range strings.Split(path, ".") {
		if p == "" {
			return nil, false
		}
		if i, err := strconv.Atoi(p); err == nil {
			arr, ok := cur.([]any)
			if !ok || i < 0 || i >= len(arr) {
				return nil, false
			}
			cur = arr[i]
			continue
		}
		obj, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		next, ok := obj[p]
		if !ok || next == nil {
			return nil, false
		}
		cur = next
	}
	return cur, true
}

// httpErrorStatus classifies a 2xx JSON body. Any error_from path that holds
// a present error value makes the call fail. If that value's text contains
// one of infoSubstrs, the call is info instead.
func httpErrorStatus(doc any, paths, infoSubstrs []string) (string, bool) {
	matched := false
	info := false
	for _, path := range paths {
		path = strings.TrimSpace(path)
		if path == "" || !jsonPathIsError(doc, path) {
			continue
		}
		matched = true
		text := jsonErrorText(doc, path)
		for _, sub := range infoSubstrs {
			sub = strings.TrimSpace(sub)
			if sub != "" && strings.Contains(text, sub) {
				info = true
			}
		}
	}
	if !matched {
		return "", false
	}
	if info {
		return history.StatusInfo, true
	}
	return history.StatusFail, true
}

func jsonErrorText(doc any, path string) string {
	cur, ok := walkJSON(doc, path)
	if !ok || cur == nil {
		return ""
	}
	if s, ok := cur.(string); ok {
		return s
	}
	b, err := json.Marshal(cur)
	if err != nil {
		return ""
	}
	return string(b)
}

// Frozen YAML data-assertion matchers: jsonPathEquals, countMatchingFiles,
// waitFileContains, and matchYAMLRule live in yaml_target.go. Do not extend
// those matchers. New target-specific checks belong in an external worker
// or a check.convergence probe that can read FUSS_HISTORY_PATH.
//
// jsonPathIsError reports whether path holds a value that means the call
// was refused. null, "", false, an empty array, and an empty object do not.
func jsonPathIsError(v any, path string) bool {
	cur, ok := walkJSON(v, path)
	if !ok || cur == nil {
		return false
	}
	switch x := cur.(type) {
	case string:
		return x != ""
	case bool:
		return x
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return false
		}
		return true
	case json.Number:
		return true
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	default:
		return false
	}
}

func jsonScalar(v any) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case json.Number:
		return x.String(), true
	case bool:
		return strconv.FormatBool(x), true
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return "", false
		}
		if x == math.Trunc(x) && x >= math.MinInt64 && x <= math.MaxInt64 {
			return strconv.FormatInt(int64(x), 10), true
		}
		return strconv.FormatFloat(x, 'f', -1, 64), true
	default:
		return "", false
	}
}

type limitedBuffer struct {
	buf bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.max > 0 && l.buf.Len() < l.max {
		rem := l.max - l.buf.Len()
		if len(p) > rem {
			_, _ = l.buf.Write(p[:rem])
		} else {
			_, _ = l.buf.Write(p)
		}
	}
	return len(p), nil
}

func (l *limitedBuffer) String() string { return l.buf.String() }

func trimExecDetail(raw string) string {
	s := strings.Join(strings.Fields(raw), " ")
	if len(s) > execDetailMaxBytes {
		return s[:execDetailMaxBytes]
	}
	return s
}

func withEnvVar(env []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(env)+1)
	replaced := false
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			if !replaced {
				out = append(out, prefix+value)
				replaced = true
			}
			continue
		}
		out = append(out, kv)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}

// isMutatingExecOp reports whether op can mutate server state. Non-mutating
// reads (get, read_all) normalize both parent timeouts and explicit
// ExecOpInfoExitCode to StatusFail so failed reads never bloat indeterminate
// write search spaces.
func isMutatingExecOp(op string) bool {
	switch op {
	case history.OpGet, history.OpReadAll:
		return false
	default:
		return true
	}
}

func applyExecOp(ctx context.Context, args []string, op string) (status, value string, absent bool) {
	status, value, absent, _ = applyExecOpWithDetail(ctx, args, op)
	return status, value, absent
}

func applyExecOpWithDetail(ctx context.Context, args []string, op string) (status, value string, absent bool, detail string) {
	if len(args) == 0 || args[0] == "" {
		return history.StatusFail, "", false, ""
	}
	args = anchorArgv(args)
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Env = withEnvVar(os.Environ(), EnvInfoExitCode, strconv.Itoa(ExecOpInfoExitCode))
	// The shell is not the whole command. A cancelled op has to signal the
	// process group so a child such as nats does not outlive /bin/sh.
	// Cancel runs before Wait, while the pid is still this process.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	var stdout bytes.Buffer
	stderr := limitedBuffer{max: execStderrCaptureLimit}
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		if op == history.OpGet {
			v := strings.TrimRight(stdout.String(), "\r\n")
			if v == "" {
				return history.StatusOK, "", true, ""
			}
			return history.StatusOK, v, false, ""
		}
		if op == history.OpReadAll {
			return history.StatusOK, stdout.String(), false, ""
		}
		return history.StatusOK, "", false, ""
	}
	detail = trimExecDetail(stderr.String())
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || ctx.Err() != nil {
		if isMutatingExecOp(op) {
			return history.StatusInfo, "", false, detail
		}
		return history.StatusFail, "", false, detail
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == ExecOpInfoExitCode {
		if isMutatingExecOp(op) {
			return history.StatusInfo, "", false, detail
		}
		return history.StatusFail, "", false, detail
	}
	return history.StatusFail, "", false, detail
}

// applyRESPOp sends one RESP2 SET or GET command over TCP and classifies the reply.
// Transport errors (dial, write, read timeout, EOF, reset) return info, consistent
// with http_kv. RESP errors (-) return info for puts matching infoOnErrorContains
// and fail otherwise.
func applyRESPOp(ctx context.Context, target, op, key, value string, timeout time.Duration, infoOnErrorContains []string) (status, got string, absent bool) {
	var args []string
	switch op {
	case history.OpPut:
		args = []string{"SET", key, value}
	case history.OpGet:
		args = []string{"GET", key}
	default:
		return history.StatusFail, "", false
	}
	deadline, hasDeadline := ctx.Deadline()
	if timeout > 0 {
		if d := time.Now().Add(timeout); !hasDeadline || d.Before(deadline) {
			deadline, hasDeadline = d, true
		}
	}
	conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, "tcp", target)
	if err != nil {
		return history.StatusInfo, "", false
	}
	defer conn.Close()
	if hasDeadline {
		if err := conn.SetDeadline(deadline); err != nil {
			return history.StatusInfo, "", false
		}
	}
	stopCancel := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Now()) })
	defer stopCancel()
	var req strings.Builder
	fmt.Fprintf(&req, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&req, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err := io.WriteString(conn, req.String()); err != nil {
		return history.StatusInfo, "", false
	}
	r := bufio.NewReader(io.LimitReader(conn, 2<<20))
	line, err := r.ReadString('\n')
	if err != nil || len(line) < 3 || !strings.HasSuffix(line, "\r\n") {
		return history.StatusInfo, "", false
	}
	payload := line[1 : len(line)-2]
	switch line[0] {
	case '+':
		if op == history.OpGet {
			return history.StatusOK, payload, false
		}
		return history.StatusOK, "", false
	case '-':
		if op == history.OpPut {
			for _, sub := range infoOnErrorContains {
				sub = strings.TrimSpace(sub)
				if sub != "" && strings.Contains(payload, sub) {
					return history.StatusInfo, "", false
				}
			}
		}
		return history.StatusFail, "", false
	case '$':
		size, err := strconv.Atoi(payload)
		if err != nil || size < -1 || size > 1<<20 {
			return history.StatusInfo, "", false
		}
		if size == -1 {
			if op == history.OpGet {
				return history.StatusOK, "", true
			}
			return history.StatusFail, "", false
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil || buf[size] != '\r' || buf[size+1] != '\n' {
			return history.StatusInfo, "", false
		}
		if op == history.OpGet {
			return history.StatusOK, string(buf[:size]), false
		}
		return history.StatusOK, "", false
	default:
		return history.StatusInfo, "", false
	}
}

func (y *YAMLAdapter) finalBankReads(t *BaseTrial) {
	log, _ := t.Data()["history"].(*history.Log)
	if log == nil {
		return
	}
	targets, _ := t.Data()["workload_targets"].([]string)
	rt, _ := t.Data()["topology"].(*topologyRuntime)
	base := y.workloadVars(t, rt)
	reads := make([]history.OpRecord, 0, len(targets))
	for _, target := range targets {
		op := y.runBankOp(t.Context(), base, log, history.OpRecord{
			Op: history.OpReadAll, Target: target,
		})
		reads = append(reads, op)
		log.Append(op)
	}
	t.Data()["bank_final_reads"] = reads
}

func (y *YAMLAdapter) checkHistory(t *BaseTrial) CheckResult {
	log, _ := t.Data()["history"].(*history.Log)
	if log == nil {
		return CheckResult{
			Verdict:  "UNKNOWN",
			Reason:   "no_history",
			Evidence: 1,
			Problems: []error{fmt.Errorf("workload history was not recorded")},
		}
	}
	var obs []history.Observation
	if y.cfg.Workload.Driver != "s3_kv" && (y.cfg.Check.Porcupine != nil || y.cfg.Check.Set != nil) {
		targets, _ := t.Data()["workload_targets"].([]string)
		obs = y.readBack(t, log, targets)
		t.Data()["read_back_obs"] = obs
		t.Data()["read_back_done"] = true
	}
	qs, _ := t.Data()["quiet_start_ns"].(int64)
	qe, _ := t.Data()["quiet_end_ns"].(int64)
	timeout := 5 * time.Second
	if p := y.cfg.Check.Porcupine; p != nil && p.timeout > 0 {
		timeout = p.timeout
	}
	spec := coreSpec{
		ops:              log.Snapshot(),
		obs:              obs,
		quietStart:       qs,
		quietEnd:         qe,
		porcupine:        y.cfg.Check.Porcupine != nil,
		porcupineTimeout: timeout,
		s3:               y.cfg.Workload.Driver == "s3_kv",
		s3StrictETag:     y.cfg.Workload.S3.strictETag(),
		set:              y.cfg.Check.Set != nil,
		verifyAcks:       y.cfg.Check.VerifyAcks.enabled(),
		eventually:       y.cfg.Check.Eventually,
		htmlPath:         bundleRun.saveDir,
		nemesis:          trialNemesisEvents(t),
		nodes:            trialTopologyNodes(t),
	}
	cr, html := runCoreChecks(spec)
	if len(html) > 0 {
		t.Data()["porcupine_html"] = html
	}
	return y.applyS3SweepError(t, cr)
}

func (y *YAMLAdapter) readBack(t *BaseTrial, log *history.Log, targets []string) []history.Observation {
	latest := history.LatestOK(log.Snapshot())
	if len(latest) == 0 || len(targets) == 0 {
		return nil
	}
	keys := make([]string, 0, len(latest))
	for k := range latest {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	base := y.workloadVars(t, nil)
	if rt, ok := t.Data()["topology"].(*topologyRuntime); ok {
		base = y.workloadVars(t, rt)
	}
	client := &http.Client{Timeout: y.cfg.Workload.timeout}
	var obs []history.Observation
	for _, key := range keys {
		for _, target := range targets {
			ctx, cancel := context.WithTimeout(t.Context(), y.cfg.Workload.timeout)
			call := log.Now()
			status, got, absent, version, detail := y.doOpDetail(ctx, base, client, history.OpGet, key, "", "", target, 0, 0)
			cancel()
			ret := log.Now()
			val := got
			if absent || status != history.StatusOK {
				val = ""
			}
			rec := history.OpRecord{
				Process:  0,
				Op:       history.OpGet,
				Key:      key,
				Value:    val,
				Found:    status == history.StatusOK && !absent,
				Target:   target,
				CallNS:   call,
				ReturnNS: ret,
				Status:   status,
				Version:  version,
			}
			if status != history.StatusOK && detail != "" {
				rec.Error = detail
			}
			log.Append(rec)
			obs = append(obs, history.Observation{Key: key, Value: val, Absent: rec.Status == history.StatusOK && rec.IsAbsent(), Status: status})
		}
	}
	return obs
}
