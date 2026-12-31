package engine

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/kriyanshii/fuss/internal/crashfs"
	"gopkg.in/yaml.v3"
)

type yamlTarget struct {
	Name       string                 `yaml:"name"`
	Binary     yamlBinary             `yaml:"binary"`
	Args       []string               `yaml:"args"`
	Env        map[string]string      `yaml:"env"`
	DataDir    string                 `yaml:"data_dir"`
	PortBase   int                    `yaml:"port_base"`
	PortMod    int                    `yaml:"port_mod"`
	Start      yamlStart              `yaml:"start"`
	Health     yamlHealth             `yaml:"health"`
	Workload   yamlWorkload           `yaml:"workload"`
	Kill       yamlKill               `yaml:"kill"`
	Restart    yamlRestart            `yaml:"restart"`
	Steps      []yamlStep             `yaml:"steps"`
	Topology   yamlTopology           `yaml:"topology"`
	Fault      yamlFault              `yaml:"fault"`
	Nemesis    yamlNemesis            `yaml:"nemesis"`
	Check      yamlCheck              `yaml:"check"`
	Properties yamlProperties         `yaml:"properties"`
	Controls   map[string]yamlControl `yaml:"controls"`
	KnownBugs  []yamlKnownBug         `yaml:"known_bugs"`
}

// yamlKnownBug is one optional known_bugs entry. reason_regex or log_regex
// is required so the entry cannot match on verdict or property alone.
type yamlKnownBug struct {
	Name        string `yaml:"name"`
	Issue       string `yaml:"issue"`
	Verdict     string `yaml:"verdict"`
	Property    string `yaml:"property"`
	ReasonRegex string `yaml:"reason_regex"`
	LogRegex    string `yaml:"log_regex"`
}

// yamlTopology starts N peer processes (nodes:) or named heterogeneous roles
// (roles:) for one trial. Empty Nodes and empty Roles means no topology.
type yamlTopology struct {
	Nodes          int             `yaml:"nodes,omitempty"`
	Roles          []yamlTopoRole  `yaml:"roles,omitempty"`
	CrashFS        bool            `yaml:"crash_fs"`
	CrashFSIOMode  string          `yaml:"crash_fs_io_mode"` // "write_through" (default) or "direct"
	DataDir        string          `yaml:"data_dir"`
	Ports          yamlTopoPorts   `yaml:"ports"`
	Peers          yamlTopoPeers   `yaml:"peers"`
	ProxyMode      string          `yaml:"proxy_mode"` // "per_pair" (default), "per_node", or "per_node_owned"
	ClientViaProxy bool            `yaml:"client_via_proxy"`
	ObjectStore    yamlObjectStore `yaml:"object_store"`
	Start          []string        `yaml:"start"`
	Ready          yamlTopoReady   `yaml:"ready"`
	StopGrace      string          `yaml:"stop_grace"`

	specs []topologyNodeSpec
}

// MarshalYAML omits the compiled topology.nodes value that role-based
// scenarios fill in during load. Reload rejects nodes and roles together.
func (t yamlTopology) MarshalYAML() (interface{}, error) {
	type plain yamlTopology
	p := plain(t)
	if len(p.Roles) > 0 {
		p.Nodes = 0
	}
	return p, nil
}

// yamlObjectStore fronts one shared upstream with a proxy.Link per node.
// Upstream is a literal host:port. It is not template-expanded.
type yamlObjectStore struct {
	Upstream string `yaml:"upstream"`
}

// yamlTopoPeers routes peer traffic through Fuss proxy.Link when ViaProxy is set.
type yamlTopoPeers struct {
	PortName string `yaml:"port_name"` // which per-node port is the peer port (the topology ${port})
	ViaProxy bool   `yaml:"via_proxy"`
}

// yamlFaultIsolate is fault.isolate: a string "node_0", or {node, node_file, direction}.
// node_file is read when the trigger fires, so a scenario can name the target
// after it has seen which process is leader.
type yamlFaultIsolate struct {
	Node      string `yaml:"node"`
	NodeFile  string `yaml:"node_file"`
	Direction string `yaml:"direction"` // "both" (default) or "inbound"
}

func (f *yamlFaultIsolate) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		f.Node = value.Value
		return nil
	case yaml.MappingNode:
		var raw struct {
			Node      string `yaml:"node"`
			NodeFile  string `yaml:"node_file"`
			Direction string `yaml:"direction"`
		}
		// Node.Decode does not inherit KnownFields from the parent decoder.
		if err := rejectUnknownKeys(value, "engine.yamlFaultIsolate", "node", "node_file", "direction"); err != nil {
			return err
		}
		if err := value.Decode(&raw); err != nil {
			return err
		}
		f.Node = raw.Node
		f.NodeFile = raw.NodeFile
		f.Direction = raw.Direction
		return nil
	case yaml.AliasNode:
		if value.Alias == nil {
			return fmt.Errorf("fault.isolate: empty alias")
		}
		return f.UnmarshalYAML(value.Alias)
	default:
		return fmt.Errorf("fault.isolate: want string or {node, direction}")
	}
}

func (f yamlFaultIsolate) active() bool {
	return strings.TrimSpace(f.Node) != "" || strings.TrimSpace(f.NodeFile) != ""
}

// isolatePinsNode reports whether replay must cut the same node index.
// A node_file scenario names the leader at runtime, so a later run may cut
// a different index and still isolate the elected leader.
func (y *YAMLAdapter) isolatePinsNode() bool {
	if strings.TrimSpace(y.cfg.Fault.Isolate.NodeFile) != "" && strings.TrimSpace(y.cfg.Fault.Isolate.Node) == "" {
		return false
	}
	return true
}

func (f yamlFaultIsolate) direction() string {
	d := strings.TrimSpace(f.Direction)
	if d == "" {
		return "both"
	}
	return d
}

// yamlFaultPause is fault.pause: a string "node_0", or {node, resume}.
type yamlFaultPause struct {
	Node   string `yaml:"node"`
	Resume string `yaml:"resume"` // "end" (default) or "never"
}

func (f *yamlFaultPause) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		f.Node = value.Value
		return nil
	case yaml.MappingNode:
		var raw struct {
			Node   string `yaml:"node"`
			Resume string `yaml:"resume"`
		}
		// Node.Decode does not inherit KnownFields from the parent decoder.
		if err := rejectUnknownKeys(value, "engine.yamlFaultPause", "node", "resume"); err != nil {
			return err
		}
		if err := value.Decode(&raw); err != nil {
			return err
		}
		f.Node = raw.Node
		f.Resume = raw.Resume
		return nil
	case yaml.AliasNode:
		if value.Alias == nil {
			return fmt.Errorf("fault.pause: empty alias")
		}
		return f.UnmarshalYAML(value.Alias)
	default:
		return fmt.Errorf("fault.pause: want string or {node, resume}")
	}
}

func (f yamlFaultPause) active() bool { return strings.TrimSpace(f.Node) != "" }

func (f yamlFaultPause) resume() string {
	r := strings.TrimSpace(f.Resume)
	if r == "" {
		return "end"
	}
	return r
}

// yamlFault injects a live fault while topology nodes keep running.
type yamlFault struct {
	Isolate yamlFaultIsolate `yaml:"isolate"`
	Pause   yamlFaultPause   `yaml:"pause"`
	After   yamlFaultAfter   `yaml:"after"`
}

type yamlFaultAfter struct {
	File yamlKillFile `yaml:"file"`
}

// yamlNemesis is a seeded sequence of faults. It replaces a single fault: block.
// Random draws use the trial *rand.Rand. direction chooses links; flow chooses
// the byte direction inside a link.
type yamlNemesis struct {
	SeedFromTrial bool                `yaml:"seed_from_trial"`
	Warmup        string              `yaml:"warmup"`
	Duration      string              `yaml:"duration"`
	Interval      string              `yaml:"interval"`
	QuietPeriod   string              `yaml:"quiet_period"`
	NodeFile      string              `yaml:"node_file"`
	Actions       []yamlNemesisAction `yaml:"actions"`

	warmup   time.Duration
	duration time.Duration
	interval time.Duration
	quiet    time.Duration
}

func (n yamlNemesis) active() bool { return len(n.Actions) > 0 }

// yamlNemesisAction is one weighted step. target is leader, random, or a node index.
// cut_link uses from and to (each leader, random, or a node index) instead of target.
type yamlNemesisAction struct {
	Type          string           `yaml:"type"`
	Target        string           `yaml:"target"`
	Scope         string           `yaml:"scope"`
	From          string           `yaml:"from"`
	To            string           `yaml:"to"`
	NodeFile      string           `yaml:"node_file"`
	Mode          string           `yaml:"mode"`
	Direction     string           `yaml:"direction"`
	Flow          string           `yaml:"flow"`
	Latency       string           `yaml:"latency"`
	Jitter        string           `yaml:"jitter"`
	DropRate      float64          `yaml:"drop_rate"`
	Weight        int              `yaml:"weight"`
	RestartDelay  string           `yaml:"restart_delay"`
	PauseDuration string           `yaml:"pause_duration"`
	GraceTimeout  string           `yaml:"grace_timeout"`
	TornWrites    bool             `yaml:"torn_writes"`
	SectorSize    int              `yaml:"sector_size"`
	Name          string           `yaml:"name"`
	Cmd           []string         `yaml:"cmd,omitempty"`
	HealCmd       []string         `yaml:"heal_cmd,omitempty"`
	Duration      string           `yaml:"duration"`
	Timeout       string           `yaml:"timeout"`
	OnError       string           `yaml:"on_error"`
	ExpectExit    []int            `yaml:"expect_exit,omitempty"`
	Corrupt       *yamlCorruptSpec `yaml:"corrupt,omitempty"`
	Error         string           `yaml:"error,omitempty"`
	Ops           []string         `yaml:"ops,omitempty"`
	Glob          string           `yaml:"glob,omitempty"`
	Bits          *int             `yaml:"bits,omitempty"`
	Probability   *float64         `yaml:"probability,omitempty"`

	latency            time.Duration
	jitter             time.Duration
	restartDelay       time.Duration
	pauseFor           time.Duration
	graceFor           time.Duration
	holdFor            time.Duration
	diskErrorFor       time.Duration
	slowDiskFor        time.Duration
	corruptReadFor     time.Duration
	corruptReadBits    int
	corruptReadProb    float64
	corruptReadSeed    int64
	corruptReadSeedSet bool
	cmdTimeout         time.Duration
	expectExit         []int
	tornSeed           int64
	tornSeedSet        bool
}

// NemesisEvent is one fired action. TimestampNS is nanoseconds since the
// schedule started, including warmup.
type NemesisEvent struct {
	TimestampNS int64    `json:"timestamp_ns"`
	Action      string   `json:"action"`
	Targets     []string `json:"targets,omitempty"`
	Mode        string   `json:"mode,omitempty"`
	Direction   string   `json:"direction,omitempty"`
	Flow        string   `json:"flow,omitempty"`
	Details     string   `json:"details,omitempty"`
	// run_command schedule and observation. Empty on bundles written
	// before this action existed. omitempty keeps those JSON files valid.
	Name         string   `json:"name,omitempty"`
	Phase        string   `json:"phase,omitempty"`
	TargetNodeID string   `json:"target_node_id,omitempty"`
	TargetIndex  *int     `json:"target_index,omitempty"`
	Cmd          []string `json:"cmd,omitempty"`
	HealCmd      []string `json:"heal_cmd,omitempty"`
	AtMS         int64    `json:"at_ms,omitempty"`
	DurationMS   int64    `json:"duration_ms,omitempty"`
	TimeoutMS    int64    `json:"timeout_ms,omitempty"`
	OnError      string   `json:"on_error,omitempty"`
	ExpectExit   []int    `json:"expect_exit,omitempty"`
	ExitCode     *int     `json:"exit_code,omitempty"`
	TimedOut     bool     `json:"timed_out,omitempty"`
	Landed       bool     `json:"landed,omitempty"`
	StdoutTail   string   `json:"stdout_tail,omitempty"`
	StderrTail   string   `json:"stderr_tail,omitempty"`
	// Pair ties an inject event to its heal event so shrink drops both.
	Pair string `json:"pair,omitempty"`
}

type yamlTopoPorts struct {
	Base       int      `yaml:"base"`        // 0 means pick a free port per node
	ClientBase *int     `yaml:"client_base"` // nil = omitted; 0 = free client port per node; >0 = fixed client_base + i
	Names      []string `yaml:"names"`       // extra per-node ports; ${port} stays the original listen port
}

func (p yamlTopoPorts) hasClientBase() bool { return p.ClientBase != nil }

func (p yamlTopoPorts) clientBase() int {
	if p.ClientBase == nil {
		return 0
	}
	return *p.ClientBase
}

func (t yamlTopology) hasClientPorts() bool {
	return t.ClientViaProxy || t.Ports.hasClientBase()
}

// yamlTopoReady is a per-node readiness check. File (path exists, optional
// contains), command mapping (stdout contains), or shorthand command list
// (exit 0 means ready) are accepted; file is tried first when set.
type yamlTopoReady struct {
	File     string   `yaml:"file"`
	Contains string   `yaml:"contains"`
	Command  []string `yaml:"command"`
	Timeout  string   `yaml:"timeout"`
	fromSeq  bool
}

type yamlBinary struct {
	Default string   `yaml:"default"`
	Extra   []string `yaml:"extra"`
}

type yamlStart struct {
	WaitExit bool   `yaml:"wait_exit"`
	Timeout  string `yaml:"timeout"`
}

type yamlHealth struct {
	HTTP yamlHTTP `yaml:"http"`
}

type yamlHTTP struct {
	Method     string `yaml:"method"`
	URL        string `yaml:"url"`
	Body       string `yaml:"body"`
	Timeout    string `yaml:"timeout"`
	AckStatus  int    `yaml:"ack_status"`
	WantStatus int    `yaml:"want_status"`
}

type yamlWorkload struct {
	Until               string            `yaml:"until"`
	WaitFirstAck        bool              `yaml:"wait_first_ack"`
	HTTP                yamlHTTP          `yaml:"http"`
	Ack                 yamlAck           `yaml:"ack"`
	Driver              string            `yaml:"driver"`
	Workers             int               `yaml:"workers"`
	Rate                float64           `yaml:"rate"`
	Keyspace            int               `yaml:"keyspace"`
	MaxInFlightPerKey   int               `yaml:"max_in_flight_per_key"`
	Timeout             string            `yaml:"timeout"`
	Targets             string            `yaml:"targets"`
	InfoOnErrorContains []string          `yaml:"info_on_error_contains"`
	Put                 yamlKVCall        `yaml:"put"`
	Get                 yamlKVCall        `yaml:"get"`
	Cas                 yamlKVCall        `yaml:"cas"`
	VCas                yamlKVCall        `yaml:"vcas"`
	Exec                yamlExecWorkload  `yaml:"exec"`
	Cmd                 []string          `yaml:"cmd"`
	Env                 map[string]string `yaml:"env"`
	S3                  yamlS3Workload    `yaml:"s3"`
	StartTimeout        string            `yaml:"start_timeout"`
	StopGrace           string            `yaml:"stop_grace"`
	MaxLineBytes        int               `yaml:"max_line_bytes"`
	timeout             time.Duration
	startTimeout        time.Duration
	stopGrace           time.Duration
	maxLineBytes        int
	bankAccounts        int
}

// yamlS3Workload is the optional s3_kv client and mix configuration.
type yamlS3Workload struct {
	Bucket            string        `yaml:"bucket"`
	Region            string        `yaml:"region"`
	AccessKey         string        `yaml:"access_key"`
	SecretKey         string        `yaml:"secret_key"`
	KeyPrefix         string        `yaml:"key_prefix"`
	KeyCount          int           `yaml:"key_count"`
	PayloadBytes      int           `yaml:"payload_bytes"`
	NodeFile          string        `yaml:"node_file"`
	EnableConditional bool          `yaml:"enable_conditional"`
	EnableListCheck   bool          `yaml:"enable_list_check"`
	StrictETagMatch   *bool         `yaml:"strict_etag_match"`
	StaleETagPercent  int           `yaml:"stale_etag_percent"`
	Weights           yamlS3Weights `yaml:"weights"`
}

type yamlS3Weights struct {
	Get         int `yaml:"get"`
	Put         int `yaml:"put"`
	PutIfAbsent int `yaml:"put_if_absent"`
	PutIfMatch  int `yaml:"put_if_match"`
	Delete      int `yaml:"delete"`
	ListV2      int `yaml:"list_v2"`
}

func (s yamlS3Workload) strictETag() bool {
	if s.StrictETagMatch == nil {
		return true
	}
	return *s.StrictETagMatch
}

type yamlKVCall struct {
	Method              string            `yaml:"method"`
	URL                 string            `yaml:"url"`
	Body                string            `yaml:"body"`
	Headers             map[string]string `yaml:"headers"`
	ValueFrom           string            `yaml:"value_from"`
	VersionFrom         string            `yaml:"version_from"`
	ValueEncoding       string            `yaml:"value_encoding"`
	ErrorFrom           stringOrSlice     `yaml:"error_from"`
	InfoOnErrorContains []string          `yaml:"info_on_error_contains"`
}

// stringOrSlice accepts a YAML string or a list of strings.
type stringOrSlice []string

func (s *stringOrSlice) UnmarshalYAML(value *yaml.Node) error {
	switch value.Kind {
	case yaml.ScalarNode:
		var one string
		if err := value.Decode(&one); err != nil {
			return err
		}
		*s = stringOrSlice{one}
		return nil
	case yaml.SequenceNode:
		var many []string
		if err := value.Decode(&many); err != nil {
			return err
		}
		*s = many
		return nil
	case yaml.AliasNode:
		if value.Alias == nil {
			return fmt.Errorf("string or list: empty alias")
		}
		return s.UnmarshalYAML(value.Alias)
	default:
		return fmt.Errorf("string or list: want a string or a sequence")
	}
}

type yamlExecWorkload struct {
	Mode        string   `yaml:"mode,omitempty"`
	Command     []string `yaml:"command,omitempty"`
	Put         []string `yaml:"put,omitempty"`
	Get         []string `yaml:"get,omitempty"`
	Cas         []string `yaml:"cas,omitempty"`
	TransferCmd []string `yaml:"transfer_cmd,omitempty"`
	ReadAllCmd  []string `yaml:"read_all_cmd,omitempty"`
}

type yamlAck struct {
	Record string `yaml:"record"`
	Key    string `yaml:"key"`
}

type yamlKill struct {
	Signal string       `yaml:"signal"`
	At     string       `yaml:"at"`
	Delay  yamlDelay    `yaml:"delay"`
	File   yamlKillFile `yaml:"file"`
}

type yamlDelay struct {
	MinMS int `yaml:"min_ms"`
	MaxMS int `yaml:"max_ms"`
}

type yamlKillFile struct {
	Glob     string `yaml:"glob"`
	Contains string `yaml:"contains"`
	Poll     string `yaml:"poll"`
	OffsetMS int    `yaml:"offset_ms"`
	Timeout  string `yaml:"timeout"`
}

type yamlRestart struct {
	Args   []string   `yaml:"args"`
	Health yamlHealth `yaml:"health"`
}

type yamlStep struct {
	Name     string   `yaml:"name"`
	Command  []string `yaml:"command"`
	WaitExit bool     `yaml:"wait_exit"`
	Timeout  string   `yaml:"timeout"`
	Delay    string   `yaml:"delay"`
	RunFor   string   `yaml:"run_for"`
	Stop     string   `yaml:"stop"`
	Kill     yamlKill `yaml:"kill"`
}

type yamlCheck struct {
	Kind          string               `yaml:"kind"`
	ForEach       string               `yaml:"for_each"`
	HTTP          yamlHTTP             `yaml:"http"`
	MissVerdict   string               `yaml:"miss_verdict"`
	FileCount     yamlFileCount        `yaml:"file_count"`
	RecordCount   yamlRecCount         `yaml:"record_count"`
	Command       yamlCmdCheck         `yaml:"command"`
	Timeout       string               `yaml:"timeout"`
	Env           map[string]string    `yaml:"env"`
	Rules         []yamlRule           `yaml:"rules"`
	Porcupine     *yamlPorcupineCheck  `yaml:"porcupine"`
	Set           *yamlSetCheck        `yaml:"set"`
	Eventually    *yamlEventuallyCheck `yaml:"eventually_available"`
	AllNodesReady *yamlFlag            `yaml:"all_nodes_ready"`
	Convergence   *yamlConvergence     `yaml:"convergence"`
	ListAppend    *yamlListAppend      `yaml:"list_append"`
	VerifyAcks    *yamlFlag            `yaml:"verify_acks"`
	timeout       time.Duration
}

// yamlConvergence polls per-node digest commands after heal_all.
// Presence of cmd enables the check. Other fields without cmd fail load.
type yamlConvergence struct {
	Cmd          []string `yaml:"cmd"`
	Timeout      string   `yaml:"timeout"`
	PollInterval string   `yaml:"poll_interval"`
	SettleReads  int      `yaml:"settle_reads"`
	Normalize    string   `yaml:"normalize"`
	AllowEmpty   bool     `yaml:"allow_empty"`
	OnTimeout    string   `yaml:"on_timeout"`

	timeout time.Duration
	poll    time.Duration
	settle  int
}

// yamlProperties is optional coverage next to check:. always and eventually
// must pass on every trial. sometimes is counted across the -n run.
type yamlProperties struct {
	Always     []yamlProperty `yaml:"always"`
	Eventually []yamlProperty `yaml:"eventually"`
	Sometimes  []yamlProperty `yaml:"sometimes"`
}

type yamlProperty struct {
	Name                string `yaml:"name"`
	MinHits             int    `yaml:"min_hits"`
	Type                string `yaml:"type"`
	yamlCheck           `yaml:",inline"`
	yamlBankCheck       `yaml:",inline"`
	FaultDuringInflight *yamlFlag             `yaml:"fault_during_inflight"`
	InfoOpsObserved     *yamlFlag             `yaml:"info_ops_observed"`
	FaultActionFired    *yamlFaultActionFired `yaml:"fault_action_fired"`
	LeaderChanged       *yamlLeaderChanged    `yaml:"leader_changed"`
}

// yamlFlag is present when the key is set to {} or true.
type yamlFlag struct{ on bool }

func (f *yamlFlag) UnmarshalYAML(n *yaml.Node) error {
	if n == nil {
		f.on = true
		return nil
	}
	if n.Kind == yaml.AliasNode {
		if n.Alias == nil {
			return fmt.Errorf("flag: empty alias")
		}
		return f.UnmarshalYAML(n.Alias)
	}
	switch n.Kind {
	case yaml.ScalarNode, 0:
		switch strings.ToLower(strings.TrimSpace(n.Value)) {
		case "", "true", "yes", "1":
			f.on = true
		case "false", "no", "0":
			f.on = false
		default:
			return fmt.Errorf("line %d: flag must be true, false, or {} (got %q)", n.Line, n.Value)
		}
		return nil
	case yaml.MappingNode:
		// {} is the documented form. Any key, including a misplaced min_hits,
		// is an unknown field. Node.Decode would not apply KnownFields here.
		if err := rejectUnknownKeys(n, "engine.yamlFlag"); err != nil {
			return err
		}
		f.on = true
		return nil
	default:
		return fmt.Errorf("line %d: flag must be true, false, or {}", n.Line)
	}
}

func (f *yamlFlag) enabled() bool { return f != nil && f.on }

type yamlFaultActionFired struct {
	Action string `yaml:"action"`
}

type yamlLeaderChanged struct {
	NodeFile string `yaml:"node_file"`
}

type yamlPorcupineCheck struct {
	Timeout string `yaml:"timeout"`
	timeout time.Duration
}

// UnmarshalYAML accepts `true` (default timeout) or `{timeout: ...}`.
// `{}` stays valid. Unknown mapping keys are rejected here because
// yaml.Node.Decode does not inherit KnownFields(true).
func (p *yamlPorcupineCheck) UnmarshalYAML(n *yaml.Node) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.AliasNode {
		if n.Alias == nil {
			return fmt.Errorf("porcupine: empty alias")
		}
		return p.UnmarshalYAML(n.Alias)
	}
	switch n.Kind {
	case yaml.ScalarNode:
		if strings.EqualFold(strings.TrimSpace(n.Value), "true") {
			*p = yamlPorcupineCheck{}
			return nil
		}
		return fmt.Errorf("line %d: porcupine must be true or a mapping with timeout", n.Line)
	case yaml.MappingNode:
		if err := rejectUnknownKeys(n, "engine.yamlPorcupineCheck", "timeout"); err != nil {
			return err
		}
		type plain yamlPorcupineCheck
		var tmp plain
		if err := n.Decode(&tmp); err != nil {
			return err
		}
		*p = yamlPorcupineCheck(tmp)
		return nil
	default:
		return fmt.Errorf("line %d: porcupine must be true or a mapping with timeout", n.Line)
	}
}

type yamlSetCheck struct{}

type yamlBankCheck struct {
	Accounts       int    `yaml:"accounts"`
	InitialBalance *int64 `yaml:"initial_balance"`
	AllowNegative  bool   `yaml:"allow_negative"`
}

type yamlEventuallyCheck struct {
	N     int `yaml:"n"`
	MinOK int `yaml:"min_ok"`
}

func (e *yamlEventuallyCheck) validate(path, where string) error {
	if e != nil && e.N <= 0 && e.MinOK <= 0 {
		return fmt.Errorf("target-config %s: %s eventually_available requires n or min_ok > 0", path, where)
	}
	return nil
}

type yamlFileCount struct {
	Glob      string `yaml:"glob"`
	As        string `yaml:"as"`
	Contains  string `yaml:"contains"`
	JSONField string `yaml:"json_field"`
	Equals    string `yaml:"equals"`
}

type yamlRecCount struct {
	Contains string `yaml:"contains"`
	As       string `yaml:"as"`
}

type yamlCmdCheck struct {
	Command  []string `yaml:"command"`
	As       string   `yaml:"as"`
	Contains string   `yaml:"contains"`
	fromSeq  bool
}

// UnmarshalYAML accepts an argv list (for check.kind: invariants) or the
// mapping form {command, as, contains}. Unknown mapping keys are rejected
// because yaml.Node.Decode does not inherit KnownFields(true).
func (c *yamlCmdCheck) UnmarshalYAML(n *yaml.Node) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.AliasNode {
		if n.Alias == nil {
			return fmt.Errorf("command: empty alias")
		}
		return c.UnmarshalYAML(n.Alias)
	}
	switch n.Kind {
	case yaml.SequenceNode:
		var argv []string
		if err := n.Decode(&argv); err != nil {
			return err
		}
		*c = yamlCmdCheck{Command: argv, fromSeq: true}
		return nil
	case yaml.MappingNode:
		if err := rejectUnknownKeys(n, "engine.yamlCmdCheck", "command", "as", "contains"); err != nil {
			return err
		}
		type plain yamlCmdCheck
		var tmp plain
		if err := n.Decode(&tmp); err != nil {
			return err
		}
		*c = yamlCmdCheck(tmp)
		return nil
	default:
		return fmt.Errorf("line %d: command must be a list of strings or a mapping", n.Line)
	}
}

type yamlRule struct {
	If      map[string]any `yaml:"if"`
	Verdict string         `yaml:"verdict"`
	Else    string         `yaml:"else"`
}

type yamlControl struct {
	PlantRecord   string `yaml:"plant_record"`
	PlantDir      string `yaml:"plant_dir"`
	ExpectVerdict string `yaml:"expect_verdict"`
}

// YAMLAdapter runs a target described by a YAML file.
type YAMLAdapter struct {
	path string
	cfg  yamlTarget
	// replaySchedule, when non-nil, is fired at each event's timestamp_ns
	// instead of drawing from the weighted action table. An empty slice
	// still runs warmup, recovery, and quiet_period.
	replaySchedule *[]NemesisEvent
	// knownBugs are the validated known_bugs entries. Nil when the
	// scenario lists none. Regexes are compiled at load time.
	knownBugs []knownBug
}

func LoadYAMLTarget(path string) (*YAMLAdapter, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("target-config %s: %w", path, err)
	}
	var cfg yamlTarget
	if err := unmarshalStrictYAML(b, &cfg); err != nil {
		return nil, fmt.Errorf("target-config %s: %w", path, err)
	}
	if cfg.Name == "" {
		return nil, fmt.Errorf("target-config %s: name is required", path)
	}
	switch cfg.Kill.At {
	case "", "delay", "file":
	default:
		return nil, fmt.Errorf("target-config %s: kill.at %q not supported (delay or file)", path, cfg.Kill.At)
	}
	if cfg.PortMod <= 0 {
		cfg.PortMod = 500
	}
	if cfg.PortBase <= 0 {
		cfg.PortBase = 18700
	}
	if err := compileAndValidateTopology(path, &cfg.Topology); err != nil {
		return nil, err
	}
	mode := strings.TrimSpace(cfg.Topology.ProxyMode)
	if mode == "" {
		mode = "per_pair"
	}
	switch mode {
	case "per_pair", "per_node", "per_node_owned":
	default:
		return nil, fmt.Errorf("target-config %s: topology.proxy_mode %q not supported (per_pair, per_node, or per_node_owned)", path, cfg.Topology.ProxyMode)
	}
	if (mode == "per_node" || mode == "per_node_owned") && !cfg.Topology.peerProxiesEnabled() {
		return nil, fmt.Errorf("target-config %s: topology.proxy_mode %s requires topology.peers.via_proxy", path, mode)
	}
	cfg.Topology.ProxyMode = mode
	if up := strings.TrimSpace(cfg.Topology.ObjectStore.Upstream); up != "" {
		if _, _, err := net.SplitHostPort(up); err != nil {
			return nil, fmt.Errorf("target-config %s: topology.object_store.upstream %q: %w", path, up, err)
		}
		cfg.Topology.ObjectStore.Upstream = up
	}

	dir := cfg.Fault.Isolate.direction()
	switch dir {
	case "both", "inbound":
	default:
		return nil, fmt.Errorf("target-config %s: fault.isolate direction %q not supported (both or inbound)", path, cfg.Fault.Isolate.Direction)
	}
	cfg.Fault.Isolate.Direction = dir
	if mode == "per_node" && cfg.Fault.Isolate.active() && dir == "both" {
		return nil, fmt.Errorf("target-config %s: topology.proxy_mode per_node cannot use fault.isolate direction both; per_node proxies can't separate one node's outbound links (use direction: inbound)", path)
	}
	if strings.TrimSpace(cfg.Fault.Isolate.Node) != "" && strings.TrimSpace(cfg.Fault.Isolate.NodeFile) != "" {
		return nil, fmt.Errorf("target-config %s: fault.isolate accepts node or node_file, not both", path)
	}
	if cfg.Fault.Isolate.active() && strings.TrimSpace(cfg.Fault.Isolate.Node) == "" && strings.TrimSpace(cfg.Fault.Isolate.NodeFile) == "" {
		return nil, fmt.Errorf("target-config %s: fault.isolate.node or fault.isolate.node_file is required", path)
	}
	resume := cfg.Fault.Pause.resume()
	switch resume {
	case "end", "never":
	default:
		return nil, fmt.Errorf("target-config %s: fault.pause resume %q not supported (end or never)", path, cfg.Fault.Pause.Resume)
	}
	cfg.Fault.Pause.Resume = resume
	if cfg.Fault.Pause.active() && cfg.Fault.Pause.Node == "" {
		return nil, fmt.Errorf("target-config %s: fault.pause.node is required", path)
	}
	for _, st := range cfg.Steps {
		if strings.TrimSpace(st.Delay) == "" {
			continue
		}
		if _, err := time.ParseDuration(st.Delay); err != nil {
			return nil, fmt.Errorf("target-config %s: steps[%q].delay %q: %w", path, st.Name, st.Delay, err)
		}
	}
	if cfg.Topology.CrashFS && cfg.Topology.Nodes <= 0 {
		return nil, fmt.Errorf("target-config %s: topology.crash_fs requires topology.nodes", path)
	}
	if cfg.Topology.CrashFSIOMode != "" && !cfg.Topology.CrashFS {
		return nil, fmt.Errorf("target-config %s: topology.crash_fs_io_mode requires topology.crash_fs: true", path)
	}
	if cfg.Topology.CrashFS {
		ioMode, err := crashfs.ParseIOMode(cfg.Topology.CrashFSIOMode)
		if err != nil {
			return nil, fmt.Errorf("target-config %s: topology.crash_fs_io_mode: %w", path, err)
		}
		cfg.Topology.CrashFSIOMode = string(ioMode)
	}
	if err := validateNemesis(path, &cfg); err != nil {
		return nil, err
	}
	if err := validateInvariantsCheck(path, &cfg.Check); err != nil {
		return nil, err
	}
	if err := validateConvergence(path, &cfg); err != nil {
		return nil, err
	}
	if err := validateListAppend(path, &cfg); err != nil {
		return nil, err
	}
	if err := validateWorkload(path, &cfg); err != nil {
		return nil, err
	}
	if err := validateVerifyAcks(path, &cfg); err != nil {
		return nil, err
	}
	if err := cfg.Check.Eventually.validate(path, "check"); err != nil {
		return nil, err
	}
	if cfg.Check.AllNodesReady.enabled() && cfg.Topology.Nodes <= 0 {
		return nil, fmt.Errorf("target-config %s: check all_nodes_ready requires topology.nodes", path)
	}
	if err := validateProperties(path, &cfg); err != nil {
		return nil, err
	}
	bugs, err := validateKnownBugs(path, &cfg)
	if err != nil {
		return nil, err
	}
	return &YAMLAdapter{path: path, cfg: cfg, knownBugs: bugs}, nil
}

func validateVerifyAcks(path string, cfg *yamlTarget) error {
	if cfg == nil || !cfg.Check.VerifyAcks.enabled() {
		return nil
	}
	if err := verifyAcksKVReady(cfg); err != nil {
		return fmt.Errorf("target-config %s: %w", path, err)
	}
	return nil
}

// verifyAcksKVReady reports whether verify_acks can run a single-key get.
// pipe_op, bank, list_append, and probe-only targets must fail here so a
// missing reader cannot become PASS.
func verifyAcksKVReady(cfg *yamlTarget) error {
	if cfg == nil {
		return fmt.Errorf("check.verify_acks requires a KV driver with get read-back")
	}
	if cfg.Check.ListAppend != nil && cfg.Check.ListAppend.configured() {
		return fmt.Errorf("check.verify_acks does not apply to list_append; use pkg/elle for those histories")
	}
	w := cfg.Workload
	switch w.Driver {
	case "http_kv":
		if strings.TrimSpace(w.Get.URL) == "" {
			return fmt.Errorf("check.verify_acks needs workload.get")
		}
	case "resp_kv", "pipe_kv":
	case "s3_kv":
		return fmt.Errorf("check.verify_acks is not supported for s3_kv; durability is checked by the S3 sweep")
	case "exec_op":
		if w.isBank() {
			return fmt.Errorf("check.verify_acks does not apply to exec_op bank mode")
		}
		if len(w.Exec.Get) == 0 && len(w.Exec.Command) == 0 {
			return fmt.Errorf("check.verify_acks needs workload.exec.get")
		}
	case "pipe_op":
		return fmt.Errorf("check.verify_acks is not supported for pipe_op; verify acks via FUSS_HISTORY_PATH in check.convergence")
	case "":
		return fmt.Errorf("check.verify_acks requires a KV driver with get read-back")
	default:
		return fmt.Errorf("check.verify_acks requires a KV driver with get read-back")
	}
	return nil
}

var knownBugNameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

// validateKnownBugs checks known_bugs before any node starts. A bad entry
// is a setup error. Compiled patterns are stored on the returned rules.
func validateKnownBugs(path string, cfg *yamlTarget) ([]knownBug, error) {
	if cfg == nil || len(cfg.KnownBugs) == 0 {
		return nil, nil
	}
	allowedVerdicts := knownBugAllowedVerdicts(cfg)
	allowedProperties := knownBugAllowedProperties(cfg)
	dynamicProperties := cfg.Check.Kind == "invariants"
	seen := make(map[string]struct{}, len(cfg.KnownBugs))
	out := make([]knownBug, 0, len(cfg.KnownBugs))
	for i, item := range cfg.KnownBugs {
		bug, err := validateKnownBug(path, i, item, allowedVerdicts, allowedProperties, dynamicProperties)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[bug.Name]; ok {
			return nil, fmt.Errorf("target-config %s: known_bugs: duplicate name %q", path, bug.Name)
		}
		seen[bug.Name] = struct{}{}
		out = append(out, bug)
	}
	return out, nil
}

func validateKnownBug(path string, index int, item yamlKnownBug, allowedVerdicts, allowedProperties map[string]struct{}, dynamicProperties bool) (knownBug, error) {
	where := fmt.Sprintf("known_bugs[%d]", index)
	name := strings.TrimSpace(item.Name)
	if name == "" {
		return knownBug{}, fmt.Errorf("target-config %s: %s: name is required", path, where)
	}
	if !knownBugNameRE.MatchString(name) {
		return knownBug{}, fmt.Errorf("target-config %s: %s: name %q must be a token", path, where, name)
	}
	where = "known_bugs[" + name + "]"
	issue := strings.TrimSpace(item.Issue)
	if issue == "" || strings.ContainsAny(issue, " \t\r\n") {
		return knownBug{}, fmt.Errorf("target-config %s: %s: issue is required and must be a URL or issue reference", path, where)
	}
	verdict, err := knownBugOptional(path, where, "verdict", item.Verdict, func(v string) bool {
		_, ok := allowedVerdicts[v]
		return ok
	})
	if err != nil {
		return knownBug{}, err
	}
	property, err := knownBugOptional(path, where, "property", item.Property, func(v string) bool {
		if _, ok := allowedProperties[v]; ok {
			return true
		}
		return dynamicProperties && knownBugNameRE.MatchString(v)
	})
	if err != nil {
		return knownBug{}, err
	}
	reason, err := compileKnownBugRegex(path, where, "reason_regex", item.ReasonRegex)
	if err != nil {
		return knownBug{}, err
	}
	logRe, err := compileKnownBugRegex(path, where, "log_regex", item.LogRegex)
	if err != nil {
		return knownBug{}, err
	}
	if reason == nil && logRe == nil {
		return knownBug{}, fmt.Errorf("target-config %s: %s: reason_regex or log_regex is required", path, where)
	}
	return knownBug{
		Name:     name,
		Issue:    issue,
		Verdict:  verdict,
		Property: property,
		Reason:   reason,
		Log:      logRe,
	}, nil
}

func knownBugOptional(path, where, field, raw string, ok func(string) bool) (string, error) {
	if strings.TrimSpace(raw) == "" {
		if raw != "" {
			return "", fmt.Errorf("target-config %s: %s: %s is empty", path, where, field)
		}
		return "", nil
	}
	v := strings.TrimSpace(raw)
	if !ok(v) {
		return "", fmt.Errorf("target-config %s: %s: %s %q is not a known %s", path, where, field, v, field)
	}
	return v, nil
}

func knownBugAllowedVerdicts(cfg *yamlTarget) map[string]struct{} {
	allowed := map[string]struct{}{
		"NONLINEARIZABLE":     {},
		"LOST WRITE":          {},
		"FAIL":                {},
		"UNAVAILABLE":         {},
		"REPLICA DIVERGENCE":  {},
		"CONVERGENCE TIMEOUT": {},
	}
	add := func(raw string) {
		v := strings.TrimSpace(raw)
		switch v {
		case "", "PASS", "UNKNOWN", "porcupine_timeout":
			return
		}
		allowed[v] = struct{}{}
	}
	addCheck := func(c yamlCheck) {
		add(c.MissVerdict)
		for _, r := range c.Rules {
			add(r.Verdict)
			add(r.Else)
		}
	}
	if cfg != nil {
		addCheck(cfg.Check)
		for _, p := range cfg.Properties.Always {
			addCheck(p.yamlCheck)
		}
	}
	return allowed
}

func knownBugAllowedProperties(cfg *yamlTarget) map[string]struct{} {
	allowed := map[string]struct{}{
		"nonlinearizable":               {},
		"lost_write":                    {},
		"eventually_available":          {},
		"all_nodes_ready":               {},
		"bank_conservation":             {},
		"bank_negative":                 {},
		"bank_agreement":                {},
		"porcupine":                     {},
		"set":                           {},
		"bank":                          {},
		"rules":                         {},
		"s3_linearizability_violation":  {},
		"s3_corrupt_body":               {},
		"s3_protocol_error":             {},
		"s3_indeterminate_branch_limit": {},
		"s3_list_missing_key":           {},
		"s3_list_ghost_deleted_key":     {},
		"s3_list_phantom_key":           {},
		"s3_list_duplicate_key":         {},
		"s3_list_prefix_mismatch":       {},
		"s3_durability_sweep":           {},
	}
	if cfg != nil {
		for _, p := range cfg.Properties.Always {
			if name := strings.TrimSpace(p.Name); name != "" {
				allowed[name] = struct{}{}
			}
		}
		for _, p := range cfg.Properties.Eventually {
			if name := strings.TrimSpace(p.Name); name != "" {
				allowed[name] = struct{}{}
			}
		}
	}
	return allowed
}

func compileKnownBugRegex(path, where, field, raw string) (*regexp.Regexp, error) {
	if strings.TrimSpace(raw) == "" {
		if raw != "" {
			return nil, fmt.Errorf("target-config %s: %s: %s is empty", path, where, field)
		}
		return nil, nil
	}
	re, err := regexp.Compile(raw)
	if err != nil {
		return nil, fmt.Errorf("target-config %s: %s: %s: %w", path, where, field, err)
	}
	return re, nil
}

// unmarshalStrictYAML rejects unknown mapping keys and trailing documents.
// An empty or comment-only document is a config error, not a raw io.EOF.
func unmarshalStrictYAML(data []byte, dst any) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("empty YAML document")
		}
		return err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return fmt.Errorf("multiple YAML documents are not supported")
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// rejectUnknownKeys reports mapping keys yaml.Node.Decode would ignore.
// Node.Decode starts a new decoder and does not inherit KnownFields(true).
func rejectUnknownKeys(n *yaml.Node, typ string, allowed ...string) error {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil
	}
	ok := make(map[string]struct{}, len(allowed))
	for _, name := range allowed {
		ok[name] = struct{}{}
	}
	var errs []string
	for i := 0; i < len(n.Content); i += 2 {
		key := n.Content[i]
		if _, found := ok[key.Value]; found {
			continue
		}
		errs = append(errs, fmt.Sprintf("line %d: field %s not found in type %s", key.Line, key.Value, typ))
	}
	if len(errs) == 0 {
		return nil
	}
	return &yaml.TypeError{Errors: errs}
}

func validateNemesis(path string, cfg *yamlTarget) error {
	n := &cfg.Nemesis
	if !n.active() {
		return nil
	}
	if cfg.Fault.Isolate.active() || cfg.Fault.Pause.active() {
		return fmt.Errorf("target-config %s: nemesis and fault are mutually exclusive", path)
	}
	if cfg.Kill.At == "file" {
		return fmt.Errorf("target-config %s: nemesis and kill.at file are mutually exclusive", path)
	}
	if cfg.Topology.Nodes <= 0 {
		return fmt.Errorf("target-config %s: nemesis requires topology.nodes", path)
	}
	var err error
	if n.warmup, err = parseNemesisDuration(path, "warmup", n.Warmup, true); err != nil {
		return err
	}
	if n.duration, err = parseNemesisDuration(path, "duration", n.Duration, false); err != nil {
		return err
	}
	if n.interval, err = parseNemesisDuration(path, "interval", n.Interval, false); err != nil {
		return err
	}
	if n.quiet, err = parseNemesisDuration(path, "quiet_period", n.QuietPeriod, true); err != nil {
		return err
	}
	for i := range n.Actions {
		if err := validateNemesisAction(path, cfg, &n.Actions[i]); err != nil {
			return err
		}
	}
	return validateStorageFaultActions(path, cfg)
}

func validateProperties(path string, cfg *yamlTarget) error {
	p := &cfg.Properties
	seen := map[string]bool{}
	claim := func(name string) error {
		if seen[name] {
			return fmt.Errorf("target-config %s: properties name %q is duplicated", path, name)
		}
		seen[name] = true
		return nil
	}
	bankChecks := 0
	for i := range p.Always {
		prop := &p.Always[i]
		if prop.Kind != "" || prop.Timeout != "" || len(prop.Env) > 0 || prop.Command.fromSeq {
			return fmt.Errorf("target-config %s: properties.always %q does not support check.kind, check.timeout, check.env, or argv command", path, prop.defaultName("always"))
		}
		prop.Name = prop.defaultName("always")
		if err := claim(prop.Name); err != nil {
			return err
		}
		if prop.sometimesEvaluators() > 0 {
			return fmt.Errorf("target-config %s: properties.always %q cannot use a sometimes evaluator", path, prop.Name)
		}
		if prop.Eventually != nil {
			return fmt.Errorf("target-config %s: properties.always %q: eventually_available belongs under properties.eventually", path, prop.Name)
		}
		if prop.AllNodesReady != nil {
			return fmt.Errorf("target-config %s: properties.always %q: all_nodes_ready belongs under properties.eventually", path, prop.Name)
		}
		if prop.VerifyAcks != nil {
			return fmt.Errorf("target-config %s: properties.always %q: verify_acks belongs under check", path, prop.Name)
		}
		if !prop.hasAlwaysChecker() {
			return fmt.Errorf("target-config %s: properties.always %q needs porcupine, set, bank, or a rule check", path, prop.Name)
		}
		if prop.Type == "bank" {
			bankChecks++
			switch {
			case bankChecks > 1:
				return fmt.Errorf("target-config %s: properties.always accepts one bank check", path)
			case !cfg.Workload.isBank():
				return fmt.Errorf("target-config %s: properties.always %q requires exec_op bank mode", path, prop.Name)
			case prop.Accounts < 2:
				return fmt.Errorf("target-config %s: properties.always %q bank.accounts is required and must be at least 2", path, prop.Name)
			case prop.InitialBalance == nil:
				return fmt.Errorf("target-config %s: properties.always %q bank.initial_balance is required", path, prop.Name)
			case prop.hasRuleCheck() || prop.Porcupine != nil || prop.Set != nil:
				return fmt.Errorf("target-config %s: properties.always %q cannot combine bank with another checker", path, prop.Name)
			}
			cfg.Workload.bankAccounts = prop.Accounts
		}
		if prop.hasRuleCheck() && (prop.Porcupine != nil || prop.Set != nil) {
			return fmt.Errorf("target-config %s: properties.always %q mixes a rule check with porcupine or set", path, prop.Name)
		}
		if err := prop.parsePorcupineTimeout(path, "properties.always"); err != nil {
			return err
		}
	}
	for i := range p.Eventually {
		prop := &p.Eventually[i]
		if prop.Kind != "" || prop.Timeout != "" || len(prop.Env) > 0 || prop.Command.fromSeq {
			return fmt.Errorf("target-config %s: properties.eventually %q does not support check.kind, check.timeout, check.env, or argv command", path, prop.defaultName("eventually"))
		}
		prop.Name = prop.defaultName("eventually")
		if err := claim(prop.Name); err != nil {
			return err
		}
		hasEv := prop.Eventually != nil
		hasAll := prop.AllNodesReady != nil
		if (hasEv == hasAll) || (hasAll && !prop.AllNodesReady.enabled()) || prop.hasAlwaysChecker() || prop.sometimesEvaluators() > 0 {
			return fmt.Errorf("target-config %s: properties.eventually %q needs only eventually_available or all_nodes_ready", path, prop.Name)
		}
		if hasEv {
			if err := prop.Eventually.validate(path, fmt.Sprintf("properties.eventually %q", prop.Name)); err != nil {
				return err
			}
		}
		if hasAll && cfg.Topology.Nodes <= 0 {
			return fmt.Errorf("target-config %s: properties.eventually %q: all_nodes_ready requires topology.nodes", path, prop.Name)
		}
	}
	for i := range p.Sometimes {
		prop := &p.Sometimes[i]
		if prop.Kind != "" || prop.Timeout != "" || len(prop.Env) > 0 || prop.Command.fromSeq {
			return fmt.Errorf("target-config %s: properties.sometimes %q does not support check.kind, check.timeout, check.env, or argv command", path, prop.defaultName("sometimes"))
		}
		if prop.MinHits < 0 {
			return fmt.Errorf("target-config %s: properties.sometimes min_hits must be >= 0", path)
		}
		if prop.MinHits == 0 {
			prop.MinHits = 1
		}
		prop.Name = prop.defaultName("sometimes")
		if err := claim(prop.Name); err != nil {
			return err
		}
		if prop.sometimesEvaluators() != 1 {
			return fmt.Errorf("target-config %s: properties.sometimes %q needs exactly one of fault_during_inflight, info_ops_observed, fault_action_fired, leader_changed", path, prop.Name)
		}
		if prop.hasAlwaysChecker() || prop.Eventually != nil || prop.AllNodesReady != nil {
			return fmt.Errorf("target-config %s: properties.sometimes %q cannot include a check", path, prop.Name)
		}
		if prop.FaultActionFired != nil && !knownFaultAction(cfg, prop.FaultActionFired.Action) {
			return fmt.Errorf("target-config %s: properties.sometimes %q fault_action_fired.action %q is not a nemesis action", path, prop.Name, prop.FaultActionFired.Action)
		}
		if prop.LeaderChanged != nil && strings.TrimSpace(prop.LeaderChanged.NodeFile) == "" {
			return fmt.Errorf("target-config %s: properties.sometimes %q leader_changed.node_file is required", path, prop.Name)
		}
	}
	if cfg.Workload.isBank() && bankChecks == 0 {
		return fmt.Errorf("target-config %s: exec_op bank mode requires a bank check under properties.always", path)
	}
	needsHistory, needsRead := false, false
	for _, prop := range append(append([]yamlProperty{}, p.Always...), p.Eventually...) {
		if prop.Porcupine != nil || prop.Set != nil || prop.Eventually != nil {
			needsHistory = true
		}
		if prop.Porcupine != nil || prop.Set != nil {
			needsRead = true
		}
	}
	if needsHistory && strings.TrimSpace(cfg.Workload.Driver) == "" {
		return fmt.Errorf("target-config %s: properties porcupine, set, and eventually_available require workload.driver", path)
	}
	if needsRead && cfg.Workload.Driver == "http_kv" && cfg.Workload.Get.URL == "" {
		return fmt.Errorf("target-config %s: properties porcupine and set need workload.get", path)
	}
	if cfg.Workload.Driver == "s3_kv" {
		for _, prop := range append(append([]yamlProperty{}, p.Always...), p.Eventually...) {
			if prop.Set != nil {
				return fmt.Errorf("target-config %s: check.set is not supported for s3_kv", path)
			}
		}
	}
	if needsRead && cfg.Workload.Driver == "exec_op" && len(cfg.Workload.Exec.Get) == 0 && len(cfg.Workload.Exec.Command) == 0 {
		return fmt.Errorf("target-config %s: properties porcupine and set need workload.exec.get", path)
	}
	return nil
}

func validSectorSize(n int) bool {
	if n < 512 || n > 65536 {
		return false
	}
	return n&(n-1) == 0
}

func knownNemesisAction(action string) bool {
	switch action {
	case "isolate_node", "isolate_client", "isolate_object_store", "partition_halves", "cut_link", "kill_node", "graceful_stop", "power_cut", "pause_node", "disk_error", "slow_disk", "corrupt_read", "heal_all", "run_command":
		return true
	default:
		return false
	}
}

// knownFaultAction accepts a built-in nemesis action or a named run_command.
func knownFaultAction(cfg *yamlTarget, action string) bool {
	if knownNemesisAction(action) {
		return true
	}
	if cfg == nil || strings.TrimSpace(action) == "" {
		return false
	}
	for _, a := range cfg.Nemesis.Actions {
		if a.Type == "run_command" && a.Name == action {
			return true
		}
	}
	return false
}

func (p yamlProperty) hasRuleCheck() bool {
	return len(p.Rules) > 0 || p.FileCount.Glob != "" || p.RecordCount.Contains != "" || len(p.Command.Command) > 0
}

func (p yamlProperty) hasAlwaysChecker() bool {
	return p.Type == "bank" || p.Porcupine != nil || p.Set != nil || p.hasRuleCheck()
}

func (p yamlProperty) sometimesEvaluators() int {
	n := 0
	if p.FaultDuringInflight.enabled() {
		n++
	}
	if p.InfoOpsObserved.enabled() {
		n++
	}
	if p.FaultActionFired != nil {
		n++
	}
	if p.LeaderChanged != nil {
		n++
	}
	return n
}

func (p yamlProperty) faultAssertion() bool {
	return p.FaultDuringInflight.enabled() || p.FaultActionFired != nil
}

func (p yamlProperty) defaultName(kind string) string {
	if name := strings.TrimSpace(p.Name); name != "" {
		return name
	}
	switch {
	case p.Type == "bank":
		return "bank"
	case p.Porcupine != nil:
		return "porcupine"
	case p.Set != nil:
		return "set"
	case p.Eventually != nil:
		return "eventually_available"
	case p.AllNodesReady != nil:
		return "all_nodes_ready"
	case p.hasRuleCheck():
		return "rules"
	case p.FaultDuringInflight.enabled():
		return "fault_during_inflight"
	case p.InfoOpsObserved.enabled():
		return "info_ops_observed"
	case p.FaultActionFired != nil && p.FaultActionFired.Action != "":
		return "fault_action_fired_" + p.FaultActionFired.Action
	case p.LeaderChanged != nil:
		return "leader_changed"
	default:
		return kind
	}
}

func (p *yamlProperty) parsePorcupineTimeout(path, where string) error {
	if p.Porcupine == nil {
		return nil
	}
	raw := strings.TrimSpace(p.Porcupine.Timeout)
	if raw == "" {
		p.Porcupine.timeout = 5 * time.Second
		return nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return fmt.Errorf("target-config %s: %s %q porcupine.timeout %q", path, where, p.Name, p.Porcupine.Timeout)
	}
	p.Porcupine.timeout = d
	return nil
}

func parseNemesisDuration(path, field, raw string, allowEmpty bool) (time.Duration, error) {
	if strings.TrimSpace(raw) == "" {
		if allowEmpty {
			return 0, nil
		}
		return 0, fmt.Errorf("target-config %s: nemesis.%s is required", path, field)
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("target-config %s: nemesis.%s %q: %w", path, field, raw, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("target-config %s: nemesis.%s must be > 0", path, field)
	}
	return d, nil
}

func validateNemesisAction(path string, cfg *yamlTarget, a *yamlNemesisAction) error {
	if !knownNemesisAction(a.Type) {
		return fmt.Errorf("target-config %s: nemesis action type %q is not supported", path, a.Type)
	}
	if a.Type == "power_cut" && !cfg.Topology.CrashFS {
		return fmt.Errorf("target-config %s: power_cut requires topology.crash_fs: true", path)
	}
	if a.Type == "disk_error" && !cfg.Topology.CrashFS {
		return fmt.Errorf("target-config %s: disk_error requires topology.crash_fs: true", path)
	}
	if a.Type == "slow_disk" && !cfg.Topology.CrashFS {
		return fmt.Errorf("target-config %s: slow_disk requires topology.crash_fs: true", path)
	}
	if a.Type == "corrupt_read" && !cfg.Topology.CrashFS {
		return fmt.Errorf("target-config %s: corrupt_read requires topology.crash_fs: true", path)
	}
	if a.Type != "disk_error" && strings.TrimSpace(a.Error) != "" {
		return fmt.Errorf("target-config %s: error is only valid on disk_error", path)
	}
	if a.Type != "disk_error" && a.Type != "slow_disk" && a.Type != "corrupt_read" && (a.Ops != nil || strings.TrimSpace(a.Glob) != "") {
		return fmt.Errorf("target-config %s: ops and glob are only valid on disk_error, slow_disk, or corrupt_read", path)
	}
	if a.Type == "corrupt_read" && a.Ops != nil {
		return fmt.Errorf("target-config %s: ops is not valid on corrupt_read", path)
	}
	if a.Type != "corrupt_read" && (a.Bits != nil || a.Probability != nil) {
		return fmt.Errorf("target-config %s: bits and probability are only valid on corrupt_read", path)
	}
	if a.Corrupt != nil && a.Type != "kill_node" {
		return fmt.Errorf("target-config %s: corrupt is only valid on kill_node", path)
	}
	if a.TornWrites && a.Type != "power_cut" {
		return fmt.Errorf("target-config %s: torn_writes is only valid on power_cut", path)
	}
	if strings.TrimSpace(a.GraceTimeout) != "" && a.Type != "graceful_stop" {
		return fmt.Errorf("target-config %s: grace_timeout is only valid on graceful_stop", path)
	}
	if a.ExpectExit != nil && a.Type != "run_command" {
		return fmt.Errorf("target-config %s: expect_exit is only valid on run_command", path)
	}
	if a.SectorSize != 0 && !a.TornWrites {
		return fmt.Errorf("target-config %s: sector_size requires torn_writes: true", path)
	}
	if a.TornWrites {
		if a.SectorSize == 0 {
			a.SectorSize = 4096
		} else if !validSectorSize(a.SectorSize) {
			return fmt.Errorf("target-config %s: sector_size %d must be a power of two from 512 to 65536", path, a.SectorSize)
		}
	}
	if strings.TrimSpace(a.Scope) != "" {
		if a.Type != "power_cut" && a.Type != "pause_node" {
			return fmt.Errorf("target-config %s: nemesis %s does not support scope", path, a.Type)
		}
		a.Scope = strings.ToLower(strings.TrimSpace(a.Scope))
		switch a.Scope {
		case "single", "majority", "all":
		default:
			return fmt.Errorf("target-config %s: %s scope %q not supported (single, majority, or all)", path, a.Type, a.Scope)
		}
	} else if a.Type == "power_cut" || a.Type == "pause_node" {
		a.Scope = "single"
	}
	if a.Weight <= 0 {
		a.Weight = 1
	}
	if a.Type == "isolate_client" && !cfg.Topology.anyClientViaProxy() {
		return fmt.Errorf("target-config %s: isolate_client requires topology.client_via_proxy", path)
	}
	if a.Type == "isolate_object_store" && strings.TrimSpace(cfg.Topology.ObjectStore.Upstream) == "" {
		return fmt.Errorf("target-config %s: isolate_object_store requires topology.object_store.upstream", path)
	}
	needsMode := a.Type == "isolate_node" || a.Type == "isolate_client" || a.Type == "isolate_object_store" || a.Type == "partition_halves" || a.Type == "cut_link"
	if needsMode {
		switch a.Mode {
		case "reset", "blackhole", "degraded":
		default:
			return fmt.Errorf("target-config %s: nemesis %s mode %q not supported (reset, blackhole, or degraded)", path, a.Type, a.Mode)
		}
	}
	if a.Direction == "" {
		if a.Type == "isolate_node" || a.Type == "partition_halves" || a.Type == "cut_link" {
			a.Direction = "both"
		}
	} else {
		switch a.Direction {
		case "both", "inbound", "outbound":
		default:
			return fmt.Errorf("target-config %s: nemesis direction %q not supported (both, inbound, or outbound)", path, a.Direction)
		}
	}
	if a.Flow == "" {
		if needsMode {
			a.Flow = "both"
		}
	} else {
		switch a.Flow {
		case "both", "a_to_b", "b_to_a":
		default:
			return fmt.Errorf("target-config %s: nemesis flow %q not supported (both, a_to_b, or b_to_a)", path, a.Flow)
		}
	}
	if cfg.Topology.ProxyMode == "per_node" && a.Type == "isolate_node" && a.Direction != "inbound" {
		return fmt.Errorf("target-config %s: topology.proxy_mode per_node nemesis isolate_node requires direction inbound", path)
	}
	if a.DropRate < 0 || a.DropRate > 1 {
		return fmt.Errorf("target-config %s: nemesis drop_rate %v not in [0,1]", path, a.DropRate)
	}
	var err error
	if a.latency, err = optionalNemesisDuration(path, "latency", a.Latency); err != nil {
		return err
	}
	if a.jitter, err = optionalNemesisDuration(path, "jitter", a.Jitter); err != nil {
		return err
	}
	if a.Type == "kill_node" || a.Type == "power_cut" || a.Type == "graceful_stop" {
		if a.restartDelay, err = optionalNemesisDuration(path, "restart_delay", a.RestartDelay); err != nil {
			return err
		}
	}
	if a.Type == "graceful_stop" {
		if strings.TrimSpace(a.GraceTimeout) == "" {
			a.GraceTimeout = "2s"
			a.graceFor = 2 * time.Second
		} else {
			if a.graceFor, err = optionalNemesisDuration(path, "grace_timeout", a.GraceTimeout); err != nil {
				return err
			}
		}
	}
	if a.Type == "kill_node" && a.Corrupt != nil {
		if err := a.Corrupt.validate(); err != nil {
			return fmt.Errorf("target-config %s: %w", path, err)
		}
	}
	if a.Type == "pause_node" {
		if strings.TrimSpace(a.PauseDuration) == "" {
			a.PauseDuration = "2s"
			a.pauseFor = 2 * time.Second
		} else {
			if a.pauseFor, err = optionalNemesisDuration(path, "pause_duration", a.PauseDuration); err != nil {
				return err
			}
			if a.pauseFor <= 0 {
				return fmt.Errorf("target-config %s: pause_duration must be > 0", path)
			}
		}
	}
	if a.Type == "disk_error" {
		if err := validateDiskErrorAction(path, cfg, a); err != nil {
			return err
		}
	}
	if a.Type == "slow_disk" {
		if err := validateSlowDiskAction(path, cfg, a); err != nil {
			return err
		}
	}
	if a.Type == "corrupt_read" {
		if err := validateCorruptReadAction(path, cfg, a); err != nil {
			return err
		}
	}
	switch a.Type {
	case "isolate_node", "isolate_client", "isolate_object_store", "kill_node", "graceful_stop", "disk_error", "slow_disk", "corrupt_read":
		if err := validateNemesisTarget(path, cfg, a); err != nil {
			return err
		}
	case "power_cut", "pause_node":
		if a.Scope == "single" {
			if err := validateNemesisTarget(path, cfg, a); err != nil {
				return err
			}
		} else if strings.TrimSpace(a.Target) != "" {
			return fmt.Errorf("target-config %s: %s scope %q does not accept target", path, a.Type, a.Scope)
		}
	case "cut_link":
		if err := validateCutLink(path, cfg, a); err != nil {
			return err
		}
	case "run_command":
		if err := validateRunCommand(path, cfg, a); err != nil {
			return err
		}
	}
	return nil
}

func validateRunCommand(path string, cfg *yamlTarget, a *yamlNemesisAction) error {
	if strings.TrimSpace(a.Name) == "" {
		a.Name = "run_command"
	}
	if strings.TrimSpace(a.Target) == "" {
		a.Target = "random"
	}
	switch strings.TrimSpace(a.OnError) {
	case "":
		a.OnError = "record"
	case "record", "fail_trial":
	default:
		return fmt.Errorf("target-config %s: run_command on_error %q not supported (record or fail_trial)", path, a.OnError)
	}
	if len(a.Cmd) == 0 || strings.TrimSpace(a.Cmd[0]) == "" {
		return fmt.Errorf("target-config %s: run_command cmd is required", path)
	}
	if a.HealCmd != nil {
		if len(a.HealCmd) == 0 || strings.TrimSpace(a.HealCmd[0]) == "" {
			return fmt.Errorf("target-config %s: run_command heal_cmd is empty", path)
		}
	}
	hasHeal := len(a.HealCmd) > 0
	if strings.TrimSpace(a.Duration) != "" && !hasHeal {
		return fmt.Errorf("target-config %s: run_command duration requires heal_cmd", path)
	}
	if hasHeal {
		if strings.TrimSpace(a.Duration) == "" {
			return fmt.Errorf("target-config %s: run_command heal_cmd requires duration > 0", path)
		}
		d, err := time.ParseDuration(a.Duration)
		if err != nil {
			return fmt.Errorf("target-config %s: run_command duration %q: %w", path, a.Duration, err)
		}
		if d <= 0 {
			return fmt.Errorf("target-config %s: run_command heal_cmd requires duration > 0", path)
		}
		a.holdFor = d
	}
	if strings.TrimSpace(a.Timeout) == "" {
		a.Timeout = "10s"
		a.cmdTimeout = 10 * time.Second
	} else {
		d, err := time.ParseDuration(a.Timeout)
		if err != nil {
			return fmt.Errorf("target-config %s: run_command timeout %q: %w", path, a.Timeout, err)
		}
		if d <= 0 {
			return fmt.Errorf("target-config %s: run_command timeout must be > 0", path)
		}
		a.cmdTimeout = d
	}
	if err := validateExpectExit(path, a); err != nil {
		return err
	}
	switch strings.TrimSpace(a.Target) {
	case "random", "none":
		return nil
	default:
		if _, _, err := cfg.Topology.resolveTargetCandidates(a.Target); err != nil {
			return fmt.Errorf("target-config %s: run_command target %q: %w", path, a.Target, err)
		}
		return nil
	}
}

// validateCutLink checks from, to, and that two explicit endpoints differ.
// Empty from and to mean random. leader needs node_file on the action or the nemesis.
func validateCutLink(path string, cfg *yamlTarget, a *yamlNemesisAction) error {
	if strings.TrimSpace(a.From) == "" {
		a.From = "random"
	}
	if strings.TrimSpace(a.To) == "" {
		a.To = "random"
	}
	fromIdx, fromFixed, err := validateCutEndpoint(path, cfg, a, "from", a.From)
	if err != nil {
		return err
	}
	toIdx, toFixed, err := validateCutEndpoint(path, cfg, a, "to", a.To)
	if err != nil {
		return err
	}
	if fromFixed && toFixed && fromIdx == toIdx {
		return fmt.Errorf("target-config %s: nemesis cut_link from and to are the same node", path)
	}
	return nil
}

func validateCutEndpoint(path string, cfg *yamlTarget, a *yamlNemesisAction, field, spec string) (idx int, fixed bool, err error) {
	switch strings.TrimSpace(spec) {
	case "random":
		return -1, false, nil
	case "leader":
		if strings.TrimSpace(a.NodeFile) == "" && strings.TrimSpace(cfg.Nemesis.NodeFile) == "" {
			return -1, false, fmt.Errorf("target-config %s: nemesis cut_link %s leader requires node_file", path, field)
		}
		return -1, false, nil
	default:
		candidates, _, rerr := cfg.Topology.resolveTargetCandidates(spec)
		if rerr != nil {
			return -1, false, fmt.Errorf("target-config %s: nemesis cut_link %s %q: %w", path, field, spec, rerr)
		}
		if cfg.Topology.allSidecar(candidates) {
			return -1, false, fmt.Errorf("target-config %s: nemesis cut_link %s %q: sidecar role has no peer proxy links", path, field, spec)
		}
		if len(candidates) == 1 {
			return candidates[0], true, nil
		}
		return -1, false, nil
	}
}

func optionalNemesisDuration(path, field, raw string) (time.Duration, error) {
	if strings.TrimSpace(raw) == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("target-config %s: nemesis %s %q: %w", path, field, raw, err)
	}
	if d < 0 {
		return 0, fmt.Errorf("target-config %s: nemesis %s must be >= 0", path, field)
	}
	return d, nil
}

func validateNemesisTarget(path string, cfg *yamlTarget, a *yamlNemesisAction) error {
	switch strings.TrimSpace(a.Target) {
	case "random":
		return nil
	case "leader":
		if strings.TrimSpace(a.NodeFile) == "" && strings.TrimSpace(cfg.Nemesis.NodeFile) == "" {
			return fmt.Errorf("target-config %s: nemesis target leader requires node_file", path)
		}
		return nil
	case "":
		return fmt.Errorf("target-config %s: nemesis %s requires target", path, a.Type)
	default:
		candidates, _, err := cfg.Topology.resolveTargetCandidates(a.Target)
		if err != nil {
			return fmt.Errorf("target-config %s: nemesis target %q: %w", path, a.Target, err)
		}
		if cfg.Topology.allSidecar(candidates) {
			switch a.Type {
			case "isolate_node", "isolate_client", "isolate_object_store", "power_cut":
				return fmt.Errorf("target-config %s: nemesis %s cannot target sidecar %q", path, a.Type, a.Target)
			}
		}
		if a.Type == "isolate_client" && !cfg.Topology.allClientViaProxy(candidates) {
			return fmt.Errorf("target-config %s: nemesis isolate_client target %q does not enable client_via_proxy", path, a.Target)
		}
		return nil
	}
}
func (y *YAMLAdapter) vars(t *BaseTrial, n string) map[string]string {
	addr, _ := t.Data()["addr"].(string)
	m := map[string]string{
		"home":   t.Home(),
		"dir":    t.Dir(),
		"seed":   strconv.FormatInt(t.Seed(), 10),
		"run_id": t.RunID(),
		"addr":   addr,
		"binary": t.BinaryPath(),
		"n":      n,
		"key":    "",
		"name":   y.cfg.Name,
	}
	if y.cfg.Workload.Ack.Key != "" {
		m["key"] = expandTemplates(y.cfg.Workload.Ack.Key, m)
	} else if n != "" {
		m["key"] = m["seed"] + "-" + n
	}
	return m
}

func expandTemplates(s string, vars map[string]string) string {
	keys := []string{"run_id", "binary", "home", "addr", "seed", "dir", "key", "n", "i", "id", "role", "port", "data_dir", "peers", "peers_via_proxy", "name", "client_port", "client_proxy", "client_addrs", "object_store_addr", "object_store_url", "FUSS_HISTORY_PATH"}
	for _, k := range keys {
		s = strings.ReplaceAll(s, "${"+k+"}", vars[k])
	}
	for k, v := range vars {
		if strings.HasPrefix(k, "peer_addr_") || strings.HasPrefix(k, "peer_proxy_to_") || strings.HasPrefix(k, "node_proxy_addr_") || strings.HasPrefix(k, "client_addr_") || strings.HasPrefix(k, "port_") || strings.HasPrefix(k, "addr_") || strings.HasPrefix(k, "object_store_addr_") || strings.HasPrefix(k, "object_store_url_") {
			s = strings.ReplaceAll(s, "${"+k+"}", v)
		}
	}
	return s
}

func (y *YAMLAdapter) expandSlice(in []string, vars map[string]string) []string {
	out := make([]string, len(in))
	for i, a := range in {
		out[i] = expandTemplates(a, vars)
	}
	return out
}

func (y *YAMLAdapter) applyEnv(cmd *exec.Cmd, vars map[string]string) {
	y.applyEnvWithExtra(cmd, vars, nil)
}

func (y *YAMLAdapter) applyEnvWithExtra(cmd *exec.Cmd, vars map[string]string, extra map[string]string) {
	if len(y.cfg.Env) == 0 && len(extra) == 0 {
		return
	}
	env := append([]string{}, os.Environ()...)
	for k, v := range y.cfg.Env {
		env = setEnvVar(env, k, expandTemplates(v, vars))
	}
	for k, v := range extra {
		env = setEnvVar(env, k, expandTemplates(v, vars))
	}
	cmd.Env = env
}
