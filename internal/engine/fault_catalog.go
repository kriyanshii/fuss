package engine

import (
	"fmt"
	"strings"

	"github.com/kriyanshii/fuss/internal/crashfs"
)

// FaultStatus is the applicability of one registered fault against a scenario.
type FaultStatus string

const (
	FaultReady   FaultStatus = "ready"
	FaultGuarded FaultStatus = "guarded"
	FaultNA      FaultStatus = "na"
)

const (
	faultCategoryStorage = "storage"
	faultCategoryNetwork = "network"
	faultCategoryProcess = "process"

	diskErrorModeWrite = "write/fsync"
	diskErrorModeRead  = "read"

	reasonCrashFS     = "requires crash_fs: true"
	reasonDirectIO    = "requires crash_fs_io_mode: direct"
	reasonPeerProxy   = "requires peer proxy enabled"
	reasonClientProxy = "requires client proxy enabled"
	reasonTwoNodes    = "requires at least 2 nodes"
	reasonObjectStore = "requires topology.object_store.upstream"
)

// FaultEvaluation is one catalog row for a parsed scenario.
type FaultEvaluation struct {
	Action   string      `json:"action"`
	Mode     string      `json:"mode,omitempty"`
	Category string      `json:"category"`
	Status   FaultStatus `json:"status"`
	Reason   string      `json:"reason,omitempty"`
	Covered  bool        `json:"covered"`
}

// FaultReport is the applicability of every catalog fault for one YAML config.
type FaultReport struct {
	Config        string            `json:"config"`
	Nodes         int               `json:"nodes"`
	CrashFS       bool              `json:"crash_fs"`
	CrashFSIOMode string            `json:"crash_fs_io_mode,omitempty"`
	ProxyEnabled  bool              `json:"proxy_enabled"`
	Faults        []FaultEvaluation `json:"faults"`
}

type catalogFault struct {
	Action   string
	Mode     string
	Category string
}

// catalogFaults is the registered injectable fault list. heal_all and
// run_command are omitted: they are recovery and custom hooks, not faults.
var catalogFaults = []catalogFault{
	{Action: "power_cut", Category: faultCategoryStorage},
	{Action: "disk_error", Mode: diskErrorModeWrite, Category: faultCategoryStorage},
	{Action: "disk_error", Mode: diskErrorModeRead, Category: faultCategoryStorage},
	{Action: "slow_disk", Category: faultCategoryStorage},
	{Action: "corrupt_read", Category: faultCategoryStorage},
	{Action: "isolate_node", Category: faultCategoryNetwork},
	{Action: "isolate_client", Category: faultCategoryNetwork},
	{Action: "isolate_object_store", Category: faultCategoryNetwork},
	{Action: "partition_halves", Category: faultCategoryNetwork},
	{Action: "cut_link", Category: faultCategoryNetwork},
	{Action: "kill_node", Category: faultCategoryProcess},
	{Action: "graceful_stop", Category: faultCategoryProcess},
	{Action: "pause_node", Category: faultCategoryProcess},
}

// CatalogFaultActions returns the unique injectable fault names in catalog order.
func CatalogFaultActions() []string {
	seen := make(map[string]struct{}, len(catalogFaults))
	out := make([]string, 0, len(catalogFaults))
	for _, fault := range catalogFaults {
		if _, ok := seen[fault.Action]; ok {
			continue
		}
		seen[fault.Action] = struct{}{}
		out = append(out, fault.Action)
	}
	return out
}

func matrixFaultColumns() []string {
	return []string{
		"power_cut",
		"disk_error",
		"slow_disk",
		"corrupt_read",
		"isolate_node",
		"isolate_client",
		"isolate_object_store",
		"partition_halves",
		"cut_link",
		"kill_node",
		"graceful_stop",
		"pause_node",
	}
}

// EvaluateFaultsFile loads path with LoadYAMLTarget and evaluates the catalog.
func EvaluateFaultsFile(path string) (FaultReport, error) {
	a, err := LoadYAMLTarget(path)
	if err != nil {
		return FaultReport{}, err
	}
	return evaluateFaults(&a.cfg, path), nil
}

func evaluateFaults(cfg *yamlTarget, configPath string) FaultReport {
	report := FaultReport{
		Config:        configPath,
		Nodes:         cfg.Topology.Nodes,
		CrashFS:       cfg.Topology.CrashFS,
		CrashFSIOMode: cfg.Topology.CrashFSIOMode,
		ProxyEnabled:  cfg.Topology.peerProxiesEnabled(),
		Faults:        make([]FaultEvaluation, 0, len(catalogFaults)),
	}
	for _, fault := range catalogFaults {
		status, reason := faultApplicability(cfg, fault)
		report.Faults = append(report.Faults, FaultEvaluation{
			Action:   fault.Action,
			Mode:     fault.Mode,
			Category: fault.Category,
			Status:   status,
			Reason:   reason,
			Covered:  nemesisCovers(cfg, fault),
		})
	}
	return report
}

func faultApplicability(cfg *yamlTarget, fault catalogFault) (FaultStatus, string) {
	switch fault.Action {
	case "power_cut", "slow_disk":
		return crashFSStatus(cfg)
	case "disk_error":
		if fault.Mode == diskErrorModeRead {
			return directIOStatus(cfg)
		}
		return crashFSStatus(cfg)
	case "corrupt_read":
		return directIOStatus(cfg)
	case "isolate_node", "partition_halves", "cut_link":
		if cfg.Topology.Nodes < 2 {
			return FaultNA, reasonTwoNodes
		}
		if !cfg.Topology.peerProxiesEnabled() {
			return FaultGuarded, reasonPeerProxy
		}
		return FaultReady, ""
	case "isolate_client":
		if cfg.Topology.anyClientViaProxy() {
			return FaultReady, ""
		}
		return FaultGuarded, reasonClientProxy
	case "isolate_object_store":
		if strings.TrimSpace(cfg.Topology.ObjectStore.Upstream) != "" {
			return FaultReady, ""
		}
		return FaultNA, reasonObjectStore
	case "kill_node", "graceful_stop", "pause_node":
		return FaultReady, ""
	default:
		return FaultNA, fmt.Sprintf("unregistered action %q", fault.Action)
	}
}

func crashFSStatus(cfg *yamlTarget) (FaultStatus, string) {
	if cfg.Topology.CrashFS {
		return FaultReady, ""
	}
	return FaultGuarded, reasonCrashFS
}

func directIOStatus(cfg *yamlTarget) (FaultStatus, string) {
	if cfg.Topology.CrashFS && cfg.Topology.CrashFSIOMode == string(crashfs.IOModeDirect) {
		return FaultReady, ""
	}
	return FaultGuarded, reasonDirectIO
}

func nemesisCovers(cfg *yamlTarget, fault catalogFault) bool {
	for _, action := range cfg.Nemesis.Actions {
		if action.Type != fault.Action {
			continue
		}
		if fault.Action != "disk_error" {
			return true
		}
		if diskErrorCoversMode(action.Ops, fault.Mode) {
			return true
		}
	}
	return false
}

func diskErrorCoversMode(ops []string, mode string) bool {
	if len(ops) == 0 {
		return mode == diskErrorModeWrite
	}
	hasRead, hasWrite := false, false
	for _, op := range ops {
		switch strings.TrimSpace(op) {
		case "read":
			hasRead = true
		case "write", "fsync":
			hasWrite = true
		}
	}
	if mode == diskErrorModeRead {
		return hasRead
	}
	return hasWrite
}

func faultDisplayName(eval FaultEvaluation) string {
	if eval.Mode == "" {
		return eval.Action
	}
	return eval.Action + " (" + eval.Mode + ")"
}

func filterFaultReport(report FaultReport, only string) FaultReport {
	if only == "" {
		return report
	}
	filtered := make([]FaultEvaluation, 0, len(report.Faults))
	for _, fault := range report.Faults {
		if string(fault.Status) == only {
			filtered = append(filtered, fault)
		}
	}
	report.Faults = filtered
	return report
}

func statusRank(status string) int {
	switch status {
	case "covered":
		return 4
	case string(FaultReady):
		return 3
	case string(FaultGuarded):
		return 2
	case string(FaultNA):
		return 1
	default:
		return 0
	}
}

func betterStatus(a, b string) string {
	if statusRank(b) > statusRank(a) {
		return b
	}
	return a
}
