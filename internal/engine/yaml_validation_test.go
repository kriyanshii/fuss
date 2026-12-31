package engine

import (
	"strings"
	"testing"
)

func TestYAMLScenarioValidationErrors(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"kill trigger", "kill: {at: signal}", "kill.at"},
		{"unknown proxy", "topology: {proxy_mode: unknown}", "topology.proxy_mode"},
		{"owned proxy needs peers", "topology: {proxy_mode: per_node_owned}", "requires topology.peers.via_proxy"},
		{"isolate shape", "fault: {isolate: [node_0]}", "fault.isolate"},
		{"isolate direction", "fault: {isolate: {node: node_0, direction: outbound}}", "fault.isolate direction"},
		{"isolate needs one source", "fault: {isolate: {node: node_0, node_file: leader}}", "accepts node or node_file"},
		{"pause shape", "fault: {pause: [node_0]}", "fault.pause"},
		{"pause resume policy", "fault: {pause: {node: node_0, resume: immediate}}", "fault.pause resume"},
		{"file kill with nemesis", "kill: {at: file}\nnemesis: {actions: [{type: heal_all}]}", "nemesis and kill.at file are mutually exclusive"},
		{"nemesis needs topology", "nemesis: {actions: [{type: heal_all}]}", "nemesis requires topology.nodes"},
		{"invalid warmup", "topology: {nodes: 2}\nnemesis: {warmup: soon, actions: [{type: heal_all}]}", "nemesis.warmup"},
		{"missing duration", "topology: {nodes: 2}\nnemesis: {actions: [{type: heal_all}]}", "nemesis.duration is required"},
		{"zero interval", "topology: {nodes: 2}\nnemesis: {duration: 1s, interval: 0s, actions: [{type: heal_all}]}", "nemesis.interval must be > 0"},
		{"invalid quiet period", "topology: {nodes: 2}\nnemesis: {duration: 1s, interval: 1s, quiet_period: soon, actions: [{type: heal_all}]}", "nemesis.quiet_period"},
		{"unknown action", "topology: {nodes: 2}\nnemesis: {duration: 1s, interval: 1s, actions: [{type: unknown}]}", "action type"},
		{"driver needs nemesis", "workload: {driver: exec_op}", "workload.driver requires nemesis"},
		{"always with sometimes evaluator", "properties: {always: [{info_ops_observed: true}]}", "cannot use a sometimes evaluator"},
		{"always with liveness check", "properties: {always: [{eventually_available: {n: 2}}]}", "belongs under properties.eventually"},
		{"always without checker", "properties: {always: [{name: empty}]}", "needs porcupine, set, bank, or a rule check"},
		{"mixed checkers", "properties: {always: [{set: {}, rules: [{else: PASS}]}]}", "mixes a rule check"},
		{"negative checker timeout", "properties: {always: [{porcupine: {timeout: -1ms}}]}", "porcupine.timeout"},
		{"incorrect liveness section", "properties: {eventually: [{set: {}}]}", "needs only eventually_available"},
		{"duplicate property", "properties: {always: [{name: same, set: {}}], eventually: [{name: same, eventually_available: {}}]}", `name "same" is duplicated`},
		{"negative hit count", "properties: {sometimes: [{min_hits: -1, info_ops_observed: true}]}", "min_hits must be >= 0"},
		{"sometimes with checker", "properties: {sometimes: [{set: {}, info_ops_observed: true}]}", "cannot include a check"},
		{"unknown observed action", "properties: {sometimes: [{fault_action_fired: {action: unknown}}]}", "is not a nemesis action"},
		{"leader check needs file", "properties: {sometimes: [{leader_changed: {}}]}", "leader_changed.node_file is required"},
		{"history property needs driver", "properties: {always: [{set: {}}]}", "require workload.driver"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadYAMLTarget(writeYAML(t, "name: fixture\n"+tc.body)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadYAMLTarget error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestYAMLWorkloadValidationErrors(t *testing.T) {
	const scenario = `name: workload-fixture
topology: {nodes: 2}
nemesis: {duration: 1s, interval: 1s, actions: [{type: heal_all}]}
`
	for _, tc := range []struct{ name, body, want string }{
		{"unknown driver", "workload: {driver: unknown}", "workload.driver"},
		{"missing driver", "check: {set: {}}", "require workload.driver"},
		{"worker limit", "workload: {driver: exec_op, workers: 1025}", "too large"},
		{"operation timeout", "workload: {driver: exec_op, timeout: 0s}", "workload.timeout"},
		{"no HTTP targets", "workload: {driver: http_kv}", "workload.targets is required"},
		{"no RESP targets", "workload: {driver: resp_kv}", "workload.targets is required"},
		{"no HTTP operations", "workload: {driver: http_kv, targets: loopback}", "needs a put, get, cas, or vcas template"},
		{"no commands", "workload: {driver: exec_op}", "exec_op needs a command"},
		{"set needs exec read", "workload: {driver: exec_op, exec: {put: [/bin/sh]}}\ncheck: {set: {}}", "need workload.exec.get"},
		{"property needs exec read", "workload: {driver: exec_op, exec: {put: [/bin/sh]}}\nproperties: {always: [{set: {}}]}", "properties porcupine and set need workload.exec.get"},
		{"property needs HTTP read", "workload: {driver: http_kv, targets: loopback, put: {url: /k}}\nproperties: {always: [{set: {}}]}", "properties porcupine and set need workload.get"},
		{"unsupported encoding", "workload: {driver: http_kv, targets: loopback, get: {url: /k, value_encoding: hex}}", "want base64"},
		{"encoding needs path", "workload: {driver: http_kv, targets: loopback, get: {url: /k, value_encoding: base64}}", "value_encoding requires value_from"},
		{"error paths shape", "workload: {driver: http_kv, targets: loopback, put: {url: /k, error_from: {path: error}}}", "want a string or a sequence"},
		{"s3 missing credentials", "workload: {driver: s3_kv, targets: loopback, s3: {bucket: fuss}}", "s3_kv requires workload.s3.bucket, access_key, and secret_key"},
		{"s3 verify_acks", "workload: {driver: s3_kv, targets: loopback, s3: {bucket: fuss, access_key: a, secret_key: b}}\ncheck: {porcupine: true, verify_acks: true}", "check.verify_acks is not supported for s3_kv"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadYAMLTarget(writeYAML(t, scenario+tc.body)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("LoadYAMLTarget error = %v, want %q", err, tc.want)
			}
		})
	}
}
