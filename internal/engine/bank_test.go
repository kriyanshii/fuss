package engine

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/history"
)

const bankBuggyScenario = `
name: bank-fractured-read
binary: {default: /bin/sh}
topology:
  nodes: 2
  client_via_proxy: true
  start: ["${binary}", "-c", "exec sleep 30"]
nemesis:
  duration: 600ms
  interval: 150ms
  quiet_period: 20ms
  actions: [{type: isolate_client, target: "0", mode: reset}]
workload:
  driver: exec_op
  rate: 40
  timeout: 250ms
  exec:
    mode: bank
    transfer_cmd:
      - /bin/sh
      - -c
      - 'test -n "$1" && test "$2" != "$3" && test "$4" -ge 1 && test "$4" -le 5'
      - transfer
      - "${target}"
      - "${from}"
      - "${to}"
      - "${amount}"
    read_all_cmd:
      - /bin/sh
      - -c
      - 'test -n "$1" && echo ''{"a0":250,"a1":260}'''
      - read_all
      - "${target}"
properties:
  always:
    - type: bank
      accounts: 2
      initial_balance: 250
`

func TestBankConfig(t *testing.T) {
	for _, tc := range []struct{ name, scenario, want string }{
		{"commands select bank mode", strings.Replace(bankBuggyScenario, "    mode: bank\n", "", 1), ""},
		{"zero balance", strings.Replace(bankBuggyScenario, "initial_balance: 250", "initial_balance: 0", 1), ""},
		{"missing balance", strings.Replace(bankBuggyScenario, "      initial_balance: 250\n", "", 1), "initial_balance is required"},
		{"one account", strings.Replace(bankBuggyScenario, "accounts: 2", "accounts: 1", 1), "must be at least 2"},
		{"missing transfer", strings.Replace(bankBuggyScenario, "    transfer_cmd:\n      - /bin/sh\n      - -c\n      - 'test -n \"$1\" && test \"$2\" != \"$3\" && test \"$4\" -ge 1 && test \"$4\" -le 5'\n      - transfer\n      - \"${target}\"\n      - \"${from}\"\n      - \"${to}\"\n      - \"${amount}\"\n", "", 1), "requires workload.exec.transfer_cmd"},
		{"missing checker", strings.SplitN(bankBuggyScenario, "properties:", 2)[0], "requires a bank check"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "bank.yaml")
			if err := os.WriteFile(path, []byte(tc.scenario), 0o600); err != nil {
				t.Fatal(err)
			}
			y, err := LoadYAMLTarget(path)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v, want %q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !y.cfg.Workload.isBank() || y.cfg.Workload.bankAccounts != 2 {
				t.Fatalf("bank workload: %+v", y.cfg.Workload)
			}
		})
	}
}

func TestExecOpBankBundle_Buggy(t *testing.T) {
	for _, flag := range []string{"-save-bundle", "-save-failed-bundle"} {
		t.Run(flag, func(t *testing.T) {
			tmp := t.TempDir()
			path := filepath.Join(tmp, "bank.yaml")
			if err := os.WriteFile(path, []byte(bankBuggyScenario), 0o600); err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(tmp, "bundle")
			code, stdout, stderr := callCLI(t, "-target-config", path, "-json", "-n=1", "-seed=7", flag, out)
			if code != exitFail || !strings.Contains(stdout, `"reason":"bank_conservation"`) {
				t.Fatalf("exit=%d stdout=%s stderr=%s", code, stdout, stderr)
			}
			if flag == "-save-failed-bundle" {
				out = filepath.Join(out, "seed-7")
			}
			report := string(readBytes(t, filepath.Join(out, "summary.txt")))
			for _, want := range []string{
				"observed_sum=510 expected_sum=500",
				"process=1 op=read_all target=127.0.0.1:",
				"call_ns=", "return_ns=", `balances={"a0":250,"a1":260}`,
				"action=isolate_client targets=node_0",
			} {
				if !strings.Contains(report, want) {
					t.Errorf("summary missing %q:\n%s", want, report)
				}
			}
			ops, err := history.ReadJSONL(bytes.NewReader(readBytes(t, filepath.Join(out, "history.jsonl"))))
			if err != nil {
				t.Fatal(err)
			}
			if len(ops) < 4 || ops[0].Op != history.OpTransfer || ops[0].Status != history.StatusOK ||
				ops[1].Op != history.OpReadAll || ops[0].From == ops[0].To {
				t.Fatalf("missing bank workload operations: %+v", ops)
			}
			final := ops[len(ops)-2:]
			if final[0].Target == final[1].Target || final[0].CallNS <= ops[len(ops)-3].ReturnNS {
				t.Fatalf("invalid final reads: %+v", final)
			}
			for _, op := range final {
				if op.Op != history.OpReadAll || op.Process != 0 || op.Status != history.StatusOK {
					t.Fatalf("invalid final read: %+v", op)
				}
			}
		})
	}
}

func TestBankFinalReadAgreement(t *testing.T) {
	for _, tc := range []struct {
		name, verdict, reason, status string
		balances                      map[string]int64
	}{
		{"agree", "PASS", "", history.StatusOK, map[string]int64{"a0": 250, "a1": 250}},
		{"disagree", "FAIL", "bank_agreement", history.StatusOK, map[string]int64{"a0": 249, "a1": 251}},
		{"unavailable", "UNKNOWN", "bank_read_back", history.StatusFail, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := []history.OpRecord{
				{Op: history.OpReadAll, Target: "node_0", Status: history.StatusOK, Balances: map[string]int64{"a0": 250, "a1": 250}},
				{Op: history.OpReadAll, Target: "node_1", Status: tc.status, Balances: tc.balances},
			}
			ops := append([]history.OpRecord{{Op: history.OpTransfer, From: "a0", To: "a1", Amount: 1, Status: history.StatusOK}}, reads...)
			cr, _ := runCoreChecks(coreSpec{
				ops: ops, bankFinalReads: reads, bank: &yamlBankCheck{Accounts: 2, InitialBalance: new(int64(250))},
			})
			if cr.Verdict != tc.verdict || cr.Reason != tc.reason {
				t.Fatalf("check = %+v", cr)
			}
		})
	}
}

func TestBankRequiresSuccessfulTransfer(t *testing.T) {
	reads := []history.OpRecord{
		{Op: history.OpReadAll, Target: "node_0", Status: history.StatusOK, Balances: map[string]int64{"a0": 250, "a1": 250}},
		{Op: history.OpReadAll, Target: "node_1", Status: history.StatusOK, Balances: map[string]int64{"a0": 250, "a1": 250}},
	}
	ops := append([]history.OpRecord{
		{Op: history.OpTransfer, From: "a0", To: "a1", Amount: 5, Status: history.StatusFail},
		{Op: history.OpTransfer, From: "a1", To: "a0", Amount: 3, Status: history.StatusInfo},
	}, reads...)
	cr, _ := runCoreChecks(coreSpec{
		ops:            ops,
		bankFinalReads: reads,
		bank:           &yamlBankCheck{Accounts: 2, InitialBalance: new(int64(250))},
	})
	if cr.Verdict != "FAIL" || cr.Reason != "bank_no_transfers" {
		t.Fatalf("expected FAIL bank_no_transfers on 0 ok transfers, got %+v", cr)
	}
}

func TestBankSafetyOutranksUnavailable(t *testing.T) {
	broken := []history.OpRecord{
		{Op: history.OpTransfer, From: "a0", To: "a1", Amount: 5, CallNS: 10, ReturnNS: 20, Status: history.StatusOK},
		{Op: history.OpReadAll, Target: "node_0", CallNS: 30, ReturnNS: 40, Status: history.StatusOK, Balances: map[string]int64{"a0": 250, "a1": 260}},
		{Op: history.OpReadAll, Target: "node_0", CallNS: 110, ReturnNS: 120, Status: history.StatusFail},
	}
	cr, _ := runCoreChecks(coreSpec{
		ops:            broken,
		bankFinalReads: broken[1:2],
		bank:           &yamlBankCheck{Accounts: 2, InitialBalance: new(int64(250))},
		eventually:     &yamlEventuallyCheck{N: 1},
		quietStart:     100,
		quietEnd:       200,
	})
	if cr.Verdict != "FAIL" || cr.Reason != "bank_conservation" || !strings.Contains(cr.Summary, "reason=bank_conservation") {
		t.Fatalf("runCoreChecks masked bank violation: %+v", cr)
	}

	// Verify evalProperties also ranks bank safety above UNAVAILABLE and preserves Summary.
	log := history.NewLog(time.Now())
	for _, op := range broken {
		log.Append(op)
	}
	trial := NewBaseTrial(1, t.TempDir(), "", "bank-rank")
	trial.Data()["history"] = log
	trial.Data()["bank_final_reads"] = broken[1:2]
	trial.Data()["quiet_start_ns"] = int64(100)
	trial.Data()["quiet_end_ns"] = int64(200)
	y := &YAMLAdapter{cfg: yamlTarget{
		Properties: yamlProperties{
			Always:     []yamlProperty{{Name: "bank", Type: "bank", yamlBankCheck: yamlBankCheck{Accounts: 2, InitialBalance: new(int64(250))}}},
			Eventually: []yamlProperty{{Name: "eventually_available", yamlCheck: yamlCheck{Eventually: &yamlEventuallyCheck{N: 1}}}},
		},
	}}
	_, worst := y.evalProperties(trial)
	if worst.Verdict != "FAIL" || worst.Reason != "bank_conservation" || !strings.Contains(worst.Summary, "reason=bank_conservation") {
		t.Fatalf("evalProperties masked bank violation: %+v", worst)
	}
}
