package engine

import (
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/history"
)

func TestVersionedCASStressScenarios(t *testing.T) {
	for _, tc := range []struct {
		base, scenario                         string
		method, url, body                      string
		readValue, readVersion, writtenVersion string
	}{
		{
			base: "nomad-vars/nomad-vars", scenario: "nomad-vars-vcas",
			method: "PUT", url: "http://${target}/v1/var/fuss/${key}?cas=${expected_version}",
			body:      `{"Path":"fuss/${key}","Items":{"v":"${value}"}}`,
			readValue: "Items.v", readVersion: "ModifyIndex", writtenVersion: "ModifyIndex",
		},
		{
			base: "openbao/openbao-forward", scenario: "openbao-forward-vcas",
			method: "POST", url: "http://${target}/v1/secret/data/${key}",
			body:      `{"options":{"cas":${expected_version}},"data":{"v":"${value}"}}`,
			readValue: "data.data.v", readVersion: "data.metadata.version", writtenVersion: "data.version",
		},
	} {
		t.Run(tc.scenario, func(t *testing.T) {
			base, stress := loadStressScenarios(t, tc.base, tc.scenario)
			if !reflect.DeepEqual(base.cfg.Topology, stress.cfg.Topology) {
				t.Fatal("stress topology differs from baseline")
			}
			w := stress.cfg.Workload
			if w.Driver != "http_kv" || w.Targets != "${client_addrs}" ||
				!slices.Equal(w.opNames(), []string{history.OpGet, history.OpVCas}) {
				t.Fatalf("unexpected workload: %+v", w)
			}
			wantGet := base.cfg.Workload.Get
			wantGet.ValueFrom = tc.readValue
			wantGet.VersionFrom = tc.readVersion
			if !reflect.DeepEqual(w.Get, wantGet) {
				t.Fatalf("GET = %+v, want %+v", w.Get, wantGet)
			}
			wantVCas := base.cfg.Workload.Put
			wantVCas.Method, wantVCas.URL, wantVCas.Body = tc.method, tc.url, tc.body
			wantVCas.VersionFrom = tc.writtenVersion
			if !reflect.DeepEqual(w.VCas, wantVCas) {
				t.Fatalf("VCAS = %+v, want %+v", w.VCas, wantVCas)
			}
			if !reflect.DeepEqual(base.cfg.Properties, stress.cfg.Properties) {
				t.Fatal("stress properties differ from baseline")
			}
		})
	}
}

func TestDgraphBankStressScenario(t *testing.T) {
	base, stress := loadStressScenarios(t, "dgraph/dgraph-ha", "dgraph-ha-bank")
	topo := stress.cfg.Topology
	ready := strings.Join(topo.Ready.Command, " ")
	if !strings.Contains(ready, "examples/dgraph/bank-op.sh init") ||
		!strings.Contains(ready, "examples/dgraph/ready.sh") {
		t.Fatalf("missing bank initialization or cluster readiness: %s", ready)
	}
	topo.Ready.Command = base.cfg.Topology.Ready.Command
	if !reflect.DeepEqual(base.cfg.Topology, topo) {
		t.Fatal("bank topology differs from baseline outside its readiness command")
	}
	w := stress.cfg.Workload
	wantTransfer := []string{"/bin/sh", "examples/dgraph/bank-op.sh", "transfer", "${target}", "${from}", "${to}", "${amount}"}
	wantReadAll := []string{"/bin/sh", "examples/dgraph/bank-op.sh", "read_all", "${target}"}
	if !w.isBank() || w.bankAccounts != 5 || w.Targets != "${client_addrs}" ||
		!slices.Equal(w.Exec.TransferCmd, wantTransfer) || !slices.Equal(w.Exec.ReadAllCmd, wantReadAll) {
		t.Fatalf("unexpected bank workload: %+v", w)
	}
	always := stress.cfg.Properties.Always
	if len(always) != 1 || always[0].Type != "bank" || always[0].Accounts != 5 ||
		always[0].InitialBalance == nil || *always[0].InitialBalance != 100 || always[0].AllowNegative {
		t.Fatalf("unexpected bank properties: %+v", always)
	}
}

func loadStressScenarios(t *testing.T, basePath, scenario string) (base, stress *YAMLAdapter) {
	t.Helper()
	base, err := LoadYAMLTarget(filepath.Join("examples", basePath+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	stress, err = LoadYAMLTarget(filepath.Join("examples", filepath.Dir(basePath), scenario+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if stress.cfg.Name != scenario || !reflect.DeepEqual(base.cfg.Nemesis, stress.cfg.Nemesis) {
		t.Fatalf("unexpected scenario name or nemesis schedule: %s", stress.cfg.Name)
	}
	return base, stress
}
