package engine

import (
	"encoding/json"
	"io"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/proxy"
)

func TestPickWeightedDeterministic(t *testing.T) {
	weights := []int{1, 3, 2, 1}
	seq := func(seed int64, n int) []int {
		r := rand.New(rand.NewSource(seed))
		out := make([]int, n)
		for i := range out {
			out[i] = pickWeighted(r, weights)
		}
		return out
	}
	a := seq(42, 24)
	b := seq(42, 24)
	if strings.Join(ints(a), ",") != strings.Join(ints(b), ",") {
		t.Fatalf("same seed diverged %v vs %v", a, b)
	}
	c := seq(99, 24)
	if strings.Join(ints(a), ",") == strings.Join(ints(c), ",") {
		t.Fatal("different seeds produced the same weighted sequence")
	}
	counts := map[int]int{}
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 7000; i++ {
		counts[pickWeighted(r, weights)]++
	}
	if counts[1] <= counts[2] || counts[2] <= counts[0] || counts[0] <= 0 {
		t.Fatalf("weights not honored: %v", counts)
	}
	if got := nemesisFireCount(100*time.Millisecond, 30*time.Millisecond); got != 4 {
		t.Fatalf("fire count %d", got)
	}
	if got := nemesisFireCount(100*time.Millisecond, 100*time.Millisecond); got != 1 {
		t.Fatalf("one fire %d", got)
	}
	if got := nemesisFireCount(0, 10*time.Millisecond); got != 0 {
		t.Fatalf("zero duration %d", got)
	}
	m1 := pickMinority(rand.New(rand.NewSource(7)), 5)
	m2 := pickMinority(rand.New(rand.NewSource(7)), 5)
	if strings.Join(ints(m1), ",") != strings.Join(ints(m2), ",") || len(m1) != 2 {
		t.Fatalf("minority %v %v", m1, m2)
	}
}

func ints(v []int) []string {
	out := make([]string, len(v))
	for i, n := range v {
		out[i] = strconv.Itoa(n)
	}
	return out
}

func TestLoadYAMLNemesisValidation(t *testing.T) {
	legacy, err := LoadYAMLTarget("testdata/yaml/topology/isolate.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if legacy.nemesisActive() || !legacy.cfg.Fault.Isolate.active() {
		t.Fatalf("legacy fault changed: nemesis=%v isolate=%q", legacy.nemesisActive(), legacy.cfg.Fault.Isolate.Node)
	}

	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "both",
			want: "mutually exclusive",
			body: `
name: both
binary: { default: hold }
topology:
  nodes: 1
  start: ["hold", "${data_dir}"]
fault:
  isolate: node_0
  after: { file: { glob: "${dir}/x", contains: X } }
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: heal_all }
`,
		},
		{
			name: "object-store",
			want: "object_store.upstream",
			body: `
name: object-store
binary: { default: hold }
topology:
  nodes: 1
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: isolate_object_store, target: "0", mode: blackhole }
`,
		},
		{
			name: "client",
			want: "client_via_proxy",
			body: `
name: client
binary: { default: hold }
topology:
  nodes: 1
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: isolate_client, target: "0", mode: reset }
`,
		},
		{
			name: "per-node",
			want: "direction inbound",
			body: `
name: per-node
binary: { default: hold }
topology:
  nodes: 2
  proxy_mode: per_node
  peers: { via_proxy: true }
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: isolate_node, target: "0", mode: reset, direction: both }
`,
		},
		{
			name: "leader",
			want: "node_file",
			body: `
name: leader
binary: { default: hold }
topology:
  nodes: 1
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: kill_node, target: leader, restart_delay: 1s }
`,
		},
		{
			name: "cut-same",
			want: "same node",
			body: `
name: cut-same
binary: { default: hold }
topology:
  nodes: 3
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: cut_link, from: node_0, to: "0", mode: reset }
`,
		},
		{
			name: "cut-mode",
			want: "not supported",
			body: `
name: cut-mode
binary: { default: hold }
topology:
  nodes: 3
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: cut_link, from: "0", to: "1", mode: pause }
`,
		},
		{
			name: "cut-direction",
			want: "direction",
			body: `
name: cut-direction
binary: { default: hold }
topology:
  nodes: 3
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: cut_link, from: "0", to: "1", mode: reset, direction: sideways }
`,
		},
		{
			name: "cut-flow",
			want: "flow",
			body: `
name: cut-flow
binary: { default: hold }
topology:
  nodes: 3
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: cut_link, from: "0", to: "1", mode: reset, flow: left }
`,
		},
		{
			name: "cut-leader",
			want: "node_file",
			body: `
name: cut-leader
binary: { default: hold }
topology:
  nodes: 3
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: cut_link, from: leader, to: random, mode: blackhole }
`,
		},
		{
			name: "cut-range",
			want: "outside",
			body: `
name: cut-range
binary: { default: hold }
topology:
  nodes: 3
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  actions:
    - { type: cut_link, from: "0", to: "9", mode: degraded }
`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "t.yaml")
			if err := os.WriteFile(path, []byte(tc.body), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := LoadYAMLTarget(path)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestNemesisScheduleDeterministic(t *testing.T) {
	const seed = int64(7)
	a := stripAlreadyPaused(runNemesisFixture(t, seed, nemesisMixYAML))
	b := stripAlreadyPaused(runNemesisFixture(t, seed, nemesisMixYAML))
	if strings.Join(a, "\n") != strings.Join(b, "\n") {
		t.Fatalf("seed %d diverged\n%s\n---\n%s", seed, strings.Join(a, "\n"), strings.Join(b, "\n"))
	}
	c := stripAlreadyPaused(runNemesisFixture(t, seed+1, nemesisMixYAML))
	if strings.Join(a, "\n") == strings.Join(c, "\n") {
		t.Fatal("different seeds produced the same nemesis schedule")
	}
	if len(a) < 2 || !strings.Contains(a[len(a)-1], "heal_all") || !strings.Contains(a[len(a)-1], "recovery") {
		t.Fatalf("schedule = %v", a)
	}
}

func TestNemesisQuietRestartAndBundle(t *testing.T) {
	a, trial, rt, _ := startNemesisYAML(t, 11, nemesisQuietYAML)
	old := rt.Nodes[0].PID
	if _, _, err := a.WaitBeforeKill(trial, 11); err != nil {
		t.Fatal(err)
	}
	if rt.Nemesis == nil || !rt.Nemesis.Done || !rt.Nemesis.ReadyOK {
		t.Fatalf("nemesis %+v", rt.Nemesis)
	}
	quiet := a.cfg.Nemesis.quiet
	if rt.Nemesis.QuietFinished.Sub(rt.Nemesis.QuietStarted) < quiet {
		t.Fatalf("quiet %s, want >= %s", rt.Nemesis.QuietFinished.Sub(rt.Nemesis.QuietStarted), quiet)
	}
	events, ran := rt.nemesisEvents()
	if !ran || len(events) < 2 {
		t.Fatalf("events %v", events)
	}
	last := events[len(events)-1]
	if last.Action != "heal_all" || !strings.Contains(last.Details, "recovery") {
		t.Fatalf("last event %+v", last)
	}
	if last.TimestampNS < (a.cfg.Nemesis.warmup + a.cfg.Nemesis.duration).Nanoseconds() {
		t.Fatalf("recovery timestamp %d before the window ended", last.TimestampNS)
	}
	for i := 1; i < len(events); i++ {
		if events[i].TimestampNS < events[i-1].TimestampNS {
			t.Fatalf("timestamps went backwards: %+v", events)
		}
	}
	newPID := rt.Nodes[0].PID
	if newPID == old || !pidLive(newPID) || !procTracked(newPID) {
		t.Fatalf("restart pid old=%d new=%d tracked=%v", old, newPID, procTracked(newPID))
	}
	if pidLive(old) || !procWasWaited(old) {
		t.Fatalf("old pid %d alive=%v waited=%v", old, pidLive(old), procWasWaited(old))
	}

	out := t.TempDir()
	facts := replayFacts{Verdict: "PASS", Nemesis: events, HasNemesis: true, Version: "test", Checksum: "sha256:abc"}
	if err := writeReplayBundle(out, a.path, trial.BinaryPath(), a.Name(), 11, facts); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(out, "nemesis_events.json"))
	if err != nil {
		t.Fatal(err)
	}
	var got []NemesisEvent
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(events) || got[0].Action == "" || got[len(got)-1].Details != last.Details {
		t.Fatalf("bundle events %+v", got)
	}

	cr := a.CheckNamed(trial, true, "nemesis")
	if cr.Verdict != "PASS" {
		t.Fatalf("verdict %s %v", cr.Verdict, cr.Problems)
	}
	if rt.Nemesis.CheckStarted.Before(rt.Nemesis.QuietFinished) {
		t.Fatal("check started before quiet_period finished")
	}
	deadline := time.Now().Add(2 * time.Second)
	for (pidLive(old) || pidLive(newPID)) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if pidLive(old) || pidLive(newPID) || !procWasWaited(newPID) {
		t.Fatalf("after stop old=%d new=%d waitedNew=%v", old, newPID, procWasWaited(newPID))
	}
	if err := procAudit(); err != nil {
		t.Fatal(err)
	}
}

func TestNemesisDirectionAndClientFlow(t *testing.T) {
	a, trial, rt, _ := startNemesisYAML(t, 3, nemesisProxyYAML)
	rng := rand.New(rand.NewSource(3))
	origin := time.Now()
	yAct := yamlNemesisAction{
		Type: "isolate_node", Target: "0", Mode: "blackhole", Direction: "outbound", Flow: "a_to_b",
	}
	a.fireNemesis(trial.(*BaseTrial), rt, yAct, rng, origin)
	var outbound, inbound *topologyLink
	for _, l := range rt.Links {
		if l.From == 0 && l.To == 1 {
			outbound = l
		}
		if l.From == 1 && l.To == 0 {
			inbound = l
		}
	}
	if outbound == nil || inbound == nil {
		t.Fatal("missing peer links")
	}
	ab, ba := outbound.Link.Profiles()
	if ab.Mode != proxy.ModeBlackhole || ba.Mode != proxy.ModeHealthy {
		t.Fatalf("outbound profiles %s %s", ab.Mode, ba.Mode)
	}
	ab, ba = inbound.Link.Profiles()
	if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
		t.Fatalf("inbound link was touched %s %s", ab.Mode, ba.Mode)
	}
	for _, l := range rt.ClientLinks {
		ab, ba = l.Link.Profiles()
		if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
			t.Fatalf("client link %d mode %s", l.To, ab.Mode)
		}
	}

	a.fireNemesis(trial.(*BaseTrial), rt, yamlNemesisAction{
		Type: "isolate_client", Target: "1", Mode: "reset", Flow: "both",
	}, rng, origin)
	ab, ba = rt.ClientLinks[1].Link.Profiles()
	if ab.Mode != proxy.ModeReset || ba.Mode != proxy.ModeReset {
		t.Fatalf("client 1 profiles %s %s", ab.Mode, ba.Mode)
	}
	ab, _ = rt.ClientLinks[0].Link.Profiles()
	if ab.Mode != proxy.ModeHealthy {
		t.Fatalf("client 0 mode %s", ab.Mode)
	}
	ab, ba = outbound.Link.Profiles()
	if ab.Mode != proxy.ModeBlackhole || ba.Mode != proxy.ModeHealthy {
		t.Fatalf("peer link changed by isolate_client %s %s", ab.Mode, ba.Mode)
	}

	a.fireNemesis(trial.(*BaseTrial), rt, yamlNemesisAction{Type: "heal_all"}, rng, origin)
	ab, ba = outbound.Link.Profiles()
	if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
		t.Fatalf("peer not healed %s %s", ab.Mode, ba.Mode)
	}
	ab, ba = rt.ClientLinks[1].Link.Profiles()
	if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
		t.Fatalf("client not healed %s %s", ab.Mode, ba.Mode)
	}
}

func TestCutLinkConfig(t *testing.T) {
	path := writeYAML(t, `
name: cut-defaults
binary: { default: hold }
topology:
  nodes: 3
  start: ["hold", "${data_dir}"]
nemesis:
  duration: 1s
  interval: 1s
  node_file: "${dir}/leader"
  actions:
    - { type: cut_link, mode: reset }
    - { type: cut_link, from: leader, to: "1", mode: blackhole, direction: outbound, flow: a_to_b, latency: 5ms, weight: 2 }
properties:
  sometimes:
    - fault_action_fired:
        action: cut_link
`)
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	def := a.cfg.Nemesis.Actions[0]
	if def.From != "random" || def.To != "random" || def.Direction != "both" || def.Flow != "both" || def.Weight != 1 || def.Mode != "reset" {
		t.Fatalf("defaults %+v", def)
	}
	led := a.cfg.Nemesis.Actions[1]
	if led.From != "leader" || led.To != "1" || led.Direction != "outbound" || led.Flow != "a_to_b" || led.Weight != 2 || led.latency != 5*time.Millisecond {
		t.Fatalf("leader action %+v latency %s", led, led.latency)
	}
	prop := a.cfg.Properties.Sometimes[0]
	if prop.Name != "fault_action_fired_cut_link" || prop.FaultActionFired == nil || prop.FaultActionFired.Action != "cut_link" {
		t.Fatalf("sometimes %+v", prop)
	}
}

func TestCutLinkBridgeAsymmetricAndHeal(t *testing.T) {
	a, trial, rt, _ := startNemesisYAML(t, 3, cutLinkProxyYAML)
	bt := trial.(*BaseTrial)
	rng := rand.New(rand.NewSource(3))
	origin := time.Now()

	a.fireNemesis(bt, rt, yamlNemesisAction{
		Type: "cut_link", From: "0", To: "1", Mode: "reset", Direction: "both", Flow: "both",
	}, rng, origin)
	assertLinkMode(t, rt, 0, 1, proxy.ModeReset, proxy.ModeReset)
	assertLinkMode(t, rt, 1, 0, proxy.ModeReset, proxy.ModeReset)
	for _, pair := range [][2]int{{0, 2}, {2, 0}, {1, 2}, {2, 1}} {
		assertLinkMode(t, rt, pair[0], pair[1], proxy.ModeHealthy, proxy.ModeHealthy)
	}
	for _, l := range rt.ClientLinks {
		ab, ba := l.Link.Profiles()
		if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
			t.Fatalf("client link %d profiles %s %s", l.To, ab.Mode, ba.Mode)
		}
	}
	events, _ := rt.nemesisEvents()
	ev := events[len(events)-1]
	if ev.Action != "cut_link" || strings.Join(ev.Targets, ",") != "node_0,node_1" || ev.Mode != "reset" || ev.Direction != "both" || ev.Flow != "both" || !strings.Contains(ev.Details, "node_0->node_1") {
		t.Fatalf("event %+v", ev)
	}
	if !nemesisActionFired(ev) || !faultActionFired(events, "cut_link") {
		t.Fatal("bridge cut did not count as fired")
	}
	if !pingProxy(t, linkBetween(t, rt, 0, 2)) || !pingProxy(t, linkBetween(t, rt, 1, 2)) {
		t.Fatal("bridge cut took down a link to node_2")
	}
	if pingProxy(t, linkBetween(t, rt, 0, 1)) || pingProxy(t, linkBetween(t, rt, 1, 0)) {
		t.Fatal("bridge cut left node_0 and node_1 connected")
	}

	a.fireNemesis(bt, rt, yamlNemesisAction{Type: "heal_all"}, rng, origin)
	assertAllPeerHealthy(t, rt)
	if !pingProxy(t, linkBetween(t, rt, 0, 1)) || !pingProxy(t, linkBetween(t, rt, 1, 0)) {
		t.Fatal("heal_all left the pair down")
	}

	a.fireNemesis(bt, rt, yamlNemesisAction{
		Type: "cut_link", From: "0", To: "1", Mode: "reset", Direction: "outbound", Flow: "both",
	}, rng, origin)
	assertLinkMode(t, rt, 0, 1, proxy.ModeReset, proxy.ModeReset)
	assertLinkMode(t, rt, 1, 0, proxy.ModeHealthy, proxy.ModeHealthy)
	assertLinkMode(t, rt, 0, 2, proxy.ModeHealthy, proxy.ModeHealthy)
	assertLinkMode(t, rt, 2, 1, proxy.ModeHealthy, proxy.ModeHealthy)
	if pingProxy(t, linkBetween(t, rt, 0, 1)) {
		t.Fatal("outbound cut still delivered node_0 -> node_1")
	}
	if !pingProxy(t, linkBetween(t, rt, 1, 0)) {
		t.Fatal("outbound cut closed node_1 -> node_0")
	}
	outEv, _ := rt.nemesisEvents()
	if outEv[len(outEv)-1].Direction != "outbound" || !strings.Contains(outEv[len(outEv)-1].Details, "node_0->node_1") {
		t.Fatalf("outbound event %+v", outEv[len(outEv)-1])
	}

	a.fireNemesis(bt, rt, yamlNemesisAction{Type: "heal_all"}, rng, origin)
	a.fireNemesis(bt, rt, yamlNemesisAction{
		Type: "cut_link", From: "0", To: "1", Mode: "blackhole", Direction: "both", Flow: "a_to_b",
	}, rng, origin)
	assertLinkMode(t, rt, 0, 1, proxy.ModeBlackhole, proxy.ModeHealthy)
	assertLinkMode(t, rt, 1, 0, proxy.ModeBlackhole, proxy.ModeHealthy)
	assertLinkMode(t, rt, 2, 0, proxy.ModeHealthy, proxy.ModeHealthy)

	a.fireNemesis(bt, rt, yamlNemesisAction{Type: "heal_all"}, rng, origin)
	assertAllPeerHealthy(t, rt)

	link := linkBetween(t, rt, 0, 1)
	a.fireNemesis(bt, rt, yamlNemesisAction{
		Type: "cut_link", From: "0", To: "1", Mode: "blackhole", Direction: "both", Flow: "both",
	}, rng, origin)
	before := link.Link.Stats().Open
	dirty := dialProxy(t, link)
	defer dirty.Close()
	deadline := time.Now().Add(time.Second)
	for link.Link.Stats().Open <= before && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if link.Link.Stats().Open <= before {
		t.Fatal("blackhole dial was not accepted")
	}
	if _, err := dirty.Write([]byte("PING\n")); err != nil {
		t.Fatalf("write during blackhole: %v", err)
	}
	wantReadTimeout(t, dirty, 300*time.Millisecond)
	if !pingProxy(t, linkBetween(t, rt, 0, 2)) {
		t.Fatal("blackhole on node_0->node_1 took down node_0->node_2")
	}
	a.nemesisRecover(bt, rt, origin)
	wantProxyClosed(t, dirty)
	assertAllPeerHealthy(t, rt)
	for _, l := range rt.ClientLinks {
		ab, ba := l.Link.Profiles()
		if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
			t.Fatalf("client link %d left faulted %s %s", l.To, ab.Mode, ba.Mode)
		}
	}
	if !pingProxy(t, link) {
		t.Fatal("nemesisRecover left node_0->node_1 down")
	}
	recovered, _ := rt.nemesisEvents()
	last := recovered[len(recovered)-1]
	if last.Action != "heal_all" || !strings.Contains(last.Details, "recovery") {
		t.Fatalf("recovery event %+v", last)
	}

	leader := filepath.Join(bt.Dir(), "leader")
	if err := os.WriteFile(leader, []byte("node_2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	a.fireNemesis(bt, rt, yamlNemesisAction{
		Type: "cut_link", From: "leader", To: "random", Mode: "reset", Direction: "outbound", Flow: "both",
		NodeFile: "${dir}/leader",
	}, rand.New(rand.NewSource(3)), origin)
	led, _ := rt.nemesisEvents()
	got := led[len(led)-1]
	if len(got.Targets) != 2 || got.Targets[0] != "node_2" || got.Targets[1] == "node_2" || !strings.HasPrefix(got.Details, "node_2->") {
		t.Fatalf("leader cut %+v", got)
	}
	if !nemesisActionFired(got) {
		t.Fatal("leader cut did not fire")
	}
}

func TestCutLinkOwnedOneSource(t *testing.T) {
	up, closeUp := startLocalEcho(t)
	defer closeUp()
	tagged := make([]*taggedProxy, 3)
	links := make([]*topologyLink, 3)
	for i := 0; i < 3; i++ {
		tagged[i] = newTaggedProxy(t, up, i)
		links[i] = tagged[i].tl
	}
	rt := &topologyRuntime{ProxyMode: "per_node_owned", Nodes: make([]*topologyNode, 3), Links: links}
	y := &YAMLAdapter{}
	origin := time.Now()
	y.fireNemesis(nil, rt, yamlNemesisAction{
		Type: "cut_link", From: "0", To: "1", Mode: "reset", Direction: "both", Flow: "both",
	}, rand.New(rand.NewSource(1)), origin)

	if echoProxy(t, tagged[1], 0) {
		t.Fatal("owned cut left node_0 -> node_1 open")
	}
	if !echoProxy(t, tagged[1], 2) {
		t.Fatal("owned cut closed node_2 -> node_1")
	}
	if echoProxy(t, tagged[0], 1) {
		t.Fatal("owned cut left node_1 -> node_0 open")
	}
	if !echoProxy(t, tagged[2], 0) || !echoProxy(t, tagged[2], 1) {
		t.Fatal("owned cut touched node_2's inbound proxy")
	}
	for _, l := range links {
		ab, ba := l.Link.Profiles()
		if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
			t.Fatalf("owned reset changed the shared profile %d %s %s", l.To, ab.Mode, ba.Mode)
		}
	}

	y.fireNemesis(nil, rt, yamlNemesisAction{Type: "heal_all"}, rand.New(rand.NewSource(1)), origin)
	if !echoProxy(t, tagged[1], 0) || !echoProxy(t, tagged[0], 1) {
		t.Fatal("heal_all left an owned pair refused")
	}

	y.fireNemesis(nil, rt, yamlNemesisAction{
		Type: "cut_link", From: "0", To: "1", Mode: "blackhole", Direction: "outbound", Flow: "both",
	}, rand.New(rand.NewSource(1)), origin)
	dirty := tagged[1].dial(t, 0)
	defer dirty.Close()
	waitTagged(t, tagged[1], 0)
	if _, err := dirty.Write([]byte("hidden")); err != nil {
		t.Fatalf("write during owned blackhole: %v", err)
	}
	wantReadTimeout(t, dirty, 200*time.Millisecond)
	if !echoProxy(t, tagged[1], 2) {
		t.Fatal("owned blackhole closed a different source")
	}
	if !echoProxy(t, tagged[0], 1) {
		t.Fatal("outbound owned blackhole closed the reverse path")
	}
	y.nemesisRecover(nil, rt, origin)
	wantProxyClosed(t, dirty)
	if !echoProxy(t, tagged[1], 0) {
		t.Fatal("nemesisRecover left the owned source blackholed")
	}
}

func TestCutLinkSeedAndNoop(t *testing.T) {
	y := &YAMLAdapter{}
	bt := NewBaseTrial(1, t.TempDir(), "", "cut")
	seq := func(seed int64) string {
		rng := rand.New(rand.NewSource(seed))
		var parts []string
		for i := 0; i < 8; i++ {
			from, to, err := y.cutEndpoints(bt, yamlNemesisAction{From: "random", To: "random"}, 3, rng)
			if err != nil || from == to {
				t.Fatalf("pick %d -> %d err %v", from, to, err)
			}
			parts = append(parts, strconv.Itoa(from)+"->"+strconv.Itoa(to))
		}
		return strings.Join(parts, ",")
	}
	if seq(42) != seq(42) {
		t.Fatal("same seed diverged")
	}
	if seq(42) == seq(43) {
		t.Fatal("different seeds picked the same pairs")
	}
	leader := filepath.Join(bt.Dir(), "leader")
	if err := os.WriteFile(leader, []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	y.cfg.Nemesis.NodeFile = leader
	from, to, err := y.cutEndpoints(bt, yamlNemesisAction{From: "leader", To: "1"}, 3, rand.New(rand.NewSource(1)))
	if err == nil || from != 1 || to != 1 {
		t.Fatalf("leader collision from=%d to=%d err=%v", from, to, err)
	}

	const seed = int64(11)
	aSig := runNemesisFixture(t, seed, cutLinkSeedYAML)
	bSig := runNemesisFixture(t, seed, cutLinkSeedYAML)
	if strings.Join(aSig, "\n") != strings.Join(bSig, "\n") {
		t.Fatalf("seed %d diverged\n%s\n---\n%s", seed, strings.Join(aSig, "\n"), strings.Join(bSig, "\n"))
	}
	cSig := runNemesisFixture(t, seed+1, cutLinkSeedYAML)
	if strings.Join(aSig, "\n") == strings.Join(cSig, "\n") {
		t.Fatal("different seeds produced the same cut_link schedule")
	}
	fired := 0
	for _, line := range aSig {
		if strings.HasPrefix(line, "cut_link|") && strings.Contains(line, "->") && !strings.Contains(line, "no peer links") {
			fired++
		}
	}
	if fired == 0 {
		t.Fatalf("schedule did not fire cut_link: %v", aSig)
	}

	ad, trial, rt, _ := startNemesisYAML(t, 4, cutLinkNoProxyYAML)
	ad.fireNemesis(trial.(*BaseTrial), rt, yamlNemesisAction{
		Type: "cut_link", From: "0", To: "1", Mode: "reset", Direction: "both", Flow: "both",
	}, rand.New(rand.NewSource(4)), time.Now())
	evs, _ := rt.nemesisEvents()
	if len(evs) != 1 || !strings.Contains(evs[0].Details, "no peer links") || nemesisActionFired(evs[0]) || faultActionFired(evs, "cut_link") {
		t.Fatalf("no-proxy event %+v", evs)
	}

	ad, trial, rt, _ = startNemesisYAML(t, 5, cutLinkSingleYAML)
	ad.fireNemesis(trial.(*BaseTrial), rt, yamlNemesisAction{
		Type: "cut_link", From: "random", To: "random", Mode: "blackhole", Direction: "both",
	}, rand.New(rand.NewSource(5)), time.Now())
	evs, _ = rt.nemesisEvents()
	if len(evs) != 1 || !strings.Contains(evs[0].Details, "skipped single node") || nemesisActionFired(evs[0]) || faultActionFired(evs, "cut_link") {
		t.Fatalf("single-node event %+v", evs)
	}
}

func TestProcTrackerReapsRestart(t *testing.T) {
	cmd := exec.Command("sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	pid := cmd.Process.Pid
	noteRestartedProc(cmd)
	go func() {
		_ = cmd.Wait()
		noteProcWaited(pid)
	}()
	t.Cleanup(func() {
		if pidLive(pid) && cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})
	stranded, _ := leftoverProcs()
	if !containsInt(stranded, pid) {
		t.Fatalf("pid %d not stranded in %v", pid, stranded)
	}
	reapTrackedProcs()
	deadline := time.Now().Add(2 * time.Second)
	for pidLive(pid) && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if pidLive(pid) || !procWasWaited(pid) {
		t.Fatalf("pid %d alive=%v waited=%v", pid, pidLive(pid), procWasWaited(pid))
	}
	stranded, zombies := leftoverProcs()
	if containsInt(stranded, pid) || containsInt(zombies, pid) {
		t.Fatalf("left behind stranded=%v zombies=%v", stranded, zombies)
	}
}

func TestNemesisSaveBundle(t *testing.T) {
	path := writeYAML(t, nemesisHealYAML)
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	prev := bundleRun
	t.Cleanup(func() { bundleRun = prev })
	out := t.TempDir()
	bundleRun = bundleCLI{saveDir: out}
	if code := runAdapter(a, "", 5, 1, true, ""); code != 0 {
		t.Fatalf("exit %d", code)
	}
	body, err := os.ReadFile(filepath.Join(out, "nemesis_events.json"))
	if err != nil {
		t.Fatal(err)
	}
	var events []NemesisEvent
	if err := json.Unmarshal(body, &events); err != nil {
		t.Fatal(err)
	}
	if len(events) < 2 || events[len(events)-1].Action != "heal_all" || !strings.Contains(events[len(events)-1].Details, "recovery") {
		t.Fatalf("events %+v", events)
	}
	if _, err := os.Stat(filepath.Join(out, "bundle.json")); err != nil {
		t.Fatal(err)
	}
}

func containsInt(s []int, v int) bool {
	for _, n := range s {
		if n == v {
			return true
		}
	}
	return false
}

const nemesisMixYAML = `
name: nemesis-mix
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 3
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  warmup: 5ms
  duration: 300ms
  interval: 30ms
  quiet_period: 20ms
  actions:
    - { type: heal_all, weight: 1 }
    - { type: pause_node, target: random, pause_duration: 20ms, weight: 5 }
    - { type: kill_node, target: random, restart_delay: 15ms, weight: 3 }
check:
  file_count:
    glob: "${dir}/node*/ready"
    as: ready_files
  rules:
    - if: { ready_files_eq: 3 }
      verdict: PASS
    - else: FAIL
`

const nemesisQuietYAML = `
name: nemesis-quiet
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 3
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  warmup: 10ms
  duration: 30ms
  interval: 30ms
  quiet_period: 150ms
  actions:
    - { type: kill_node, target: "0", restart_delay: 30s, weight: 1 }
check:
  file_count:
    glob: "${dir}/node*/ready"
    as: ready_files
  rules:
    - if: { ready_files_eq: 3 }
      verdict: PASS
    - else: FAIL
`

const nemesisProxyYAML = `
name: nemesis-proxy
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 2
  data_dir: "${dir}/node${i}"
  client_via_proxy: true
  peers: { via_proxy: true }
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}", "${port}", "${peers}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  duration: 20ms
  interval: 20ms
  actions:
    - { type: heal_all }
check:
  rules:
    - else: PASS
`

const cutLinkProxyYAML = `
name: cut-link
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 3
  data_dir: "${dir}/node${i}"
  client_via_proxy: true
  peers: { via_proxy: true }
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}", "${port}", "${peers}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  duration: 20ms
  interval: 20ms
  actions:
    - { type: heal_all }
check:
  rules:
    - else: PASS
`

// This fixture compares scheduled link selections. The bridge tests exercise
// traffic through the links, so these nodes only need to publish readiness.
const cutLinkSeedYAML = `
name: cut-seed
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 3
  data_dir: "${dir}/node${i}"
  peers: { via_proxy: true }
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  warmup: 5ms
  duration: 200ms
  interval: 20ms
  quiet_period: 10ms
  actions:
    - { type: cut_link, from: random, to: random, mode: reset, direction: both, weight: 1 }
properties:
  sometimes:
    - fault_action_fired:
        action: cut_link
check:
  file_count:
    glob: "${dir}/node*/ready"
    as: ready_files
  rules:
    - if: { ready_files_eq: 3 }
      verdict: PASS
    - else: FAIL
`

const cutLinkNoProxyYAML = `
name: cut-noproxy
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 2
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  duration: 20ms
  interval: 20ms
  actions:
    - { type: heal_all }
check:
  rules:
    - else: PASS
`

const cutLinkSingleYAML = `
name: cut-single
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  duration: 20ms
  interval: 20ms
  actions:
    - { type: heal_all }
check:
  rules:
    - else: PASS
`

const nemesisHealYAML = `
name: nemesis-heal
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 2
  data_dir: "${dir}/node${i}"
  ports: { base: 0 }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 300ms
nemesis:
  warmup: 5ms
  duration: 20ms
  interval: 20ms
  quiet_period: 10ms
  actions:
    - { type: heal_all, weight: 1 }
check:
  file_count:
    glob: "${dir}/node*/ready"
    as: ready_files
  rules:
    - if: { ready_files_eq: 2 }
      verdict: PASS
    - else: FAIL
`

func writeYAML(t *testing.T, body string) string {
	t.Helper()
	body = bindHoldPath(t, body)
	path := filepath.Join(t.TempDir(), "nemesis.yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func startNemesisYAML(t *testing.T, seed int64, body string) (*YAMLAdapter, AdapterTrial, *topologyRuntime, *os.File) {
	t.Helper()
	path := writeYAML(t, body)
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	at, err := a.Init(seed, dir, bin)
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	hold, err := a.Start(at, log)
	if err != nil {
		t.Fatal(err)
	}
	rt := at.Data()["topology"].(*topologyRuntime)
	t.Cleanup(func() {
		a.stopTopology(rt)
		if hold.Process != nil {
			_ = hold.Process.Kill()
			_ = hold.Wait()
		}
	})
	at.Data()["rng"] = rand.New(rand.NewSource(seed))
	return a, at, rt, log
}

func linkBetween(t *testing.T, rt *topologyRuntime, from, to int) *topologyLink {
	t.Helper()
	for _, l := range rt.Links {
		if l != nil && l.From == from && l.To == to {
			return l
		}
	}
	t.Fatalf("missing link %d->%d", from, to)
	return nil
}

func assertLinkMode(t *testing.T, rt *topologyRuntime, from, to int, ab, ba proxy.LinkMode) {
	t.Helper()
	l := linkBetween(t, rt, from, to)
	gotA, gotB := l.Link.Profiles()
	if gotA.Mode != ab || gotB.Mode != ba {
		t.Fatalf("%d->%d profiles %s %s, want %s %s", from, to, gotA.Mode, gotB.Mode, ab, ba)
	}
}

func assertAllPeerHealthy(t *testing.T, rt *topologyRuntime) {
	t.Helper()
	for _, l := range append(rt.peerLinkSnap(), rt.clientLinkSnap()...) {
		ab, ba := l.Link.Profiles()
		if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
			t.Fatalf("link %d->%d kind %q profiles %s %s", l.From, l.To, l.Kind, ab.Mode, ba.Mode)
		}
	}
}

func dialProxy(t *testing.T, l *topologyLink) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", l.Listen, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func pingProxy(t *testing.T, l *topologyLink) bool {
	t.Helper()
	c, err := net.DialTimeout("tcp", l.Listen, 300*time.Millisecond)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(300 * time.Millisecond))
	if _, err := c.Write([]byte("PING\n")); err != nil {
		return false
	}
	buf := make([]byte, 5)
	n, err := c.Read(buf)
	return err == nil && string(buf[:n]) == "PONG\n"
}

func wantProxyClosed(t *testing.T, c net.Conn) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	buf := make([]byte, 8)
	_, err := c.Read(buf)
	if err == nil {
		t.Fatal("connection stayed open after heal")
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("connection still open after heal")
	}
}

func wantReadTimeout(t *testing.T, c net.Conn, d time.Duration) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(d))
	buf := make([]byte, 8)
	_, err := c.Read(buf)
	if err == nil {
		t.Fatal("read succeeded")
	}
	ne, ok := err.(net.Error)
	if !ok || !ne.Timeout() {
		t.Fatalf("read err %v, want timeout", err)
	}
}

func startLocalEcho(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(c)
		}
	}()
	return ln.Addr().String(), func() {
		_ = ln.Close()
		<-done
	}
}

type taggedProxy struct {
	tl     *topologyLink
	mu     sync.Mutex
	owners map[string]int
}

func newTaggedProxy(t *testing.T, upstream string, to int) *taggedProxy {
	t.Helper()
	link, err := proxy.New("127.0.0.1:0", upstream)
	if err != nil {
		t.Fatal(err)
	}
	p := &taggedProxy{owners: map[string]int{}}
	link.SetTagger(func(remote net.Addr) (int, bool) {
		// Admit runs as soon as Dial's handshake finishes, which can be before
		// dial records the local address. Wait briefly so the tag is the node
		// the test asked for.
		deadline := time.Now().Add(time.Second)
		for {
			p.mu.Lock()
			tag, ok := p.owners[remote.String()]
			p.mu.Unlock()
			if ok {
				if tag < 0 {
					return 0, false
				}
				return tag, true
			}
			if time.Now().After(deadline) {
				return 0, false
			}
			time.Sleep(time.Millisecond)
		}
	})
	if err := link.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = link.Close() })
	p.tl = &topologyLink{From: -1, To: to, Link: link, Listen: link.Addr().String(), Upstream: upstream}
	return p
}

func (p *taggedProxy) dial(t *testing.T, tag int) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", p.tl.Listen, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.owners[c.LocalAddr().String()] = tag
	p.mu.Unlock()
	return c
}

func echoProxy(t *testing.T, p *taggedProxy, tag int) bool {
	t.Helper()
	c := p.dial(t, tag)
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(400 * time.Millisecond))
	if _, err := c.Write([]byte("ping")); err != nil {
		return false
	}
	buf := make([]byte, 4)
	_, err := io.ReadFull(c, buf)
	return err == nil && string(buf) == "ping"
}

func waitTagged(t *testing.T, p *taggedProxy, tag int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for p.tl.Link.TagStats(tag).Open < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if p.tl.Link.TagStats(tag).Open < 1 {
		t.Fatalf("tag %d not open: %+v", tag, p.tl.Link.TagStats(tag))
	}
}

func stripAlreadyPaused(sigs []string) []string {
	out := make([]string, len(sigs))
	for i, sig := range sigs {
		out[i] = strings.ReplaceAll(sig, " error=node already paused", "")
		out[i] = strings.ReplaceAll(out[i], "error=node already paused", "")
	}
	return out
}

func runNemesisFixture(t *testing.T, seed int64, body string) []string {
	t.Helper()
	a, at, rt, _ := startNemesisYAML(t, seed, body)
	if _, _, err := a.WaitBeforeKill(at, seed); err != nil {
		t.Fatal(err)
	}
	events, _ := rt.nemesisEvents()
	sigs := make([]string, len(events))
	for i, e := range events {
		sigs[i] = e.Action + "|" + strings.Join(e.Targets, ",") + "|" + e.Mode + "|" + e.Direction + "|" + e.Flow + "|" + e.Details
	}
	cr := a.CheckNamed(at, true, "nemesis")
	if cr.Verdict != "PASS" {
		t.Fatalf("seed %d verdict %s %v", seed, cr.Verdict, cr.Problems)
	}
	return sigs
}
