package engine

import (
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/proxy"
)

func TestReplayPartitionKeepsRecordedMinority(t *testing.T) {
	for _, direction := range []string{"inbound", "outbound", "both"} {
		t.Run(direction, func(t *testing.T) {
			rt := &topologyRuntime{Nodes: make([]*topologyNode, 3), Nemesis: &nemesisRun{}}
			for from := range rt.Nodes {
				for to := range rt.Nodes {
					if from == to {
						continue
					}
					link, err := proxy.New("127.0.0.1:0", "127.0.0.1:1")
					if err != nil {
						t.Fatal(err)
					}
					rt.Links = append(rt.Links, &topologyLink{From: from, To: to, Link: link})
				}
			}
			y := &YAMLAdapter{}
			action := yamlNemesisAction{Type: "partition_halves", Mode: "blackhole", Direction: direction}
			y.cfg.Nemesis.Actions = []yamlNemesisAction{action}
			rng := rand.New(rand.NewSource(17))
			trial := NewBaseTrial(17, t.TempDir(), "", "partition")
			origin := time.Now()

			// Exercise the scheduled action before replaying a different minority.
			y.fireNemesis(trial, rt, action, rng, origin)
			events, _ := rt.nemesisEvents()
			if len(events) != 1 || !strings.Contains(events[0].Details, "minority=node_") {
				t.Fatalf("scheduled partition = %+v", events)
			}
			y.nemesisHealAll(rt)
			generated, ok := minorityFromDetails(events[0].Details)
			if !ok || len(generated) != 1 {
				t.Fatalf("scheduled minority = %v, %v", generated, ok)
			}
			minority := (generated[0] + 1) % len(rt.Nodes)
			y.replayNemesisEvent(trial, rt, NemesisEvent{
				Action: "partition_halves", Details: "minority=" + nodeName(minority),
			}, rng, origin)
			events, _ = rt.nemesisEvents()
			wantLinks := "links=2"
			if direction == "both" {
				wantLinks = "links=4"
			}
			if len(events) != 2 || !strings.Contains(events[1].Details, "minority="+nodeName(minority)) || !strings.Contains(events[1].Details, wantLinks) {
				t.Fatalf("replayed partition = %+v", events)
			}
			for _, link := range rt.Links {
				want := proxy.ModeHealthy
				if direction != "outbound" && link.To == minority || direction != "inbound" && link.From == minority {
					want = proxy.ModeBlackhole
				}
				a, b := link.Link.Profiles()
				if a.Mode != want || b.Mode != want {
					t.Errorf("link %d->%d profiles = %s, %s, want %s", link.From, link.To, a.Mode, b.Mode, want)
				}
			}
		})
	}
}

func TestLeaderWatchReportsChangeAndCopiesSamples(t *testing.T) {
	trial := NewBaseTrial(1, t.TempDir(), "", "leader")
	y := &YAMLAdapter{}
	y.cfg.Properties.Sometimes = []yamlProperty{
		{Name: "leader_changed", LeaderChanged: &yamlLeaderChanged{NodeFile: "${dir}/leader"}},
		{Name: "same_file", LeaderChanged: &yamlLeaderChanged{NodeFile: "${dir}/leader"}},
	}
	path := filepath.Join(trial.Dir(), "leader")
	if err := os.WriteFile(path, []byte(" node_0\nignored\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	watch := y.startLeaderWatch(trial)
	defer watch.finish()
	// Rename to ensure a concurrent sample can only see a complete value.
	next := path + ".next"
	if err := os.WriteFile(next, []byte("node_1"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, path); err != nil {
		t.Fatal(err)
	}
	got := watch.finish()
	if len(got) != 1 || !slices.Equal(got[path], []string{"node_0", "node_1"}) {
		t.Fatalf("leader samples = %v", got)
	}
	got[path][0] = "modified"
	trial.Data()["leader_samples"] = watch.finish()
	properties, verdict := y.evalProperties(trial)
	if len(properties) != 2 || !properties[0].Hit || !properties[1].Hit || verdict.Verdict != "PASS" {
		t.Fatalf("leader properties = %+v, verdict = %+v", properties, verdict)
	}
}
