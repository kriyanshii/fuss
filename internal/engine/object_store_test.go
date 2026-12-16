package engine

import (
	"context"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/proxy"
)

func TestObjectStoreUpstreamRejected(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "bad.yaml")
	body := []byte(`
name: bad-upstream
binary: { default: hold }
topology:
  nodes: 1
  object_store: { upstream: "127.0.0.1" }
  start: ["hold", "${data_dir}"]
`)
	if err := os.WriteFile(path, []byte(bindHoldPath(t, string(body))), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadYAMLTarget(path); err == nil || !strings.Contains(err.Error(), "object_store.upstream") {
		t.Fatalf("err=%v", err)
	}
}

func TestIsolateObjectStoreNoLinkIsVacuous(t *testing.T) {
	a := &YAMLAdapter{}
	rt := &topologyRuntime{}
	got := a.isolateObjectStore(rt, 0, yamlNemesisAction{Mode: "blackhole", Flow: "both"}, rand.New(rand.NewSource(1)))
	if got != "no object store link" {
		t.Fatalf("got %q", got)
	}
	ev := NemesisEvent{Action: "isolate_object_store", Details: got}
	if nemesisActionFired(ev) || faultActionFired([]NemesisEvent{ev}, "isolate_object_store") {
		t.Fatal("vacuous fault counted")
	}
}

func TestObjectStoreProxyBlackholeOneNode(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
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
	dir := t.TempDir()
	path := filepath.Join(dir, "s3.yaml")
	body := []byte(`
name: object-store-proxy
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 2
  data_dir: "${dir}/node${i}"
  object_store: { upstream: "` + ln.Addr().String() + `" }
  ports: { base: 0 }
  start:
    - /bin/sh
    - -c
    - 'echo ${object_store_url} > ${data_dir}/s3url; exec ${binary} ${data_dir}'
  ready:
    file: "${data_dir}/ready"
    contains: READY
    timeout: 2s
  stop_grace: 200ms
`)
	if err := os.WriteFile(path, []byte(bindHoldPath(t, string(body))), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	trialDir := t.TempDir()
	at, err := a.Init(1, trialDir, bin)
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(trialDir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	hold, err := a.Start(at, log)
	if err != nil {
		t.Fatal(err)
	}
	rt := at.Data()["topology"].(*topologyRuntime)
	t.Cleanup(func() {
		a.stopTopology(rt)
		if hold != nil && hold.Process != nil {
			_ = hold.Process.Kill()
			_, _ = hold.Process.Wait()
		}
	})
	if len(rt.ObjectLinks) != 2 || len(rt.Links) != 0 {
		t.Fatalf("object links=%d peer links=%d", len(rt.ObjectLinks), len(rt.Links))
	}
	for i, l := range rt.ObjectLinks {
		if l.Kind != "object_store" || l.To != i || l.Upstream != ln.Addr().String() {
			t.Fatalf("link %d %+v", i, l)
		}
		wrote, err := os.ReadFile(filepath.Join(trialDir, "node"+strconv.Itoa(i), "s3url"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(string(wrote)) != "http://"+rt.ObjectProxies[i] {
			t.Fatalf("node %d wrote %q", i, wrote)
		}
	}
	echo := func(addr, payload string) {
		t.Helper()
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatalf("dial %s: %v", addr, err)
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Write([]byte(payload)); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatalf("read %s: %v", addr, err)
		}
		if string(buf) != payload {
			t.Fatalf("got %q want %q", buf, payload)
		}
	}
	echo(rt.ObjectProxies[0], "node-0")
	echo(rt.ObjectProxies[1], "node-1")

	note := a.isolateObjectStore(rt, 0, yamlNemesisAction{Mode: "blackhole", Flow: "both"}, rand.New(rand.NewSource(1)))
	if note != "" {
		t.Fatalf("isolate: %s", note)
	}
	if !faultActionFired([]NemesisEvent{{Action: "isolate_object_store", Targets: []string{"node_0"}}}, "isolate_object_store") {
		t.Fatal("fired")
	}
	hung, err := net.DialTimeout("tcp", rt.ObjectProxies[0], time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer hung.Close()
	if _, err := hung.Write([]byte("hang")); err != nil {
		t.Fatal(err)
	}
	_ = hung.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	start := time.Now()
	buf := make([]byte, 4)
	_, rerr := hung.Read(buf)
	elapsed := time.Since(start)
	ne, ok := rerr.(net.Error)
	if rerr == nil || !ok || !ne.Timeout() || elapsed < 150*time.Millisecond {
		t.Fatalf("blackhole read err=%v after %s", rerr, elapsed)
	}
	echo(rt.ObjectProxies[1], "still-1")

	a.nemesisHealAll(rt)
	ab, ba := rt.ObjectLinks[0].Link.Profiles()
	if ab.Mode != proxy.ModeHealthy || ba.Mode != proxy.ModeHealthy {
		t.Fatalf("after heal ab=%s ba=%s", ab.Mode, ba.Mode)
	}
	echo(rt.ObjectProxies[0], "healed-0")
	echo(rt.ObjectProxies[1], "healed-1")

	addr := rt.ObjectProxies[0]
	if err := a.stopTopology(rt); err != nil {
		t.Fatal(err)
	}
	if c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("proxy still accepted after stop")
	}
}

func TestObjectStoreStartCancelled(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cancel.yaml")
	body := []byte(`
name: object-store-cancel
binary:
  default: hold
  extra: ["./testdata/yaml/topology/hold"]
topology:
  nodes: 1
  data_dir: "${dir}/node${i}"
  object_store: { upstream: "127.0.0.1:9" }
  start: ["${binary}", "${data_dir}"]
  ready:
    file: "${data_dir}/ready"
    timeout: 1s
`)
	if err := os.WriteFile(path, []byte(bindHoldPath(t, string(body))), 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := LoadYAMLTarget(path)
	if err != nil {
		t.Fatal(err)
	}
	bin, _, err := a.ResolveBinary("")
	if err != nil {
		t.Fatal(err)
	}
	at, err := a.Init(1, t.TempDir(), bin)
	if err != nil {
		t.Fatal(err)
	}
	trial := at.(*BaseTrial)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	trial.ctx = ctx
	log, err := os.Create(filepath.Join(trial.Dir(), "log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	hold, err := a.Start(at, log)
	if err == nil {
		if hold != nil && hold.Process != nil {
			_ = hold.Process.Kill()
		}
		t.Fatal("pre-cancelled start returned nil error")
	}
	if hold != nil {
		t.Fatal("pre-cancelled start returned a process")
	}
}
