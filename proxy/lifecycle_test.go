package proxy_test

import (
	"net"
	"testing"
	"time"

	"github.com/kriyanshii/fuss/proxy"
)

func TestLinkLifecycle(t *testing.T) {
	for _, addresses := range [][2]string{{"", "127.0.0.1:1"}, {"127.0.0.1:0", ""}} {
		if _, err := proxy.New(addresses[0], addresses[1]); err == nil {
			t.Errorf("New%v accepted an empty address", addresses)
		}
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	link, err := proxy.New(listener.Addr().String(), listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = link.Close() })
	if link.Addr() != nil {
		t.Fatal("unstarted link has a listener")
	}
	if err := link.Start(); err == nil {
		t.Fatal("Start succeeded on an occupied port")
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := link.Start(); err != nil {
		t.Fatal(err)
	}
	if err := link.Start(); err == nil {
		t.Fatal("second Start succeeded")
	}
	if err := link.Close(); err != nil {
		t.Fatal(err)
	}
	if err := link.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := link.Start(); err == nil || link.Addr() != nil {
		t.Fatalf("closed link restarted: addr=%v, err=%v", link.Addr(), err)
	}
}

func TestDirectionalHealPreservesOppositeProfile(t *testing.T) {
	link, err := proxy.New("127.0.0.1:0", "127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	degraded := proxy.FaultProfile{Mode: proxy.ModeDegraded, Direction: proxy.DirAToB, Latency: time.Millisecond}
	blackhole := proxy.FaultProfile{Mode: proxy.ModeBlackhole, Direction: proxy.DirBToA}
	for _, profile := range []proxy.FaultProfile{degraded, blackhole, {Mode: proxy.ModeHealthy, Direction: proxy.DirAToB}} {
		if err := link.Apply(profile, nil); err != nil {
			t.Fatal(err)
		}
	}
	a, b := link.Profiles()
	if a != (proxy.FaultProfile{Mode: proxy.ModeHealthy, Direction: proxy.DirAToB}) || b != blackhole {
		t.Fatalf("profiles after one-way heal = %+v, %+v", a, b)
	}
	if !link.Stats().LastHeal.IsZero() {
		t.Fatal("partial heal reported a fully healed link")
	}
	if err := link.Apply(proxy.FaultProfile{Mode: proxy.ModeHealthy, Direction: proxy.DirBToA}, nil); err != nil {
		t.Fatal(err)
	}
	a, b = link.Profiles()
	if a.Mode != proxy.ModeHealthy || b.Mode != proxy.ModeHealthy || link.Stats().LastHeal.IsZero() {
		t.Fatalf("profiles after both directions healed = %+v, %+v, stats=%+v", a, b, link.Stats())
	}
}
