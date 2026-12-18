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

func TestLinkStartListener(t *testing.T) {
	upstream, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	go func() {
		for {
			c, err := upstream.Accept()
			if err != nil {
				return
			}
			_, _ = c.Write([]byte("pong"))
			_ = c.Close()
		}
	}()

	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wantAddr := ln.Addr().String()

	link, err := proxy.New(wantAddr, upstream.Addr().String())
	if err != nil {
		_ = ln.Close()
		t.Fatal(err)
	}
	if err := link.StartListener(nil); err == nil {
		_ = ln.Close()
		t.Fatal("StartListener(nil) succeeded")
	}
	if err := link.StartListener(ln); err != nil {
		_ = ln.Close()
		t.Fatalf("StartListener: %v", err)
	}
	t.Cleanup(func() { _ = link.Close() })

	if got := link.Addr().String(); got != wantAddr {
		t.Fatalf("Addr() = %q, want %q", got, wantAddr)
	}
	if err := link.Start(); err == nil {
		t.Fatal("Start after StartListener succeeded")
	}
	if err := link.StartListener(ln); err == nil {
		t.Fatal("second StartListener succeeded")
	}

	conn, err := net.DialTimeout("tcp4", wantAddr, time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	buf := make([]byte, 4)
	_ = conn.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := conn.Read(buf); err != nil {
		_ = conn.Close()
		t.Fatalf("read via proxy: %v", err)
	}
	_ = conn.Close()
	if string(buf) != "pong" {
		t.Fatalf("got %q, want pong", string(buf))
	}

	if err := link.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ln2, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	if err := link.StartListener(ln2); err == nil {
		t.Fatal("StartListener after Close succeeded")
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
