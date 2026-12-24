package proxy

import (
	"bufio"
	"fmt"
	"math/rand"
	"net"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestSeededDelayAndDrop(t *testing.T) {
	const n = 32
	a := sampleDelays(rand.New(rand.NewSource(42)), 20*time.Millisecond, 5*time.Millisecond, n)
	b := sampleDelays(rand.New(rand.NewSource(42)), 20*time.Millisecond, 5*time.Millisecond, n)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("same seed produced different delays\n%v\n%v", a, b)
	}
	varied := false
	for _, d := range a {
		if d < 15*time.Millisecond || d > 25*time.Millisecond {
			t.Fatalf("delay %s outside [15ms, 25ms]", d)
		}
		if d != a[0] {
			varied = true
		}
	}
	if !varied {
		t.Fatal("jitter did not change the delay")
	}

	dropsA := sampleDrops(rand.New(rand.NewSource(7)), 0.5, 64)
	dropsB := sampleDrops(rand.New(rand.NewSource(7)), 0.5, 64)
	if !reflect.DeepEqual(dropsA, dropsB) {
		t.Fatal("same seed produced different drops")
	}
	sawDrop, sawKeep := false, false
	for _, drop := range dropsA {
		if drop {
			sawDrop = true
		} else {
			sawKeep = true
		}
	}
	if !sawDrop || !sawKeep {
		t.Fatalf("drop sample was uniform: %v", dropsA)
	}
	if randDrop(nil, 0.5) {
		t.Fatal("nil rng dropped a partial rate")
	}
	if !randDrop(nil, 1) {
		t.Fatal("nil rng kept a certain drop")
	}
}

func sampleDelays(rng *rand.Rand, latency, jitter time.Duration, n int) []time.Duration {
	out := make([]time.Duration, n)
	for i := range out {
		out[i] = randDelay(rng, latency, jitter)
	}
	return out
}

func sampleDrops(rng *rand.Rand, rate float64, n int) []bool {
	out := make([]bool, n)
	for i := range out {
		out[i] = randDrop(rng, rate)
	}
	return out
}

func TestModeDegradedDropNeverSplicesStream(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	// Server validates that frames arrive strictly in order with zero gaps.
	serverDone := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

		sc := bufio.NewScanner(conn)
		expected := 0
		for sc.Scan() {
			got, err := strconv.Atoi(sc.Text())
			if err != nil {
				serverDone <- fmt.Errorf("corrupted frame %q: %w", sc.Text(), err)
				return
			}
			if got != expected {
				serverDone <- fmt.Errorf("stream spliced: got frame %d, want %d", got, expected)
				return
			}
			expected++
		}
		serverDone <- nil
	}()

	link, err := New("127.0.0.1:0", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if err := link.Start(); err != nil {
		t.Fatal(err)
	}
	defer link.Close()

	if err := link.Apply(FaultProfile{
		Mode:     ModeDegraded,
		DropRate: 0.25,
	}, rand.New(rand.NewSource(1))); err != nil {
		t.Fatal(err)
	}

	client, err := net.Dial("tcp", link.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if tc, ok := client.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}

	dropped := false
	for i := 0; i < 200; i++ {
		_ = client.SetWriteDeadline(time.Now().Add(time.Second))
		if _, err := fmt.Fprintf(client, "%d\n", i); err != nil {
			dropped = true
			break
		}
		// Give the relay a chance to read this frame as its own chunk so
		// DropRate=0.25 can fire before later frames coalesce.
		time.Sleep(2 * time.Millisecond)
	}
	_ = client.Close()

	if err := <-serverDone; err != nil {
		t.Fatalf("TCP stream integrity violated: %v", err)
	}
	if !dropped {
		t.Fatal("expected degraded DropRate=0.25 to reset the connection within 200 frames")
	}
}
