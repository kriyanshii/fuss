package main

import (
	"testing"
	"time"
)

func TestOpTimeoutReturnsBeforeHostDeadline(t *testing.T) {
	got := opTimeout(8000)
	if got != 7750*time.Millisecond {
		t.Fatalf("opTimeout(8000)=%s, want 7.75s", got)
	}
	if opTimeout(0) != 2*time.Second {
		t.Fatalf("default timeout %s", opTimeout(0))
	}
	if opTimeout(200) != 200*time.Millisecond {
		t.Fatalf("short timeout %s", opTimeout(200))
	}
}
