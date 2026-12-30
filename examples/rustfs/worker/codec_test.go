package main

import (
	"strings"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		key      string
		override int
		wantSize int
	}{
		{"k0", 0, smallObjectSize},
		{"k1", 0, midObjectSize},
		{"k2", largeObjectSize, largeObjectSize},
	} {
		body, err := encodePayload(tc.key, "v-"+tc.key, tc.override)
		if err != nil {
			t.Fatalf("%s: %v", tc.key, err)
		}
		if len(body) != tc.wantSize {
			t.Fatalf("%s size %d, want %d", tc.key, len(body), tc.wantSize)
		}
		got, err := decodePayload(body)
		if err != nil {
			t.Fatalf("%s decode: %v", tc.key, err)
		}
		if got != "v-"+tc.key {
			t.Fatalf("%s value %q", tc.key, got)
		}
	}
}

func TestDecodeRejectsDigestMismatch(t *testing.T) {
	body, err := encodePayload("k0", "good", 0)
	if err != nil {
		t.Fatal(err)
	}
	corrupt := []byte(strings.Replace(string(body), "good", "evil", 1))
	if _, err := decodePayload(corrupt); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("digest mismatch: %v", err)
	}
}

func TestDecodeRejectsTruncatedBody(t *testing.T) {
	body, err := encodePayload("k0", "good", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodePayload(body[:len(body)-1]); err == nil {
		t.Fatal("expected truncated body to fail")
	}
}

func TestKeyIndexRejectsBadKeys(t *testing.T) {
	if _, err := keyIndex("obj"); err == nil {
		t.Fatal("expected bad key")
	}
}
