package main

import (
	"strings"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	body, err := encodePayload("k0", "v-k0")
	if err != nil {
		t.Fatal(err)
	}
	if len(body) != objectSize {
		t.Fatalf("size %d, want %d", len(body), objectSize)
	}
	got, err := decodePayload(body)
	if err != nil {
		t.Fatal(err)
	}
	if got != "v-k0" {
		t.Fatalf("value %q", got)
	}
}

func TestDecodeRejectsDigestMismatch(t *testing.T) {
	body, err := encodePayload("k0", "good")
	if err != nil {
		t.Fatal(err)
	}
	corrupt := []byte(strings.Replace(string(body), "good", "evil", 1))
	if _, err := decodePayload(corrupt); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("digest mismatch: %v", err)
	}
}

func TestDecodeRejectsTruncatedBody(t *testing.T) {
	body, err := encodePayload("k0", "good")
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
