package main

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type memStore struct {
	objects map[string][]byte
}

func (m *memStore) getObject(_ context.Context, key string) (int, []byte, error) {
	body, ok := m.objects[key]
	if !ok {
		return http.StatusNotFound, nil, nil
	}
	return http.StatusOK, body, nil
}

func (m *memStore) listKeys(_ context.Context) (map[string]struct{}, error) {
	out := make(map[string]struct{}, len(m.objects))
	for k := range m.objects {
		out[k] = struct{}{}
	}
	return out, nil
}

func TestVerifyPlantedMissingObjectFails(t *testing.T) {
	dir := t.TempDir()
	hist := filepath.Join(dir, "history.ndjson")
	inline, _, err := encodePayload("k0", "v-inline")
	if err != nil {
		t.Fatal(err)
	}
	shard, _, err := encodePayload("k1", "v-shard")
	if err != nil {
		t.Fatal(err)
	}
	body := "" +
		`{"op":"put","key":"k0","value":"v-inline","status":"ok"}` + "\n" +
		`{"op":"put","key":"k1","value":"v-shard","status":"ok"}` + "\n"
	if err := os.WriteFile(hist, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}

	store := &memStore{objects: map[string][]byte{
		"k0": inline,
		"k1": shard,
	}}
	if _, err := verifyConvergence(store, hist, dir); err != nil {
		t.Fatalf("complete store failed verification: %v", err)
	}

	delete(store.objects, "k1")
	_, err = verifyConvergence(store, hist, dir)
	if err == nil {
		t.Fatal("planted missing object passed verification")
	}
	if !strings.Contains(err.Error(), "k1") {
		t.Fatalf("missing-object error %q does not name k1", err)
	}
	logged, readErr := os.ReadFile(filepath.Join(dir, "verify-errors.log"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(logged), "k1") {
		t.Fatalf("verify-errors.log %q does not name k1", logged)
	}
}

func TestPayloadClassesHitBothWritePaths(t *testing.T) {
	inline, class, err := encodePayload("k0", "v0")
	if err != nil {
		t.Fatal(err)
	}
	if class != classInline || len(inline) != smallObjectSize {
		t.Fatalf("k0 class=%s size=%d", class, len(inline))
	}
	if len(inline) > inlineObjectMax {
		t.Fatalf("inline object %d exceeds %d", len(inline), inlineObjectMax)
	}
	shard, class, err := encodePayload("k1", "v1")
	if err != nil {
		t.Fatal(err)
	}
	if class != classShard || len(shard) != shardObjectSize {
		t.Fatalf("k1 class=%s size=%d", class, len(shard))
	}
	if len(shard) <= inlineObjectMax {
		t.Fatalf("sharded object %d is not above inline max %d", len(shard), inlineObjectMax)
	}
}

func TestVerifyVacuousHistoryFails(t *testing.T) {
	dir := t.TempDir()
	hist := filepath.Join(dir, "history.ndjson")
	if err := os.WriteFile(hist, []byte(`{"op":"get","key":"k0","value":"","status":"ok"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err := verifyConvergence(&memStore{objects: map[string][]byte{}}, hist, dir)
	if err == nil {
		t.Fatal("vacuous history passed verification")
	}
}
