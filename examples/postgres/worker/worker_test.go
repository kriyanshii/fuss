package main

import (
	"bytes"
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSCRAMSHA256RFC7677 verifies our pure-stdlib SCRAM-SHA-256 implementation
// against the official RFC 7677 Section 3 test vector.
func TestSCRAMSHA256RFC7677(t *testing.T) {
	// RFC 7677 Section 3 uses "n,,n=user,r=rOprNGfwEbeRWgbNEkqO", password "pencil".
	// Override clientFirstBare to match the RFC vector username "user".
	c := newSCRAMClientWithNonce("pencil", "rOprNGfwEbeRWgbNEkqO")
	c.clientFirstBare = "n=user,r=rOprNGfwEbeRWgbNEkqO"

	serverFirst := "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
	gotFinal, err := c.processServerFirst(serverFirst)
	if err != nil {
		t.Fatalf("processServerFirst: %v", err)
	}
	wantFinal := "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
	if gotFinal != wantFinal {
		t.Fatalf("client-final mismatch:\n got: %s\nwant: %s", gotFinal, wantFinal)
	}

	serverFinal := "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
	if err := c.verifyServerFinal(serverFinal); err != nil {
		t.Fatalf("verifyServerFinal valid: %v", err)
	}
	if err := c.verifyServerFinal("v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="); err == nil {
		t.Fatal("verifyServerFinal accepted invalid signature")
	}
}

func TestMD5Password(t *testing.T) {
	// Known PostgreSQL MD5 vector: user="postgres", pass="secret", salt={1,2,3,4}.
	got := md5Password("postgres", "secret", [4]byte{1, 2, 3, 4})
	if !strings.HasPrefix(got, "md5") || len(got) != 35 {
		t.Fatalf("unexpected md5 format: %q", got)
	}
	// Deterministic check.
	if again := md5Password("postgres", "secret", [4]byte{1, 2, 3, 4}); again != got {
		t.Fatalf("non-deterministic md5: %q vs %q", got, again)
	}
	// Different salt changes hash.
	if diff := md5Password("postgres", "secret", [4]byte{1, 2, 3, 5}); diff == got {
		t.Fatal("md5 hash did not depend on salt")
	}
}

func TestParseMopsStrictValidation(t *testing.T) {
	valid := []struct {
		name    string
		raw     string
		wantKey int64
	}{
		{"fuss_key_k0", `[["r","k0",null],["append","k0",7]]`, 0},
		{"fuss_key_k42", `[["r","k42",null],["append","k42",99]]`, 42},
		{"string_int_key", `[["r","12",null],["append","12",-5]]`, 12},
		{"raw_int_key", `[["r",7,null],["append",7,1]]`, 7},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			mops, err := parseMops(json.RawMessage(tc.raw))
			if err != nil {
				t.Fatalf("parseMops(%s) failed: %v", tc.raw, err)
			}
			if len(mops) != 2 || mops[0].sqlKey != tc.wantKey || mops[1].sqlKey != tc.wantKey {
				t.Fatalf("unexpected parsed mops: %+v", mops)
			}
		})
	}

	invalid := []struct {
		name string
		raw  string
	}{
		{"empty_array", `[]`},
		{"null", `null`},
		{"arity_2", `[["r","k0"]]`},
		{"arity_4", `[["r","k0",null,1]]`},
		{"sql_injection_key", `[["r","k0; DROP TABLE list_ops",null]]`},
		{"sql_injection_num", `[["r","0 OR 1=1",null]]`},
		{"leading_zero_key", `[["r","k01",null]]`},
		{"negative_k_key", `[["r","k-1",null]]`},
		{"string_append_val", `[["append","k0","1"]]`},
		{"float_append_val", `[["append","k0",1.5]]`},
		{"null_append_val", `[["append","k0",null]]`},
		{"overflow_int32_val", `[["append","k0",999999999999]]`},
		{"unknown_op", `[["w","k0",1]]`},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			if mops, err := parseMops(json.RawMessage(tc.raw)); err == nil {
				t.Fatalf("parseMops(%s) unexpectedly succeeded: %+v", tc.raw, mops)
			}
		})
	}
}

func TestEncodeMopsEmptyReadVsNull(t *testing.T) {
	mops, err := parseMops(json.RawMessage(`[["r","k0",null],["append","k0",1]]`))
	if err != nil {
		t.Fatalf("parseMops: %v", err)
	}

	okRaw, err := encodeMopsOK(mops, [][]int64{nil, nil})
	if err != nil {
		t.Fatalf("encodeMopsOK: %v", err)
	}
	if string(okRaw) != `[["r","k0",[]],["append","k0",1]]` {
		t.Fatalf("empty read must encode as [], got %s", okRaw)
	}

	nullRaw, err := encodeMopsNull(mops)
	if err != nil {
		t.Fatalf("encodeMopsNull: %v", err)
	}
	if string(nullRaw) != `[["r","k0",null],["append","k0",1]]` {
		t.Fatalf("info read must encode as null, got %s", nullRaw)
	}
}

func TestConflictErrorClassification(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&PGError{Code: "40001", Message: "could not serialize access"}, true},
		{&PGError{Code: "40P01", Message: "deadlock detected"}, true},
		{&PGError{Code: "XX000", Message: "tx read conflict"}, true},
		{&PGError{Code: "", Message: "Serialization failure on snapshot"}, true},
		{&PGError{Code: "", Message: "could not serialize due to concurrent update"}, true},
		{&PGError{Code: "58030", Message: "disk I/O error"}, false},
		{&PGError{Code: "42P01", Message: "relation does not exist"}, false},
	}
	for _, tc := range cases {
		if got := isConflictError(tc.err); got != tc.want {
			t.Errorf("isConflictError(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestDialectSchemasAndIsolation(t *testing.T) {
	pgCfg := Config{Dialect: "postgres", Isolation: "repeatable read"}
	if err := pgCfg.normalize(); err != nil {
		t.Fatalf("postgres normalize: %v", err)
	}
	if pgCfg.beginStatement() != "BEGIN ISOLATION LEVEL REPEATABLE READ" {
		t.Fatalf("unexpected postgres begin: %q", pgCfg.beginStatement())
	}
	if stmts := pgCfg.schemaStatements(); len(stmts) != 1 || !strings.Contains(stmts[0], "list_state") || !strings.Contains(stmts[0], "k INT PRIMARY KEY") {
		t.Fatalf("unexpected postgres DDL: %v", stmts)
	}

	immuCfg := Config{Dialect: "immudb", Isolation: "SERIALIZABLE"}
	if err := immuCfg.normalize(); err != nil {
		t.Fatalf("immudb normalize: %v", err)
	}
	if immuCfg.beginStatement() != "BEGIN TRANSACTION" {
		t.Fatalf("unexpected immudb begin: %q", immuCfg.beginStatement())
	}
	if stmts := immuCfg.schemaStatements(); len(stmts) != 1 || !strings.Contains(stmts[0], "list_state") || !strings.Contains(stmts[0], "VARCHAR(65535)") || !strings.Contains(stmts[0], "PRIMARY KEY (k)") {
		t.Fatalf("unexpected immudb DDL: %v", stmts)
	}

	bad := Config{Dialect: "postgres", Isolation: "READ UNCOMMITTED; DROP TABLE list_ops"}
	if err := bad.normalize(); err == nil {
		t.Fatal("expected invalid isolation error")
	}
}

func TestWorkerRunPreCancelledCtx(t *testing.T) {
	w, err := NewWorker(Config{Dialect: "postgres", Isolation: "SERIALIZABLE"})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out bytes.Buffer
	if err := w.Run(ctx, strings.NewReader(""), &out); err != nil {
		t.Fatalf("Run with pre-cancelled ctx returned error: %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("expected no output on pre-cancelled ctx, got %q", out.String())
	}
}

func TestRangeProbeSQLFormat(t *testing.T) {
	cases := []struct {
		k    int64
		want string
	}{
		{0, "SELECT COUNT(*) FROM list_state WHERE k BETWEEN -1 AND 1"},
		{3, "SELECT COUNT(*) FROM list_state WHERE k BETWEEN 2 AND 4"},
		{-5, "SELECT COUNT(*) FROM list_state WHERE k BETWEEN -6 AND -4"},
		{math.MinInt32, "SELECT COUNT(*) FROM list_state WHERE k BETWEEN -2147483649 AND -2147483647"},
		{math.MaxInt32, "SELECT COUNT(*) FROM list_state WHERE k BETWEEN 2147483646 AND 2147483648"},
	}
	for _, tc := range cases {
		if got := formatRangeProbeSQL(tc.k); got != tc.want {
			t.Errorf("formatRangeProbeSQL(%d) = %q, want %q", tc.k, got, tc.want)
		}
	}
}

func TestParseValsList(t *testing.T) {
	if got, err := parseValsList(""); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("parseValsList empty = (%v, %v), want non-nil []", got, err)
	}
	got, err := parseValsList("1,2,1,-5")
	if err != nil || len(got) != 4 || got[0] != 1 || got[1] != 2 || got[2] != 1 || got[3] != -5 {
		t.Fatalf("parseValsList valid = (%v, %v)", got, err)
	}
	if s := formatValsList(got); s != "1,2,1,-5" {
		t.Fatalf("formatValsList = %q, want 1,2,1,-5", s)
	}
	for _, bad := range []string{"1,,2", "abc", "1,2.5"} {
		if _, err := parseValsList(bad); err == nil {
			t.Errorf("parseValsList(%q) unexpectedly succeeded", bad)
		}
	}
}

func TestParseFlagsRangeProbe(t *testing.T) {
	cfgDefault, _, err := parseFlags([]string{"-dialect", "immudb", "-port", "5432"})
	if err != nil {
		t.Fatalf("parseFlags default: %v", err)
	}
	if cfgDefault.RangeProbe {
		t.Fatal("expected -range-probe default to be false")
	}

	cfgEnabled, _, err := parseFlags([]string{"-dialect", "immudb", "-port", "5432", "-range-probe"})
	if err != nil {
		t.Fatalf("parseFlags enabled: %v", err)
	}
	if !cfgEnabled.RangeProbe {
		t.Fatal("expected -range-probe to be true when passed")
	}
}

func TestAppendAckLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "acks.txt")
	mops, err := parseMops(json.RawMessage(`[["r","k0",null],["append","k0",7],["append","k2",9]]`))
	if err != nil {
		t.Fatalf("parseMops: %v", err)
	}
	if err := appendAckLog(path, mops); err != nil {
		t.Fatalf("appendAckLog: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read ack log: %v", err)
	}
	want := "0 7\n2 9\n"
	if string(got) != want {
		t.Fatalf("ack log = %q, want %q", string(got), want)
	}
}
