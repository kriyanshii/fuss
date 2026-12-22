package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"
)

func TestMySQLNativePassword(t *testing.T) {
	scramble := []byte("0123456789abcdefghij")
	if got := mysqlNativePassword("", scramble); len(got) != 0 {
		t.Fatalf("empty password should yield empty auth response, got %x", got)
	}
	got := mysqlNativePassword("s3cr3t", scramble)
	if len(got) != 20 {
		t.Fatalf("expected 20-byte native password hash, got %d", len(got))
	}
	// Independently recompute SHA1(pass) XOR SHA1(scramble || SHA1(SHA1(pass))).
	s1 := sha1.Sum([]byte("s3cr3t"))
	s2 := sha1.Sum(s1[:])
	h := sha1.New()
	h.Write(scramble)
	h.Write(s2[:])
	s3 := h.Sum(nil)
	want := make([]byte, 20)
	for i := range s1 {
		want[i] = s1[i] ^ s3[i]
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("mysqlNativePassword mismatch:\n got: %x\nwant: %x", got, want)
	}
}

func TestHandshakeV10ParseAndResponse41(t *testing.T) {
	var pkt bytes.Buffer
	pkt.WriteByte(0x0a)
	pkt.WriteString("8.0.33-dolt-2.8.6\x00")
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], 42)
	pkt.Write(u32[:])
	pkt.WriteString("12345678") // part 1 (8 bytes)
	pkt.WriteByte(0x00)         // filler

	caps := mysqlClientLongPassword | mysqlClientProtocol41 | mysqlClientConnectWithDB | mysqlClientSecureConnection | mysqlClientPluginAuth
	var u16 [2]byte
	binary.LittleEndian.PutUint16(u16[:], uint16(caps&0xFFFF))
	pkt.Write(u16[:])
	pkt.WriteByte(mysqlCharsetUTF8MB4)
	pkt.Write([]byte{0x02, 0x00}) // status flags
	binary.LittleEndian.PutUint16(u16[:], uint16(caps>>16))
	pkt.Write(u16[:])
	pkt.WriteByte(21) // auth_plugin_data_len
	pkt.Write(make([]byte, 10))
	pkt.WriteString("abcdefghijkl\x00") // part 2 (12 bytes + NUL)
	pkt.WriteString("mysql_native_password\x00")

	hs, err := parseHandshakeV10(pkt.Bytes())
	if err != nil {
		t.Fatalf("parseHandshakeV10: %v", err)
	}
	if hs.serverVersion != "8.0.33-dolt-2.8.6" || hs.connectionID != 42 {
		t.Fatalf("unexpected handshake header: %+v", hs)
	}
	if string(hs.scramble) != "12345678abcdefghijkl" {
		t.Fatalf("scramble = %q, want 12345678abcdefghijkl", string(hs.scramble))
	}
	if hs.authPlugin != "mysql_native_password" {
		t.Fatalf("authPlugin = %q", hs.authPlugin)
	}

	resp := buildHandshakeResponse41("root", "pw", "fuss_dolt", hs.serverCaps, hs.scramble)
	gotCaps := binary.LittleEndian.Uint32(resp[0:4])
	wantCaps := mysqlClientProtocol41 | mysqlClientSecureConnection | mysqlClientConnectWithDB | mysqlClientPluginAuth
	if gotCaps&wantCaps != wantCaps {
		t.Fatalf("response caps 0x%x missing required flags 0x%x", gotCaps, wantCaps)
	}
	if resp[8] != mysqlCharsetUTF8MB4 {
		t.Fatalf("charset = %d, want %d", resp[8], mysqlCharsetUTF8MB4)
	}
	if !bytes.Contains(resp, []byte("fuss_dolt\x00")) || !bytes.Contains(resp, []byte("mysql_native_password\x00")) {
		t.Fatalf("response missing database or plugin name: %q", resp)
	}
}

func TestLenEncIntAndPacketParsers(t *testing.T) {
	if v, n, err := readLenEncInt([]byte{42}); err != nil || v != 42 || n != 1 {
		t.Fatalf("1-byte lenenc: v=%d n=%d err=%v", v, n, err)
	}
	if v, n, err := readLenEncInt([]byte{0xFC, 0x34, 0x12}); err != nil || v != 0x1234 || n != 3 {
		t.Fatalf("2-byte lenenc: v=%x n=%d err=%v", v, n, err)
	}
	if v, n, err := readLenEncInt([]byte{0xFD, 0x56, 0x34, 0x12}); err != nil || v != 0x123456 || n != 4 {
		t.Fatalf("3-byte lenenc: v=%x n=%d err=%v", v, n, err)
	}
	if v, n, err := readLenEncInt([]byte{0xFE, 1, 0, 0, 0, 0, 0, 0, 0}); err != nil || v != 1 || n != 9 {
		t.Fatalf("8-byte lenenc: v=%d n=%d err=%v", v, n, err)
	}

	okRes, err := parseOKPacket([]byte{0x00, 0x01, 0x05, 0x02, 0x00, 0x00, 0x00})
	if err != nil || okRes.AffectedRows != 1 || okRes.LastInsertID != 5 || okRes.StatusFlags != 2 {
		t.Fatalf("parseOKPacket: %+v err=%v", okRes, err)
	}

	errPkt := append([]byte{0xFF, 0xBD, 0x04}, []byte("#40001Deadlock found")...)
	mErr := parseERRPacket(errPkt)
	if mErr.Code != 1213 || mErr.SQLState != "40001" || mErr.Message != "Deadlock found" {
		t.Fatalf("parseERRPacket: %+v", mErr)
	}

	row, nulls, err := parseTextResultsetRow([]byte{0x02, '4', '2', 0xFB}, 2)
	if err != nil || row[0] != "42" || nulls[0] || !nulls[1] {
		t.Fatalf("parseTextResultsetRow: row=%v nulls=%v err=%v", row, nulls, err)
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

	invalid := []string{
		`[]`,
		`null`,
		`[["r","k0"]]`,
		`[["r","k0; DROP TABLE list_ops",null]]`,
		`[["r","k01",null]]`,
		`[["append","k0","1"]]`,
		`[["append","k0",1.5]]`,
		`[["append","k0",999999999999]]`,
		`[["w","k0",1]]`,
	}
	for _, raw := range invalid {
		if mops, err := parseMops(json.RawMessage(raw)); err == nil {
			t.Fatalf("parseMops(%s) unexpectedly succeeded: %+v", raw, mops)
		}
	}
}

func TestEncodeMopsEmptyReadVsNull(t *testing.T) {
	mops, err := parseMops(json.RawMessage(`[["r","k0",null],["append","k0",1]]`))
	if err != nil {
		t.Fatalf("parseMops: %v", err)
	}
	okRaw, err := encodeMopsOK(mops, [][]int64{nil, nil})
	if err != nil || string(okRaw) != `[["r","k0",[]],["append","k0",1]]` {
		t.Fatalf("encodeMopsOK = %s err=%v", okRaw, err)
	}
	nullRaw, err := encodeMopsNull(mops)
	if err != nil || string(nullRaw) != `[["r","k0",null],["append","k0",1]]` {
		t.Fatalf("encodeMopsNull = %s err=%v", nullRaw, err)
	}
}

func TestConflictErrorClassification(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{&MySQLError{Code: 1213, SQLState: "40001", Message: "Deadlock found when trying to get lock"}, true},
		{&MySQLError{Code: 1205, SQLState: "HY000", Message: "Lock wait timeout exceeded"}, true},
		{&MySQLError{Code: 1105, SQLState: "40001", Message: "unknown"}, true},
		{&MySQLError{Code: 1105, SQLState: "HY000", Message: "serialization failure"}, true},
		{&MySQLError{Code: 1105, SQLState: "HY000", Message: "merge conflict detected"}, true},
		{&MySQLError{Code: 1105, SQLState: "HY000", Message: "cannot acquire lock on table"}, true},
		{&MySQLError{Code: 1064, SQLState: "42000", Message: "syntax error"}, false},
		{&MySQLError{Code: 2013, SQLState: "HY000", Message: "Lost connection to server"}, false},
	}
	for _, tc := range cases {
		if got := isConflictError(tc.err); got != tc.want {
			t.Errorf("isConflictError(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

func TestConfigValidationAndFlags(t *testing.T) {
	cfg, rf, err := parseFlags([]string{"-host", "127.0.0.1", "-port", "3306", "-isolation", "serializable", "-ping"})
	if err != nil {
		t.Fatalf("parseFlags: %v", err)
	}
	if !rf.ping || cfg.Port != 3306 || cfg.User != "root" || cfg.Database != defaultDatabaseName {
		t.Fatalf("unexpected parsed flags: cfg=%+v rf=%+v", cfg, rf)
	}
	if err := cfg.normalize(); err != nil || cfg.Isolation != "SERIALIZABLE" {
		t.Fatalf("normalize: err=%v iso=%q", err, cfg.Isolation)
	}

	badIso := Config{Isolation: "SERIALIZABLE; DROP TABLE list_ops"}
	if err := badIso.normalize(); err == nil {
		t.Fatal("expected error for invalid isolation")
	}
	badDB := Config{Database: "bad;db"}
	if err := badDB.normalize(); err == nil {
		t.Fatal("expected error for invalid database identifier")
	}
	if !strings.Contains(cfg.createTableStatement(), "list_state") || !strings.Contains(cfg.createTableStatement(), "PRIMARY KEY (k)") {
		t.Fatalf("unexpected createTableStatement: %s", cfg.createTableStatement())
	}
}

func TestParseValsList(t *testing.T) {
	if got, err := parseValsList(""); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("parseValsList empty = (%v, %v), want non-nil []", got, err)
	}
	got, err := parseValsList("1,4,5,3")
	if err != nil || len(got) != 4 || got[0] != 1 || got[1] != 4 || got[2] != 5 || got[3] != 3 {
		t.Fatalf("parseValsList valid = (%v, %v)", got, err)
	}
	for _, bad := range []string{"1,,2", "abc", "1,2.5"} {
		if _, err := parseValsList(bad); err == nil {
			t.Errorf("parseValsList(%q) unexpectedly succeeded", bad)
		}
	}
}

func TestWorkerRunPreCancelledCtx(t *testing.T) {
	w, err := NewWorker(Config{Isolation: "SERIALIZABLE"})
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out bytes.Buffer
	if err := w.Run(ctx, strings.NewReader(""), &out); err != nil {
		t.Fatalf("Run on pre-cancelled ctx: %v", err)
	}
	if out.Len() != 0 {
		t.Fatalf("expected empty output on pre-cancelled ctx, got %q", out.String())
	}
}
