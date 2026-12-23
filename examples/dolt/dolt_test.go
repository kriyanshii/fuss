package dolt_test

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type queryFault struct {
	matchSubstr string
	errCode     uint16
	sqlState    string
	message     string
	dropConn    bool
	delay       time.Duration
}

type mockQueryLog struct {
	connID int
	sql    string
}

type mockMySQLServer struct {
	ln              net.Listener
	wantUser        string
	wantPass        string
	authSwitch      bool
	requireCreateDB bool

	mu          sync.Mutex
	nextConn    int
	conns       int
	activeConns map[net.Conn]struct{}
	dbs         map[string]bool
	tableExists bool
	logs        []mockQueryLog
	store       map[int64][]int64
	faults      []queryFault
	closed      bool
	wg          sync.WaitGroup
}

func newMockMySQLServer(t *testing.T, user, pass string, authSwitch, requireCreateDB bool) *mockMySQLServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock mysql: %v", err)
	}
	dbs := map[string]bool{"information_schema": true}
	if !requireCreateDB {
		dbs["fuss_dolt"] = true
	}
	s := &mockMySQLServer{
		ln:              ln,
		wantUser:        user,
		wantPass:        pass,
		authSwitch:      authSwitch,
		requireCreateDB: requireCreateDB,
		activeConns:     make(map[net.Conn]struct{}),
		dbs:             dbs,
		tableExists:     !requireCreateDB,
		store:           make(map[int64][]int64),
	}
	s.wg.Add(1)
	go s.acceptLoop()
	t.Cleanup(func() { s.Close() })
	return s
}

func (s *mockMySQLServer) Addr() string { return s.ln.Addr().String() }

func (s *mockMySQLServer) Port() int { return s.ln.Addr().(*net.TCPAddr).Port }

func (s *mockMySQLServer) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		_ = s.ln.Close()
	}
	for c := range s.activeConns {
		_ = c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *mockMySQLServer) wipeSchemaAndDropConns() {
	s.mu.Lock()
	delete(s.dbs, "fuss_dolt")
	s.tableExists = false
	s.store = make(map[int64][]int64)
	conns := make([]net.Conn, 0, len(s.activeConns))
	for c := range s.activeConns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

func (s *mockMySQLServer) schemaReady() (dbOK, tableOK bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dbs["fuss_dolt"], s.tableExists
}

func (s *mockMySQLServer) AddFault(f queryFault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = append(s.faults, f)
}

func (s *mockMySQLServer) SnapshotLogs() (int, []mockQueryLog) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]mockQueryLog, len(s.logs))
	copy(cp, s.logs)
	return s.conns, cp
}

func (s *mockMySQLServer) popFault(sql string) (queryFault, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, f := range s.faults {
		if f.matchSubstr == "" || strings.Contains(sql, f.matchSubstr) {
			s.faults = append(s.faults[:i], s.faults[i+1:]...)
			return f, true
		}
	}
	return queryFault{}, false
}

func (s *mockMySQLServer) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		if s.activeConns == nil {
			s.activeConns = make(map[net.Conn]struct{})
		}
		s.activeConns[conn] = struct{}{}
		s.nextConn++
		id := s.nextConn
		s.conns++
		s.mu.Unlock()
		s.wg.Add(1)
		go func(c net.Conn, connID int) {
			defer s.wg.Done()
			defer func() {
				s.mu.Lock()
				delete(s.activeConns, c)
				s.mu.Unlock()
				_ = c.Close()
			}()
			s.serveConn(c, connID)
		}(conn, id)
	}
}

func (s *mockMySQLServer) serveConn(conn net.Conn, connID int) {
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	scramble1 := []byte("12345678abcdefghijkl")
	if err := writeMockPacket(w, 0, buildMockHandshakeV10(uint32(connID), scramble1)); err != nil {
		return
	}

	respPkt, seq, err := readMockPacket(r)
	if err != nil {
		return
	}
	user, authResp, db, err := parseMockHandshakeResp41(respPkt)
	if err != nil {
		_ = writeMockERR(w, seq+1, 1043, "08S01", err.Error())
		return
	}
	if s.wantUser != "" && user != s.wantUser {
		_ = writeMockERR(w, seq+1, 1045, "28000", "Access denied for user")
		return
	}

	if s.authSwitch {
		scramble2 := []byte("zzzzzzzz9876543210ab")
		var sw bytes.Buffer
		sw.WriteByte(0xFE)
		sw.WriteString("mysql_native_password\x00")
		sw.Write(scramble2)
		sw.WriteByte(0x00)
		if err := writeMockPacket(w, seq+1, sw.Bytes()); err != nil {
			return
		}
		swResp, rseq, err := readMockPacket(r)
		if err != nil {
			return
		}
		seq = rseq
		want := mockNativePassword(s.wantPass, scramble2)
		if !bytes.Equal(swResp, want) {
			_ = writeMockERR(w, seq+1, 1045, "28000", "Access denied after auth switch")
			return
		}
	} else {
		want := mockNativePassword(s.wantPass, scramble1)
		if !bytes.Equal(authResp, want) {
			_ = writeMockERR(w, seq+1, 1045, "28000", "Access denied for password")
			return
		}
	}

	if db != "" {
		s.mu.Lock()
		exists := s.dbs[db]
		s.mu.Unlock()
		if !exists {
			_ = writeMockERR(w, seq+1, 1049, "42000", "database not found: "+db)
			return
		}
	}

	if err := writeMockOK(w, seq+1, 0, 0); err != nil {
		return
	}

	sessionIso := "REPEATABLE-READ"
	inTx := false
	pendingRows := map[int64][]int64{}

	for {
		pkt, cseq, err := readMockPacket(r)
		if err != nil || len(pkt) == 0 {
			return
		}
		switch pkt[0] {
		case 0x01: // COM_QUIT
			return
		case 0x03: // COM_QUERY
			sql := strings.TrimSpace(string(pkt[1:]))
			s.mu.Lock()
			s.logs = append(s.logs, mockQueryLog{connID: connID, sql: sql})
			s.mu.Unlock()

			if f, ok := s.popFault(sql); ok {
				if f.delay > 0 {
					time.Sleep(f.delay)
				}
				if f.dropConn {
					return
				}
				if f.errCode != 0 || f.message != "" {
					if strings.EqualFold(sql, "COMMIT") {
						pendingRows = map[int64][]int64{}
						inTx = false
					}
					if err := writeMockERR(w, cseq+1, f.errCode, f.sqlState, f.message); err != nil {
						return
					}
					continue
				}
			}

			upper := strings.ToUpper(sql)
			switch {
			case strings.HasPrefix(upper, "CREATE DATABASE IF NOT EXISTS "):
				name := strings.TrimSpace(sql[len("CREATE DATABASE IF NOT EXISTS "):])
				s.mu.Lock()
				s.dbs[name] = true
				s.mu.Unlock()
				_ = writeMockOK(w, cseq+1, 1, 0)
			case strings.HasPrefix(upper, "USE "):
				name := strings.TrimSpace(sql[len("USE "):])
				s.mu.Lock()
				exists := s.dbs[name]
				s.mu.Unlock()
				if !exists {
					_ = writeMockERR(w, cseq+1, 1049, "42000", "database not found: "+name)
				} else {
					_ = writeMockOK(w, cseq+1, 0, 0)
				}
			case strings.HasPrefix(upper, "CREATE TABLE "):
				s.mu.Lock()
				dbOK := s.dbs["fuss_dolt"]
				if dbOK {
					s.tableExists = true
				}
				s.mu.Unlock()
				if !dbOK {
					_ = writeMockERR(w, cseq+1, 1046, "3D000", "No database selected")
					continue
				}
				_ = writeMockOK(w, cseq+1, 0, 0)
			case strings.HasPrefix(upper, "SET SESSION TRANSACTION ISOLATION LEVEL "):
				sessionIso = strings.TrimSpace(upper[len("SET SESSION TRANSACTION ISOLATION LEVEL "):])
				_ = writeMockOK(w, cseq+1, 0, 0)
			case upper == "SELECT @@TRANSACTION_ISOLATION":
				_ = writeMockSingleColResultset(w, cseq+1, "@@transaction_isolation", []string{sessionIso})
			case upper == "SELECT 1":
				_ = writeMockSingleColResultset(w, cseq+1, "1", []string{"1"})
			case upper == "BEGIN":
				inTx = true
				pendingRows = map[int64][]int64{}
				_ = writeMockOK(w, cseq+1, 0, 0)
			case upper == "COMMIT":
				s.mu.Lock()
				for k, vals := range pendingRows {
					s.store[k] = append([]int64(nil), vals...)
				}
				s.mu.Unlock()
				pendingRows = map[int64][]int64{}
				inTx = false
				_ = writeMockOK(w, cseq+1, 0, 0)
			case upper == "ROLLBACK":
				pendingRows = map[int64][]int64{}
				inTx = false
				_ = writeMockOK(w, cseq+1, 0, 0)
			case upper == "SELECT K, VALS FROM LIST_STATE":
				if dbOK, tableOK := s.schemaReady(); !dbOK {
					_ = writeMockERR(w, cseq+1, 1049, "42000", "database not found: fuss_dolt")
					continue
				} else if !tableOK {
					_ = writeMockERR(w, cseq+1, 1146, "42S02", "table list_state doesn't exist")
					continue
				}
				s.mu.Lock()
				snap := make(map[int64][]int64, len(s.store))
				for k, vals := range s.store {
					snap[k] = append([]int64(nil), vals...)
				}
				s.mu.Unlock()
				for k, vals := range pendingRows {
					snap[k] = append([]int64(nil), vals...)
				}
				rows := make([][2]string, 0, len(snap))
				for k, vals := range snap {
					rows = append(rows, [2]string{strconv.FormatInt(k, 10), joinInt64CSV(vals)})
				}
				_ = writeMockTwoColResultset(w, cseq+1, "k", "vals", rows)
			case strings.HasPrefix(upper, "SELECT VALS FROM LIST_STATE WHERE K = "):
				if dbOK, tableOK := s.schemaReady(); !dbOK {
					_ = writeMockERR(w, cseq+1, 1049, "42000", "database not found: fuss_dolt")
					continue
				} else if !tableOK {
					_ = writeMockERR(w, cseq+1, 1146, "42S02", "table list_state doesn't exist")
					continue
				}
				k, ok := parseSelectKey(sql)
				if !ok {
					_ = writeMockERR(w, cseq+1, 1064, "42000", "bad select: "+sql)
					continue
				}
				vals, exists := pendingRows[k]
				if !exists {
					s.mu.Lock()
					if stored, ok := s.store[k]; ok {
						vals = append([]int64(nil), stored...)
						exists = true
					}
					s.mu.Unlock()
				}
				if exists {
					_ = writeMockSingleColResultset(w, cseq+1, "vals", []string{joinInt64CSV(vals)})
				} else {
					_ = writeMockSingleColResultset(w, cseq+1, "vals", nil)
				}
			case strings.HasPrefix(upper, "INSERT INTO LIST_STATE (K, VALS) VALUES ("):
				if dbOK, tableOK := s.schemaReady(); !dbOK {
					_ = writeMockERR(w, cseq+1, 1049, "42000", "database not found: fuss_dolt")
					continue
				} else if !tableOK {
					_ = writeMockERR(w, cseq+1, 1146, "42S02", "table list_state doesn't exist")
					continue
				}
				k, v, ok := parseUpsertKV(sql)
				if !ok {
					_ = writeMockERR(w, cseq+1, 1064, "42000", "bad upsert: "+sql)
					continue
				}
				cur, exists := pendingRows[k]
				if !exists {
					s.mu.Lock()
					if stored, ok := s.store[k]; ok {
						cur = append([]int64(nil), stored...)
					}
					s.mu.Unlock()
				}
				next := append(append([]int64(nil), cur...), v)
				if inTx {
					pendingRows[k] = next
				} else {
					s.mu.Lock()
					s.store[k] = next
					s.mu.Unlock()
				}
				_ = writeMockOK(w, cseq+1, 1, 1)
			default:
				_ = writeMockERR(w, cseq+1, 1064, "42000", "unsupported query: "+sql)
			}
		}
	}
}

func buildMockHandshakeV10(connID uint32, scramble20 []byte) []byte {
	var b bytes.Buffer
	b.WriteByte(0x0a)
	b.WriteString("8.0.33-dolt-2.8.6\x00")
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], connID)
	b.Write(u32[:])
	b.Write(scramble20[:8])
	b.WriteByte(0x00)
	caps := uint32(1<<0 | 1<<3 | 1<<9 | 1<<13 | 1<<15 | 1<<19)
	var u16 [2]byte
	binary.LittleEndian.PutUint16(u16[:], uint16(caps&0xFFFF))
	b.Write(u16[:])
	b.WriteByte(45)
	b.Write([]byte{0x02, 0x00})
	binary.LittleEndian.PutUint16(u16[:], uint16(caps>>16))
	b.Write(u16[:])
	b.WriteByte(21)
	b.Write(make([]byte, 10))
	b.Write(scramble20[8:20])
	b.WriteByte(0x00)
	b.WriteString("mysql_native_password\x00")
	return b.Bytes()
}

func parseMockHandshakeResp41(pkt []byte) (user string, authResp []byte, db string, err error) {
	if len(pkt) < 32 {
		return "", nil, "", fmt.Errorf("short handshake response")
	}
	caps := binary.LittleEndian.Uint32(pkt[0:4])
	off := 32
	uEnd := bytes.IndexByte(pkt[off:], 0)
	if uEnd < 0 {
		return "", nil, "", fmt.Errorf("unterminated user")
	}
	user = string(pkt[off : off+uEnd])
	off += uEnd + 1
	if off >= len(pkt) {
		return "", nil, "", fmt.Errorf("missing auth len")
	}
	authLen := int(pkt[off])
	off++
	if off+authLen > len(pkt) {
		return "", nil, "", fmt.Errorf("truncated auth resp")
	}
	authResp = append([]byte(nil), pkt[off:off+authLen]...)
	off += authLen
	if caps&(1<<3) != 0 && off < len(pkt) {
		dEnd := bytes.IndexByte(pkt[off:], 0)
		if dEnd >= 0 {
			db = string(pkt[off : off+dEnd])
		}
	}
	return user, authResp, db, nil
}

func mockNativePassword(password string, scramble []byte) []byte {
	if password == "" {
		return nil
	}
	s1 := sha1.Sum([]byte(password))
	s2 := sha1.Sum(s1[:])
	h := sha1.New()
	h.Write(scramble[:20])
	h.Write(s2[:])
	s3 := h.Sum(nil)
	out := make([]byte, 20)
	for i := range s1 {
		out[i] = s1[i] ^ s3[i]
	}
	return out
}

func readMockPacket(r *bufio.Reader) ([]byte, byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, 0, err
	}
	n := int(uint32(hdr[0]) | uint32(hdr[1])<<8 | uint32(hdr[2])<<16)
	body := make([]byte, n)
	if n > 0 {
		if _, err := io.ReadFull(r, body); err != nil {
			return nil, 0, err
		}
	}
	return body, hdr[3], nil
}

func writeMockPacket(w *bufio.Writer, seq byte, payload []byte) error {
	var hdr [4]byte
	n := len(payload)
	hdr[0] = byte(n)
	hdr[1] = byte(n >> 8)
	hdr[2] = byte(n >> 16)
	hdr[3] = seq
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if n > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return w.Flush()
}

func writeMockOK(w *bufio.Writer, seq byte, affected, lastID byte) error {
	return writeMockPacket(w, seq, []byte{0x00, affected, lastID, 0x02, 0x00, 0x00, 0x00})
}

func writeMockERR(w *bufio.Writer, seq byte, code uint16, sqlState, msg string) error {
	var b bytes.Buffer
	b.WriteByte(0xFF)
	var c [2]byte
	binary.LittleEndian.PutUint16(c[:], code)
	b.Write(c[:])
	if len(sqlState) == 5 {
		b.WriteByte('#')
		b.WriteString(sqlState)
	}
	b.WriteString(msg)
	return writeMockPacket(w, seq, b.Bytes())
}

func writeMockEOF(w *bufio.Writer, seq byte) error {
	return writeMockPacket(w, seq, []byte{0xFE, 0x00, 0x00, 0x02, 0x00})
}

func writeLenEncStr(b *bytes.Buffer, s string) {
	b.WriteByte(byte(len(s)))
	b.WriteString(s)
}

func writeMockSingleColResultset(w *bufio.Writer, seq byte, colName string, values []string) error {
	if err := writeMockPacket(w, seq, []byte{0x01}); err != nil {
		return err
	}
	seq++
	var col bytes.Buffer
	writeLenEncStr(&col, "def")
	writeLenEncStr(&col, "fuss_dolt")
	writeLenEncStr(&col, "list_state")
	writeLenEncStr(&col, "list_state")
	writeLenEncStr(&col, colName)
	writeLenEncStr(&col, colName)
	col.WriteByte(0x0c)
	col.Write(make([]byte, 12))
	if err := writeMockPacket(w, seq, col.Bytes()); err != nil {
		return err
	}
	seq++
	if err := writeMockEOF(w, seq); err != nil {
		return err
	}
	seq++
	for _, v := range values {
		var row bytes.Buffer
		writeLenEncStr(&row, v)
		if err := writeMockPacket(w, seq, row.Bytes()); err != nil {
			return err
		}
		seq++
	}
	return writeMockEOF(w, seq)
}

func writeMockTwoColResultset(w *bufio.Writer, seq byte, col1, col2 string, rows [][2]string) error {
	if err := writeMockPacket(w, seq, []byte{0x02}); err != nil {
		return err
	}
	seq++
	for _, colName := range []string{col1, col2} {
		var col bytes.Buffer
		writeLenEncStr(&col, "def")
		writeLenEncStr(&col, "fuss_dolt")
		writeLenEncStr(&col, "list_state")
		writeLenEncStr(&col, "list_state")
		writeLenEncStr(&col, colName)
		writeLenEncStr(&col, colName)
		col.WriteByte(0x0c)
		col.Write(make([]byte, 12))
		if err := writeMockPacket(w, seq, col.Bytes()); err != nil {
			return err
		}
		seq++
	}
	if err := writeMockEOF(w, seq); err != nil {
		return err
	}
	seq++
	for _, r := range rows {
		var row bytes.Buffer
		writeLenEncStr(&row, r[0])
		writeLenEncStr(&row, r[1])
		if err := writeMockPacket(w, seq, row.Bytes()); err != nil {
			return err
		}
		seq++
	}
	return writeMockEOF(w, seq)
}

func joinInt64CSV(vals []int64) string {
	parts := make([]string, len(vals))
	for i, v := range vals {
		parts[i] = strconv.FormatInt(v, 10)
	}
	return strings.Join(parts, ",")
}

func parseSelectKey(sql string) (int64, bool) {
	const prefix = "SELECT vals FROM list_state WHERE k = "
	if !strings.HasPrefix(sql, prefix) {
		return 0, false
	}
	kStr := strings.TrimSpace(sql[len(prefix):])
	k, err := strconv.ParseInt(kStr, 10, 64)
	return k, err == nil
}

func parseUpsertKV(sql string) (int64, int64, bool) {
	const prefix = "INSERT INTO list_state (k, vals) VALUES ("
	const suffix = ") ON DUPLICATE KEY UPDATE vals = CONCAT(vals, ',', VALUES(vals))"
	if !strings.HasPrefix(sql, prefix) || !strings.HasSuffix(sql, suffix) {
		return 0, 0, false
	}
	inner := sql[len(prefix) : len(sql)-len(suffix)]
	parts := strings.Split(inner, ",")
	if len(parts) != 2 {
		return 0, 0, false
	}
	k, err1 := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	vStr := strings.Trim(strings.TrimSpace(parts[1]), "'")
	v, err2 := strconv.ParseInt(vStr, 10, 64)
	return k, v, err1 == nil && err2 == nil
}

var (
	buildOnce sync.Once
	workerBin string
	buildErr  error
)

func getWorkerBin(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "doltworker-test-*")
		if err != nil {
			buildErr = err
			return
		}
		workerBin = filepath.Join(dir, "doltworker")
		cmd := exec.Command("go", "build", "-o", workerBin, "./worker")
		out, err := cmd.CombinedOutput()
		if err != nil {
			buildErr = fmt.Errorf("go build ./worker: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return workerBin
}

func TestMain(m *testing.M) {
	code := m.Run()
	if workerBin != "" {
		_ = os.RemoveAll(filepath.Dir(workerBin))
	}
	os.Exit(code)
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type workerProc struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	stderr *syncBuffer
}

func startWorkerProc(t *testing.T, args ...string) *workerProc {
	t.Helper()
	bin := getWorkerBin(t)
	cmd := exec.Command(bin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	stderr := &syncBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	p := &workerProc{
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReader(stdout),
		stderr: stderr,
	}
	t.Cleanup(func() {
		_ = p.stdin.Close()
		_ = p.cmd.Wait()
	})
	return p
}

type pipeResp struct {
	ID       int64           `json:"id"`
	Status   string          `json:"status"`
	Protocol int             `json:"protocol,omitempty"`
	Mops     json.RawMessage `json:"mops,omitempty"`
	Error    string          `json:"error,omitempty"`
}

func (p *workerProc) call(t *testing.T, reqJSON string) pipeResp {
	t.Helper()
	if _, err := io.WriteString(p.stdin, reqJSON+"\n"); err != nil {
		t.Fatalf("write stdin: %v (stderr=%s)", err, p.stderr.String())
	}
	line, err := p.stdout.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read stdout: %v (stderr=%s)", err, p.stderr.String())
	}
	var resp pipeResp
	if err := json.Unmarshal(line, &resp); err != nil {
		t.Fatalf("unmarshal response %q: %v", string(line), err)
	}
	return resp
}

func TestMySQLAuthModesAndPing(t *testing.T) {
	cases := []struct {
		name       string
		pass       string
		authSwitch bool
	}{
		{"empty_password", "", false},
		{"native_password", "dolt-secret", false},
		{"auth_switch_request", "switch-secret", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockMySQLServer(t, "root", tc.pass, tc.authSwitch, false)
			bin := getWorkerBin(t)
			cmd := exec.Command(bin,
				"-host", "127.0.0.1",
				"-port", strconv.Itoa(srv.Port()),
				"-user", "root",
				"-password", tc.pass,
				"-database", "fuss_dolt",
				"-ping",
			)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("ping failed: %v\noutput: %s", err, out)
			}
			if strings.TrimSpace(string(out)) != "OK" {
				t.Fatalf("ping stdout = %q, want OK", string(out))
			}
		})
	}
}

func TestInitSessionIsolationAndEmptyVsPopulatedReads(t *testing.T) {
	// requireCreateDB=true verifies the 1049 fallback -> CREATE DATABASE -> USE flow.
	srv := newMockMySQLServer(t, "root", "", false, true)
	w := startWorkerProc(t, "-isolation", "SERIALIZABLE")

	initResp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, srv.Addr()))
	if initResp.Status != "ok" || initResp.Protocol != 1 {
		t.Fatalf("init failed: %+v (stderr=%s)", initResp, w.stderr.String())
	}

	r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",1],["r","k0",null]],"timeout_ms":2000}`, srv.Addr()))
	if r1.Status != "ok" {
		t.Fatalf("txn 1 failed: %+v", r1)
	}
	if string(r1.Mops) != `[["r","k0",[]],["append","k0",1],["r","k0",[1]]]` {
		t.Fatalf("txn 1 mops = %s", r1.Mops)
	}

	r2 := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["append","k0",1],["r","k0",null]],"timeout_ms":2000}`, srv.Addr()))
	if r2.Status != "ok" {
		t.Fatalf("txn 2 failed: %+v", r2)
	}
	if string(r2.Mops) != `[["append","k0",1],["r","k0",[1,1]]]` {
		t.Fatalf("txn 2 mops = %s", r2.Mops)
	}

	if !strings.Contains(w.stderr.String(), "@@transaction_isolation=SERIALIZABLE") {
		t.Fatalf("expected stderr to log @@transaction_isolation, got %q", w.stderr.String())
	}

	_, logs := srv.SnapshotLogs()
	var sqls []string
	for _, l := range logs {
		sqls = append(sqls, l.sql)
	}
	joined := strings.Join(sqls, "\n")
	for _, want := range []string{
		"CREATE DATABASE IF NOT EXISTS fuss_dolt",
		"USE fuss_dolt",
		"CREATE TABLE IF NOT EXISTS list_state (k INT NOT NULL, vals TEXT NOT NULL, PRIMARY KEY (k))",
		"SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE",
		"SELECT @@transaction_isolation",
		"BEGIN",
		"SELECT vals FROM list_state WHERE k = 0",
		"INSERT INTO list_state (k, vals) VALUES (0, '1') ON DUPLICATE KEY UPDATE vals = CONCAT(vals, ',', VALUES(vals))",
		"COMMIT",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing expected SQL %q in:\n%s", want, joined)
		}
	}
}

func TestConflictErrors1213And1205ReturnFailNeverRetry(t *testing.T) {
	srv := newMockMySQLServer(t, "root", "", false, false)
	w := startWorkerProc(t, "-isolation", "SERIALIZABLE")

	if resp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, srv.Addr())); resp.Status != "ok" {
		t.Fatalf("init failed: %+v", resp)
	}

	// 1. MySQL 1213 (40001) on INSERT.
	srv.AddFault(queryFault{matchSubstr: "INSERT INTO list_state", errCode: 1213, sqlState: "40001", message: "Deadlock found when trying to get lock"})
	r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",1]],"timeout_ms":2000}`, srv.Addr()))
	if r1.Status != "fail" {
		t.Fatalf("ERR 1213 on INSERT: got %q, want fail (%+v)", r1.Status, r1)
	}

	// 2. Dolt commit-time merge conflict (ERR 1105 with conflict text on COMMIT).
	srv.AddFault(queryFault{matchSubstr: "COMMIT", errCode: 1105, sqlState: "HY000", message: "merge conflict detected on list_state"})
	r2 := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",2]],"timeout_ms":2000}`, srv.Addr()))
	if r2.Status != "fail" {
		t.Fatalf("ERR 1105 merge conflict on COMMIT: got %q, want fail (%+v)", r2.Status, r2)
	}

	// 3. MySQL 1205 lock wait timeout on SELECT.
	srv.AddFault(queryFault{matchSubstr: "SELECT vals", errCode: 1205, sqlState: "HY000", message: "Lock wait timeout exceeded"})
	r3 := w.call(t, fmt.Sprintf(`{"id":3,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",3]],"timeout_ms":2000}`, srv.Addr()))
	if r3.Status != "fail" {
		t.Fatalf("ERR 1205 on SELECT: got %q, want fail (%+v)", r3.Status, r3)
	}

	// 4. Subsequent clean transaction succeeds on the same connection.
	r4 := w.call(t, fmt.Sprintf(`{"id":4,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",4]],"timeout_ms":2000}`, srv.Addr()))
	if r4.Status != "ok" {
		t.Fatalf("post-conflict txn failed: %+v", r4)
	}
	if string(r4.Mops) != `[["r","k0",[]],["append","k0",4]]` {
		t.Fatalf("post-conflict mops = %s", r4.Mops)
	}

	conns, logs := srv.SnapshotLogs()
	if conns != 1 {
		t.Fatalf("conflicts should reuse the single slot connection, got %d conns", conns)
	}
	begins, rollbacks := 0, 0
	for _, l := range logs {
		if l.sql == "BEGIN" {
			begins++
		}
		if l.sql == "ROLLBACK" {
			rollbacks++
		}
	}
	if begins != 4 {
		t.Fatalf("expected exactly 4 BEGINs (zero retries), got %d", begins)
	}
	if rollbacks != 3 {
		t.Fatalf("expected 3 ROLLBACKs for 3 conflicts, got %d", rollbacks)
	}
}

func TestAmbiguousErrorsAndRestartReconnect(t *testing.T) {
	srv := newMockMySQLServer(t, "root", "", false, false)
	addr := srv.Addr()
	w := startWorkerProc(t, "-isolation", "SERIALIZABLE")

	if resp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, addr)); resp.Status != "ok" {
		t.Fatalf("init failed: %+v", resp)
	}

	// 1. Socket drop mid-COMMIT.
	srv.AddFault(queryFault{matchSubstr: "COMMIT", dropConn: true})
	r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",1]],"timeout_ms":2000}`, addr))
	if r1.Status != "info" || string(r1.Mops) != `[["r","k0",null],["append","k0",1]]` {
		t.Fatalf("drop on COMMIT: %+v mops=%s", r1, r1.Mops)
	}

	// 2. Non-conflict COMMIT error (ambiguous durability).
	srv.AddFault(queryFault{matchSubstr: "COMMIT", errCode: 2013, sqlState: "HY000", message: "Lost connection to server during query"})
	r2 := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",2]],"timeout_ms":2000}`, addr))
	if r2.Status != "info" || string(r2.Mops) != `[["r","k0",null],["append","k0",2]]` {
		t.Fatalf("ambiguous COMMIT error: %+v mops=%s", r2, r2.Mops)
	}

	// 3. Stall timeout (pause_node simulation).
	srv.AddFault(queryFault{matchSubstr: "SELECT v", delay: 400 * time.Millisecond})
	r3 := w.call(t, fmt.Sprintf(`{"id":3,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",3]],"timeout_ms":150}`, addr))
	if r3.Status != "info" || string(r3.Mops) != `[["r","k0",null],["append","k0",3]]` {
		t.Fatalf("stall timeout: %+v mops=%s", r3, r3.Mops)
	}

	// 4. Full server stop + restart on same addr (kill_node simulation).
	srv.Close()
	rDown := w.call(t, fmt.Sprintf(`{"id":4,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",4]],"timeout_ms":350}`, addr))
	if rDown.Status != "info" || string(rDown.Mops) != `[["r","k0",null],["append","k0",4]]` {
		t.Fatalf("during outage: %+v mops=%s", rDown, rDown.Mops)
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("re-listen %s: %v", addr, err)
	}
	restarted := &mockMySQLServer{
		ln:          ln,
		wantUser:    "root",
		activeConns: make(map[net.Conn]struct{}),
		dbs:         map[string]bool{"information_schema": true, "fuss_dolt": true},
		store:       make(map[int64][]int64),
	}
	restarted.wg.Add(1)
	go restarted.acceptLoop()
	t.Cleanup(func() { restarted.Close() })

	r5 := w.call(t, fmt.Sprintf(`{"id":5,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",5]],"timeout_ms":2000}`, addr))
	if r5.Status != "ok" || string(r5.Mops) != `[["r","k0",[]],["append","k0",5]]` {
		t.Fatalf("post-restart txn failed: %+v mops=%s", r5, r5.Mops)
	}

	// Verify session isolation was re-applied on the reconnected session.
	_, rLogs := restarted.SnapshotLogs()
	foundSetIso := false
	for _, l := range rLogs {
		if l.sql == "SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE" {
			foundSetIso = true
			break
		}
	}
	if !foundSetIso {
		t.Fatalf("reconnected session did not re-apply SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE: %+v", rLogs)
	}
}

func TestAckLogAndVerifyAcksDurability(t *testing.T) {
	srv := newMockMySQLServer(t, "root", "", false, false)
	ackPath := filepath.Join(t.TempDir(), "acked_appends.txt")
	bin := getWorkerBin(t)

	// Missing ack log without -allow-empty-acks must fail (no vacuous pass).
	failEmpty := exec.Command(bin, "-port", strconv.Itoa(srv.Port()), "-verify-acks", ackPath)
	if out, err := failEmpty.CombinedOutput(); err == nil {
		t.Fatalf("expected missing ack log failure, got success: %s", out)
	}

	w := startWorkerProc(t, "-port", strconv.Itoa(srv.Port()), "-ack-log", ackPath)
	if resp := w.call(t, `{"id":0,"op":"init","worker_id":0}`); resp.Status != "ok" {
		t.Fatalf("init failed: %+v", resp)
	}
	if resp := w.call(t, `{"id":1,"op":"txn","mops":[["r","k0",null],["append","k0",11],["append","k1",22]],"timeout_ms":2000}`); resp.Status != "ok" {
		t.Fatalf("txn failed: %+v", resp)
	}

	okCmd := exec.Command(bin, "-port", strconv.Itoa(srv.Port()), "-verify-acks", ackPath)
	out, err := okCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("verify-acks failed: %v\n%s", err, out)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(out)), "OK acks=2 keys=2 sha256=") {
		t.Fatalf("unexpected verify-acks digest: %q", string(out))
	}

	srv.mu.Lock()
	delete(srv.store, 1)
	srv.mu.Unlock()
	lostCmd := exec.Command(bin, "-port", strconv.Itoa(srv.Port()), "-verify-acks", ackPath)
	lostOut, err := lostCmd.CombinedOutput()
	if err == nil {
		t.Fatalf("verify-acks passed despite lost write: %s", lostOut)
	}
	if !strings.Contains(string(lostOut), "lost 1 acknowledged append") || !strings.Contains(string(lostOut), "(k=1,v=22)") {
		t.Fatalf("unexpected lost-write output: %s", lostOut)
	}
}

func TestCleanExitOnShutdownEOFAndSIGTERM(t *testing.T) {
	srv := newMockMySQLServer(t, "root", "", false, false)

	t.Run("shutdown_op", func(t *testing.T) {
		bin := getWorkerBin(t)
		cmd := exec.Command(bin)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		r := bufio.NewReader(stdout)
		_, _ = io.WriteString(stdin, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`+"\n", srv.Addr()))
		if _, err := r.ReadBytes('\n'); err != nil {
			t.Fatal(err)
		}
		_, _ = io.WriteString(stdin, `{"id":-1,"op":"shutdown"}`+"\n")
		line, err := r.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var resp pipeResp
		if err := json.Unmarshal(line, &resp); err != nil || resp.Status != "ok" || resp.ID != -1 {
			t.Fatalf("unexpected shutdown reply: %q", string(line))
		}
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("worker exited non-zero on shutdown: %v", err)
		}
	})

	t.Run("stdin_eof", func(t *testing.T) {
		bin := getWorkerBin(t)
		cmd := exec.Command(bin)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		_ = stdin.Close()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("worker exited non-zero on EOF: %v", err)
		}
	})

	t.Run("sigterm", func(t *testing.T) {
		bin := getWorkerBin(t)
		cmd := exec.Command(bin)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		defer stdin.Close()
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		_, _ = io.WriteString(stdin, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`+"\n", srv.Addr()))
		if _, err := bufio.NewReader(stdout).ReadBytes('\n'); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Fatalf("worker exited non-zero on SIGTERM: %v", err)
		}
	})
}

func TestScenariosLoadViaFussYAMLValidator(t *testing.T) {
	binDir := t.TempDir()
	fussBin := filepath.Join(binDir, "fuss")
	build := exec.Command("go", "build", "-o", fussBin, "../..")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build fuss: %v\n%s", err, out)
	}

	const missingTarget = "/nonexistent-fuss-probe-binary"
	scenarios := []string{
		"scenario_dolt_serializable.yaml",
		"scenario_dolt_faults.yaml",
		"scenario_dolt_crashfs.yaml",
	}
	for _, sc := range scenarios {
		t.Run(sc, func(t *testing.T) {
			cmd := exec.Command(fussBin, "-target-config", sc, "-target", missingTarget, "-n", "1")
			out, err := cmd.CombinedOutput()
			text := string(out)
			if err == nil {
				t.Fatalf("expected missing-binary error, got success: %s", text)
			}
			if strings.Contains(text, "target-config") {
				t.Fatalf("LoadYAMLTarget rejected %s:\n%s", sc, text)
			}
			if !strings.Contains(text, missingTarget) {
				t.Fatalf("expected %s to pass LoadYAMLTarget and fail at binary lookup, got:\n%s", sc, text)
			}
		})
	}

	t.Run("invalid_yaml_rejected", func(t *testing.T) {
		badPath := filepath.Join(binDir, "bad.yaml")
		badYAML := "name: bad\ntopology:\n  nodes: 1\n  crash_fs: true\n  start: [/bin/true]\nnemesis:\n  duration: 5s\n  interval: 2s\n  actions:\n    - type: power_cut\n      target: \"0\"\n      unknown_field: true\n"
		if err := os.WriteFile(badPath, []byte(badYAML), 0o644); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(fussBin, "-target-config", badPath, "-target", missingTarget, "-n", "1")
		out, _ := cmd.CombinedOutput()
		if !strings.Contains(string(out), "target-config") {
			t.Fatalf("expected LoadYAMLTarget error for invalid YAML, got:\n%s", string(out))
		}
	})
}

func TestDoltCrashfsRunCommandOmitsUnexpandedTemplates(t *testing.T) {
	raw, err := os.ReadFile("scenario_dolt_crashfs.yaml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, "models: [snapshot-isolation]") {
		t.Fatal("scenario_dolt_crashfs.yaml must check snapshot-isolation")
	}
	cmd := runCommandArgv(text, "verify_durability_mid_run")
	if len(cmd) == 0 {
		t.Fatal("scenario_dolt_crashfs.yaml: missing verify_durability_mid_run cmd")
	}
	joined := strings.Join(cmd, " ")
	if strings.Contains(joined, "${dir}") || strings.Contains(joined, "${client_port}") {
		t.Fatalf("run_command cmd still contains unexpanded templates: %v", cmd)
	}
	if !strings.Contains(joined, "-allow-empty-acks") {
		t.Fatalf("mid-run probe must pass -allow-empty-acks, got %v", cmd)
	}

	script := exec.Command("/bin/sh", "scripts/verify-dolt-acks.sh", "${client_port}", "${dir}/acked_appends.txt", "examples/dolt/bin/doltworker")
	out, err := script.CombinedOutput()
	if err == nil {
		t.Fatalf("expected unexpanded placeholder rejection, got success: %s", out)
	}
	if !strings.Contains(string(out), "unexpanded placeholder") {
		t.Fatalf("unexpected placeholder error: %s", out)
	}
}

func TestPowerCutSchemaLossReturnsInfoAndRecreates(t *testing.T) {
	srv := newMockMySQLServer(t, "root", "", false, true)
	w := startWorkerProc(t, "-isolation", "SERIALIZABLE")

	initResp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, srv.Addr()))
	if initResp.Status != "ok" || initResp.Protocol != 1 {
		t.Fatalf("init failed: %+v (stderr=%s)", initResp, w.stderr.String())
	}

	okResp := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["append","k0",1],["r","k0",null]],"timeout_ms":2000}`, srv.Addr()))
	if okResp.Status != "ok" {
		t.Fatalf("pre-cut txn failed: %+v (stderr=%s)", okResp, w.stderr.String())
	}

	srv.wipeSchemaAndDropConns()

	infoResp := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",2]],"timeout_ms":2000}`, srv.Addr()))
	if infoResp.Status != "info" {
		t.Fatalf("post-cut txn status = %q, want info (resp=%+v stderr=%s)", infoResp.Status, infoResp, w.stderr.String())
	}
	if !strings.Contains(string(infoResp.Mops), `["r","k0",null]`) {
		t.Fatalf("post-cut txn mops = %s, want null reads", infoResp.Mops)
	}

	dbOK, tableOK := srv.schemaReady()
	if !dbOK || !tableOK {
		_, logs := srv.SnapshotLogs()
		t.Fatalf("reconnect did not recreate fuss_dolt/list_state: db=%v table=%v logs=%v stderr=%s", dbOK, tableOK, logs, w.stderr.String())
	}

	retry := w.call(t, fmt.Sprintf(`{"id":3,"op":"txn","target":%q,"mops":[["append","k0",3],["r","k0",null]],"timeout_ms":2000}`, srv.Addr()))
	if retry.Status != "ok" {
		t.Fatalf("post-recreate txn failed: %+v (stderr=%s)", retry, w.stderr.String())
	}
	if string(retry.Mops) != `[["append","k0",3],["r","k0",[3]]]` {
		t.Fatalf("post-recreate txn mops = %s", retry.Mops)
	}

	shut := w.call(t, `{"id":4,"op":"shutdown"}`)
	if shut.Status != "ok" {
		t.Fatalf("shutdown after schema loss: %+v (stderr=%s)", shut, w.stderr.String())
	}
}

func TestInitSchemaCreatesFussDoltAndListState(t *testing.T) {
	srv := newMockMySQLServer(t, "root", "", false, true)
	bin := getWorkerBin(t)
	cmd := exec.Command(bin,
		"-host", "127.0.0.1",
		"-port", strconv.Itoa(srv.Port()),
		"-user", "root",
		"-password", "",
		"-database", "fuss_dolt",
		"-dial-timeout", "2s",
		"-init-schema",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("init-schema failed: %v\n%s", err, out)
	}
	dbOK, tableOK := srv.schemaReady()
	if !dbOK || !tableOK {
		_, logs := srv.SnapshotLogs()
		t.Fatalf("init-schema did not create fuss_dolt/list_state: db=%v table=%v logs=%v", dbOK, tableOK, logs)
	}
}

func TestVerifyAcksMissingFussDolt(t *testing.T) {
	srv := newMockMySQLServer(t, "root", "", false, true)
	bin := getWorkerBin(t)
	ackPath := filepath.Join(t.TempDir(), "acked_appends.txt")

	emptyCmd := exec.Command(bin, "-port", strconv.Itoa(srv.Port()), "-database", "fuss_dolt", "-verify-acks", ackPath, "-allow-empty-acks")
	emptyOut, err := emptyCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("allow-empty-acks should pass before fuss_dolt exists: %v\n%s", err, emptyOut)
	}
	if strings.TrimSpace(string(emptyOut)) != "OK acks=0 keys=0" {
		t.Fatalf("unexpected empty-ack digest: %q", emptyOut)
	}

	if err := os.WriteFile(ackPath, []byte("0 11\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	lostCmd := exec.Command(bin, "-port", strconv.Itoa(srv.Port()), "-database", "fuss_dolt", "-verify-acks", ackPath)
	lostOut, err := lostCmd.CombinedOutput()
	if err == nil {
		t.Fatalf("verify-acks passed with acks on disk and missing fuss_dolt: %s", lostOut)
	}
	if !strings.Contains(string(lostOut), "missing acknowledged data") {
		t.Fatalf("expected missing acknowledged data error, got: %s", lostOut)
	}
}

func runCommandArgv(yamlText, name string) []string {
	lines := strings.Split(yamlText, "\n")
	inAction := false
	inCmd := false
	var cmd []string
	for _, line := range lines {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(trim, "- type:") {
			inAction = false
			inCmd = false
		}
		if trim == "name: "+name {
			inAction = true
			continue
		}
		if !inAction {
			continue
		}
		if trim == "cmd:" {
			inCmd = true
			continue
		}
		if inCmd {
			if strings.HasPrefix(trim, "- ") {
				cmd = append(cmd, strings.Trim(strings.TrimPrefix(trim, "- "), `"'`))
				continue
			}
			break
		}
	}
	return cmd
}
