package postgres_test

import (
	"bufio"
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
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

type mockAuthMode int

const (
	authOk mockAuthMode = iota
	authCleartext
	authMD5
	authSCRAM
)

type queryFault struct {
	matchSubstr string
	sqlState    string
	message     string
	dropConn    bool
	delay       time.Duration
}

type mockQueryLog struct {
	connID int
	sql    string
}

type mockPGServer struct {
	ln       net.Listener
	authMode mockAuthMode
	wantUser string
	wantPass string
	wantDB   string

	mu          sync.Mutex
	nextConn    int
	conns       int
	activeConns map[net.Conn]struct{}
	logs        []mockQueryLog
	store       map[int64][]int64
	faults      []queryFault
	closed      bool
	wg          sync.WaitGroup
}

func newMockPGServer(t *testing.T, mode mockAuthMode, user, pass, db string) *mockPGServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock pg: %v", err)
	}
	s := &mockPGServer{
		ln:       ln,
		authMode: mode,
		wantUser: user,
		wantPass: pass,
		wantDB:   db,
		store:    make(map[int64][]int64),
	}
	s.wg.Add(1)
	go s.acceptLoop()
	t.Cleanup(func() { s.Close() })
	return s
}

func (s *mockPGServer) Addr() string { return s.ln.Addr().String() }

func (s *mockPGServer) Port() int { return s.ln.Addr().(*net.TCPAddr).Port }

func (s *mockPGServer) Close() {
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

func (s *mockPGServer) AddFault(f queryFault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = append(s.faults, f)
}

func (s *mockPGServer) SnapshotLogs() (int, []mockQueryLog) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]mockQueryLog, len(s.logs))
	copy(cp, s.logs)
	return s.conns, cp
}

func (s *mockPGServer) popFault(sql string) (queryFault, bool) {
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

func (s *mockPGServer) acceptLoop() {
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

func (s *mockPGServer) serveConn(conn net.Conn, connID int) {
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	params, err := readStartupMessage(r)
	if err != nil {
		return
	}
	if s.wantUser != "" && params["user"] != s.wantUser {
		_ = writePGError(w, "FATAL", "28P01", "wrong user "+params["user"])
		return
	}
	if s.wantDB != "" && params["database"] != s.wantDB {
		_ = writePGError(w, "FATAL", "3D000", "wrong db "+params["database"])
		return
	}
	if err := s.handleAuth(r, w, params["user"]); err != nil {
		_ = writePGError(w, "FATAL", "28P01", err.Error())
		return
	}
	if err := writeAuthInt(w, 0); err != nil {
		return
	}
	if err := writePGFrame(w, 'Z', []byte{'I'}); err != nil {
		return
	}

	var txStatus byte = 'I'
	pendingRows := map[int64][]int64{}

	for {
		msgType, payload, err := readFrontendFrame(r)
		if err != nil {
			return
		}
		switch msgType {
		case 'X':
			return
		case 'Q':
			sql := strings.TrimSpace(strings.TrimRight(string(payload), "\x00"))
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
				if f.sqlState != "" || f.message != "" {
					if err := writePGError(w, "ERROR", f.sqlState, f.message); err != nil {
						return
					}
					if txStatus == 'T' {
						txStatus = 'E'
					}
					if strings.EqualFold(sql, "COMMIT") {
						pendingRows = map[int64][]int64{}
						txStatus = 'I'
					}
					if err := writePGFrame(w, 'Z', []byte{txStatus}); err != nil {
						return
					}
					continue
				}
			}

			upper := strings.ToUpper(sql)
			switch {
			case strings.HasPrefix(upper, "CREATE TABLE"), strings.HasPrefix(upper, "CREATE INDEX"):
				_ = writeCommandComplete(w, "CREATE")
			case strings.HasPrefix(upper, "BEGIN"):
				txStatus = 'T'
				pendingRows = map[int64][]int64{}
				_ = writeCommandComplete(w, "BEGIN")
			case upper == "COMMIT":
				s.mu.Lock()
				for k, vals := range pendingRows {
					s.store[k] = append([]int64(nil), vals...)
				}
				s.mu.Unlock()
				pendingRows = map[int64][]int64{}
				txStatus = 'I'
				_ = writeCommandComplete(w, "COMMIT")
			case upper == "ROLLBACK":
				pendingRows = map[int64][]int64{}
				txStatus = 'I'
				_ = writeCommandComplete(w, "ROLLBACK")
			case upper == "SELECT 1":
				_ = writeRowDescription(w, "col")
				_ = writeDataRow(w, "1")
				_ = writeCommandComplete(w, "SELECT 1")
			case strings.HasPrefix(upper, "SELECT COUNT(*) FROM LIST_STATE WHERE K BETWEEN "):
				lo, hi, ok := parseBetweenBounds(sql)
				if !ok {
					_ = writePGError(w, "ERROR", "42601", "bad range select: "+sql)
					txStatus = 'E'
					break
				}
				merged := map[int64]bool{}
				s.mu.Lock()
				for k, vals := range s.store {
					if k >= lo && k <= hi && len(vals) > 0 {
						merged[k] = true
					}
				}
				s.mu.Unlock()
				for k, vals := range pendingRows {
					if k >= lo && k <= hi && len(vals) > 0 {
						merged[k] = true
					}
				}
				_ = writeRowDescription(w, "count")
				_ = writeDataRow(w, strconv.Itoa(len(merged)))
				_ = writeCommandComplete(w, "SELECT 1")
			case upper == "SELECT K, VALS FROM LIST_STATE":
				s.mu.Lock()
				snap := make(map[int64][]int64, len(s.store))
				for k, vals := range s.store {
					snap[k] = append([]int64(nil), vals...)
				}
				s.mu.Unlock()
				for k, vals := range pendingRows {
					snap[k] = append([]int64(nil), vals...)
				}
				_ = writeMultiColRowDescription(w, "k", "vals")
				for k, vals := range snap {
					_ = writeMultiColDataRow(w, strconv.FormatInt(k, 10), joinInt64CSV(vals))
				}
				_ = writeCommandComplete(w, fmt.Sprintf("SELECT %d", len(snap)))
			case strings.HasPrefix(upper, "SELECT VALS FROM LIST_STATE WHERE K = "):
				k, ok := parseSelectKey(sql)
				if !ok {
					_ = writePGError(w, "ERROR", "42601", "bad select: "+sql)
					txStatus = 'E'
					break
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
				_ = writeRowDescription(w, "vals")
				if exists {
					_ = writeDataRow(w, joinInt64CSV(vals))
					_ = writeCommandComplete(w, "SELECT 1")
				} else {
					_ = writeCommandComplete(w, "SELECT 0")
				}
			case strings.HasPrefix(upper, "INSERT INTO LIST_STATE (K, VALS) VALUES ("):
				k, v, isUpsert, ok := parseInsertListState(sql)
				if !ok {
					_ = writePGError(w, "ERROR", "42601", "bad insert: "+sql)
					txStatus = 'E'
					break
				}
				cur, exists := pendingRows[k]
				if !exists {
					s.mu.Lock()
					if stored, ok := s.store[k]; ok {
						cur = append([]int64(nil), stored...)
						exists = true
					}
					s.mu.Unlock()
				}
				if exists && !isUpsert {
					_ = writePGError(w, "ERROR", "23505", "duplicate key value violates unique constraint")
					txStatus = 'E'
					break
				}
				next := append(append([]int64(nil), cur...), v)
				if txStatus == 'T' {
					pendingRows[k] = next
				} else {
					s.mu.Lock()
					s.store[k] = next
					s.mu.Unlock()
				}
				_ = writeCommandComplete(w, "INSERT 0 1")
			case strings.HasPrefix(upper, "UPDATE LIST_STATE SET VALS = '"):
				k, vals, ok := parseUpdateListState(sql)
				if !ok {
					_ = writePGError(w, "ERROR", "42601", "bad update: "+sql)
					txStatus = 'E'
					break
				}
				if txStatus == 'T' {
					pendingRows[k] = vals
				} else {
					s.mu.Lock()
					s.store[k] = vals
					s.mu.Unlock()
				}
				_ = writeCommandComplete(w, "UPDATE 1")
			default:
				_ = writePGError(w, "ERROR", "42601", "unsupported query: "+sql)
				if txStatus == 'T' {
					txStatus = 'E'
				}
			}
			if err := writePGFrame(w, 'Z', []byte{txStatus}); err != nil {
				return
			}
		}
	}
}

func (s *mockPGServer) handleAuth(r *bufio.Reader, w *bufio.Writer, user string) error {
	switch s.authMode {
	case authOk:
		return nil
	case authCleartext:
		if err := writeAuthInt(w, 3); err != nil {
			return err
		}
		typ, payload, err := readFrontendFrame(r)
		if err != nil || typ != 'p' {
			return fmt.Errorf("expected password frame")
		}
		got := strings.TrimRight(string(payload), "\x00")
		if got != s.wantPass {
			return fmt.Errorf("cleartext password mismatch")
		}
		return nil
	case authMD5:
		salt := [4]byte{0x11, 0x22, 0x33, 0x44}
		var payload [8]byte
		binary.BigEndian.PutUint32(payload[0:4], 5)
		copy(payload[4:8], salt[:])
		if err := writePGFrame(w, 'R', payload[:]); err != nil {
			return err
		}
		typ, gotPayload, err := readFrontendFrame(r)
		if err != nil || typ != 'p' {
			return fmt.Errorf("expected md5 password frame")
		}
		inner := md5.Sum([]byte(s.wantPass + user))
		outerIn := append([]byte(hex.EncodeToString(inner[:])), salt[:]...)
		outer := md5.Sum(outerIn)
		want := "md5" + hex.EncodeToString(outer[:])
		if strings.TrimRight(string(gotPayload), "\x00") != want {
			return fmt.Errorf("md5 password mismatch")
		}
		return nil
	case authSCRAM:
		var saslInit bytes.Buffer
		var code [4]byte
		binary.BigEndian.PutUint32(code[:], 10)
		saslInit.Write(code[:])
		saslInit.WriteString("SCRAM-SHA-256\x00\x00")
		if err := writePGFrame(w, 'R', saslInit.Bytes()); err != nil {
			return err
		}
		typ, initPayload, err := readFrontendFrame(r)
		if err != nil || typ != 'p' {
			return fmt.Errorf("expected SASLInitialResponse")
		}
		zero := bytes.IndexByte(initPayload, 0)
		if zero < 0 || string(initPayload[:zero]) != "SCRAM-SHA-256" {
			return fmt.Errorf("unexpected SASL mechanism")
		}
		if len(initPayload) < zero+5 {
			return fmt.Errorf("truncated SASLInitialResponse")
		}
		cLen := int(binary.BigEndian.Uint32(initPayload[zero+1 : zero+5]))
		clientFirst := string(initPayload[zero+5 : zero+5+cLen])
		if !strings.HasPrefix(clientFirst, "n,,") {
			return fmt.Errorf("unexpected GS2 header: %q", clientFirst)
		}
		clientFirstBare := clientFirst[3:]
		idx := strings.Index(clientFirstBare, "r=")
		if idx < 0 {
			return fmt.Errorf("missing client nonce")
		}
		clientNonce := clientFirstBare[idx+2:]
		serverNonce := clientNonce + "MockServerNonce99"
		salt := []byte("0123456789abcdef")
		iter := 4096
		serverFirst := fmt.Sprintf("r=%s,s=%s,i=%d", serverNonce, base64.StdEncoding.EncodeToString(salt), iter)

		var cont bytes.Buffer
		binary.BigEndian.PutUint32(code[:], 11)
		cont.Write(code[:])
		cont.WriteString(serverFirst)
		if err := writePGFrame(w, 'R', cont.Bytes()); err != nil {
			return err
		}

		typ, finalPayload, err := readFrontendFrame(r)
		if err != nil || typ != 'p' {
			return fmt.Errorf("expected SASLResponse")
		}
		clientFinal := string(finalPayload)
		pIdx := strings.LastIndex(clientFinal, ",p=")
		if pIdx < 0 {
			return fmt.Errorf("missing proof in client-final")
		}
		clientFinalWithoutProof := clientFinal[:pIdx]
		gotProof, err := base64.StdEncoding.DecodeString(clientFinal[pIdx+3:])
		if err != nil {
			return err
		}

		salted := testPBKDF2SHA256([]byte(s.wantPass), salt, iter)
		clientKey := testHMAC(salted, []byte("Client Key"))
		storedKey := sha256.Sum256(clientKey)
		authMsg := clientFirstBare + "," + serverFirst + "," + clientFinalWithoutProof
		clientSig := testHMAC(storedKey[:], []byte(authMsg))
		wantProof := make([]byte, len(clientKey))
		for i := range clientKey {
			wantProof[i] = clientKey[i] ^ clientSig[i]
		}
		if !hmac.Equal(gotProof, wantProof) {
			return fmt.Errorf("SCRAM proof mismatch")
		}
		serverKey := testHMAC(salted, []byte("Server Key"))
		serverSig := testHMAC(serverKey, []byte(authMsg))

		var fin bytes.Buffer
		binary.BigEndian.PutUint32(code[:], 12)
		fin.Write(code[:])
		fin.WriteString("v=" + base64.StdEncoding.EncodeToString(serverSig))
		return writePGFrame(w, 'R', fin.Bytes())
	default:
		return fmt.Errorf("unknown auth mode")
	}
}

func testHMAC(key, data []byte) []byte {
	m := hmac.New(sha256.New, key)
	m.Write(data)
	return m.Sum(nil)
}

func testPBKDF2SHA256(password, salt []byte, iter int) []byte {
	m := hmac.New(sha256.New, password)
	m.Write(salt)
	m.Write([]byte{0, 0, 0, 1})
	u := m.Sum(nil)
	out := append([]byte(nil), u...)
	for i := 1; i < iter; i++ {
		m.Reset()
		m.Write(u)
		u = m.Sum(u[:0])
		for j := range out {
			out[j] ^= u[j]
		}
	}
	return out
}

func readStartupMessage(r *bufio.Reader) (map[string]string, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	total := int(binary.BigEndian.Uint32(lenBuf[:]))
	if total < 8 || total > 65536 {
		return nil, fmt.Errorf("bad startup length %d", total)
	}
	body := make([]byte, total-4)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	if binary.BigEndian.Uint32(body[0:4]) != 196608 {
		return nil, fmt.Errorf("unexpected protocol version")
	}
	params := make(map[string]string)
	rest := body[4:]
	for len(rest) > 0 && rest[0] != 0 {
		kEnd := bytes.IndexByte(rest, 0)
		if kEnd < 0 {
			break
		}
		k := string(rest[:kEnd])
		rest = rest[kEnd+1:]
		vEnd := bytes.IndexByte(rest, 0)
		if vEnd < 0 {
			break
		}
		v := string(rest[:vEnd])
		rest = rest[vEnd+1:]
		params[k] = v
	}
	return params, nil
}

func readFrontendFrame(r *bufio.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	n := int(binary.BigEndian.Uint32(hdr[1:5]))
	if n < 4 {
		return 0, nil, fmt.Errorf("bad frame len %d", n)
	}
	if n == 4 {
		return hdr[0], nil, nil
	}
	body := make([]byte, n-4)
	if _, err := io.ReadFull(r, body); err != nil {
		return 0, nil, err
	}
	return hdr[0], body, nil
}

func writePGFrame(w *bufio.Writer, msgType byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = msgType
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(payload)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return w.Flush()
}

func writeAuthInt(w *bufio.Writer, code uint32) error {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], code)
	return writePGFrame(w, 'R', b[:])
}

func writeCommandComplete(w *bufio.Writer, tag string) error {
	return writePGFrame(w, 'C', append([]byte(tag), 0))
}

func writeRowDescription(w *bufio.Writer, col string) error {
	var b bytes.Buffer
	b.Write([]byte{0, 1}) // 1 column
	b.WriteString(col)
	b.WriteByte(0)
	b.Write(make([]byte, 18)) // OID, attr, typeOID, typeSize, typeMod, format
	return writePGFrame(w, 'T', b.Bytes())
}

func writeDataRow(w *bufio.Writer, val string) error {
	var b bytes.Buffer
	b.Write([]byte{0, 1})
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(val)))
	b.Write(n[:])
	b.WriteString(val)
	return writePGFrame(w, 'D', b.Bytes())
}

func writePGError(w *bufio.Writer, severity, sqlState, msg string) error {
	var b bytes.Buffer
	b.WriteByte('S')
	b.WriteString(severity)
	b.WriteByte(0)
	if sqlState != "" {
		b.WriteByte('C')
		b.WriteString(sqlState)
		b.WriteByte(0)
	}
	b.WriteByte('M')
	b.WriteString(msg)
	b.WriteByte(0)
	b.WriteByte(0)
	return writePGFrame(w, 'E', b.Bytes())
}

func writeMultiColRowDescription(w *bufio.Writer, cols ...string) error {
	var b bytes.Buffer
	var n [2]byte
	binary.BigEndian.PutUint16(n[:], uint16(len(cols)))
	b.Write(n[:])
	for _, col := range cols {
		b.WriteString(col)
		b.WriteByte(0)
		b.Write(make([]byte, 18))
	}
	return writePGFrame(w, 'T', b.Bytes())
}

func writeMultiColDataRow(w *bufio.Writer, vals ...string) error {
	var b bytes.Buffer
	var n [2]byte
	binary.BigEndian.PutUint16(n[:], uint16(len(vals)))
	b.Write(n[:])
	var l [4]byte
	for _, val := range vals {
		binary.BigEndian.PutUint32(l[:], uint32(len(val)))
		b.Write(l[:])
		b.WriteString(val)
	}
	return writePGFrame(w, 'D', b.Bytes())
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

func parseBetweenBounds(sql string) (int64, int64, bool) {
	const prefix = "SELECT COUNT(*) FROM list_state WHERE k BETWEEN "
	if !strings.HasPrefix(sql, prefix) {
		return 0, 0, false
	}
	parts := strings.Split(sql[len(prefix):], " AND ")
	if len(parts) != 2 {
		return 0, 0, false
	}
	lo, err1 := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	hi, err2 := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	return lo, hi, err1 == nil && err2 == nil
}

func parseInsertListState(sql string) (int64, int64, bool, bool) {
	const prefix = "INSERT INTO list_state (k, vals) VALUES ("
	const upsertSuffix = ") ON CONFLICT (k) DO UPDATE SET vals = list_state.vals || ',' || EXCLUDED.vals"
	if !strings.HasPrefix(sql, prefix) {
		return 0, 0, false, false
	}
	rest := sql[len(prefix):]
	isUpsert := false
	if strings.HasSuffix(rest, upsertSuffix) {
		isUpsert = true
		rest = rest[:len(rest)-len(upsertSuffix)]
	} else if strings.HasSuffix(rest, ")") {
		rest = rest[:len(rest)-1]
	} else {
		return 0, 0, false, false
	}
	parts := strings.Split(rest, ",")
	if len(parts) != 2 {
		return 0, 0, false, false
	}
	k, err1 := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	vStr := strings.Trim(strings.TrimSpace(parts[1]), "'")
	v, err2 := strconv.ParseInt(vStr, 10, 64)
	return k, v, isUpsert, err1 == nil && err2 == nil
}

func parseUpdateListState(sql string) (int64, []int64, bool) {
	const prefix = "UPDATE list_state SET vals = '"
	const mid = "' WHERE k = "
	if !strings.HasPrefix(sql, prefix) {
		return 0, nil, false
	}
	rest := sql[len(prefix):]
	idx := strings.Index(rest, mid)
	if idx < 0 {
		return 0, nil, false
	}
	valsCSV := rest[:idx]
	kStr := strings.TrimSpace(rest[idx+len(mid):])
	k, err := strconv.ParseInt(kStr, 10, 64)
	if err != nil {
		return 0, nil, false
	}
	parts := strings.Split(valsCSV, ",")
	vals := make([]int64, 0, len(parts))
	for _, p := range parts {
		v, err := strconv.ParseInt(strings.TrimSpace(p), 10, 64)
		if err != nil {
			return 0, nil, false
		}
		vals = append(vals, v)
	}
	return k, vals, true
}

var (
	buildOnce sync.Once
	workerBin string
	buildErr  error
)

func getWorkerBin(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "pgworker-test-*")
		if err != nil {
			buildErr = err
			return
		}
		workerBin = filepath.Join(dir, "pgworker")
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

type workerProc struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	stderr *bytes.Buffer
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
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker: %v", err)
	}
	p := &workerProc{
		cmd:    cmd,
		stdin:  stdin,
		stdout: bufio.NewReader(stdout),
		stderr: &stderr,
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

func TestAuthModesAndPing(t *testing.T) {
	modes := []struct {
		name string
		mode mockAuthMode
		pass string
	}{
		{"ok", authOk, ""},
		{"cleartext", authCleartext, "clear-secret"},
		{"md5", authMD5, "md5-secret"},
		{"scram_sha256", authSCRAM, "scram-secret"},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockPGServer(t, tc.mode, "postgres", tc.pass, "postgres")
			bin := getWorkerBin(t)
			cmd := exec.Command(bin,
				"-dialect", "postgres",
				"-host", "127.0.0.1",
				"-port", strconv.Itoa(srv.Port()),
				"-user", "postgres",
				"-password", tc.pass,
				"-database", "postgres",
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

func TestTransactionGroupingAndEmptyRead(t *testing.T) {
	srv := newMockPGServer(t, authSCRAM, "postgres", "s3cr3t", "postgres")
	w := startWorkerProc(t,
		"-dialect", "postgres",
		"-isolation", "REPEATABLE READ",
		"-user", "postgres",
		"-password", "s3cr3t",
		"-database", "postgres",
	)

	initResp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, srv.Addr()))
	if initResp.Status != "ok" || initResp.Protocol != 1 {
		t.Fatalf("init failed: %+v", initResp)
	}

	// First txn: read empty key k0, append 1, read k0 again (sees [1]).
	r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",1],["r","k0",null]],"timeout_ms":2000}`, srv.Addr()))
	if r1.Status != "ok" {
		t.Fatalf("txn 1 failed: %+v", r1)
	}
	want1 := `[["r","k0",[]],["append","k0",1],["r","k0",[1]]]`
	if string(r1.Mops) != want1 {
		t.Fatalf("txn 1 mops:\n got: %s\nwant: %s", r1.Mops, want1)
	}

	// Second txn: append duplicate 1 to verify duplicate preservation for pkg/elle.
	r2 := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["append","k0",1],["r","k0",null]],"timeout_ms":2000}`, srv.Addr()))
	if r2.Status != "ok" {
		t.Fatalf("txn 2 failed: %+v", r2)
	}
	want2 := `[["append","k0",1],["r","k0",[1,1]]]`
	if string(r2.Mops) != want2 {
		t.Fatalf("txn 2 mops:\n got: %s\nwant: %s", r2.Mops, want2)
	}

	conns, logs := srv.SnapshotLogs()
	if conns != 1 {
		t.Fatalf("expected 1 persistent TCP connection per worker slot, got %d", conns)
	}
	var sqls []string
	for _, l := range logs {
		if l.connID != 1 {
			t.Fatalf("query executed on unexpected conn %d: %s", l.connID, l.sql)
		}
		sqls = append(sqls, l.sql)
	}
	joined := strings.Join(sqls, "\n")
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS list_state (k INT PRIMARY KEY, vals TEXT NOT NULL)",
		"BEGIN ISOLATION LEVEL REPEATABLE READ",
		"SELECT vals FROM list_state WHERE k = 0",
		"INSERT INTO list_state (k, vals) VALUES (0, '1') ON CONFLICT (k) DO UPDATE SET vals = list_state.vals || ',' || EXCLUDED.vals",
		"COMMIT",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing expected SQL %q in:\n%s", want, joined)
		}
	}
}

func TestImmudbDialect(t *testing.T) {
	srv := newMockPGServer(t, authCleartext, "immudb", "immudb", "defaultdb")
	w := startWorkerProc(t,
		"-dialect", "immudb",
		"-port", strconv.Itoa(srv.Port()),
		"-isolation", "SERIALIZABLE",
	)

	initResp := w.call(t, `{"id":0,"op":"init","worker_id":0,"addrs":["127.0.0.1:9999"]}`)
	if initResp.Status != "ok" || initResp.Protocol != 1 {
		t.Fatalf("immudb init failed: %+v", initResp)
	}

	r1 := w.call(t, `{"id":1,"op":"txn","mops":[["r","k3",null],["append","k3",42]],"timeout_ms":2000}`)
	if r1.Status != "ok" {
		t.Fatalf("immudb txn 1 failed: %+v", r1)
	}
	if string(r1.Mops) != `[["r","k3",[]],["append","k3",42]]` {
		t.Fatalf("immudb txn 1 mops = %s", r1.Mops)
	}

	r2 := w.call(t, `{"id":2,"op":"txn","mops":[["append","k3",43],["r","k3",null]],"timeout_ms":2000}`)
	if r2.Status != "ok" {
		t.Fatalf("immudb txn 2 failed: %+v", r2)
	}
	if string(r2.Mops) != `[["append","k3",43],["r","k3",[42,43]]]` {
		t.Fatalf("immudb txn 2 mops = %s", r2.Mops)
	}

	conns, logs := srv.SnapshotLogs()
	if conns != 1 {
		t.Fatalf("expected 1 persistent connection for immudb, got %d", conns)
	}
	var sqls []string
	for _, l := range logs {
		sqls = append(sqls, l.sql)
	}
	joined := strings.Join(sqls, "\n")
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS list_state (k INTEGER NOT NULL, vals VARCHAR(65535) NOT NULL, PRIMARY KEY (k))",
		"BEGIN TRANSACTION",
		"INSERT INTO list_state (k, vals) VALUES (3, '42')",
		"UPDATE list_state SET vals = '42,43' WHERE k = 3",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("missing expected immudb SQL %q in:\n%s", want, joined)
		}
	}
	if strings.Contains(joined, "ON CONFLICT") {
		t.Fatalf("immudb dialect must not emit postgres ON CONFLICT:\n%s", joined)
	}
}

func TestSerializationConflictReturnsFailNeverRetries(t *testing.T) {
	srv := newMockPGServer(t, authOk, "postgres", "", "postgres")
	w := startWorkerProc(t, "-dialect", "postgres", "-isolation", "SERIALIZABLE")

	initResp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, srv.Addr()))
	if initResp.Status != "ok" {
		t.Fatalf("init failed: %+v", initResp)
	}

	// 1. SQLSTATE 40001 on INSERT.
	srv.AddFault(queryFault{matchSubstr: "INSERT INTO list_state", sqlState: "40001", message: "could not serialize access due to read/write dependencies among transactions"})
	r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",1]],"timeout_ms":2000}`, srv.Addr()))
	if r1.Status != "fail" {
		t.Fatalf("40001 on INSERT: got status %q, want fail (%+v)", r1.Status, r1)
	}

	// 2. SQLSTATE 40001 at COMMIT time (classic PostgreSQL SSI abort).
	srv.AddFault(queryFault{matchSubstr: "COMMIT", sqlState: "40001", message: "could not serialize access"})
	r2 := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",2]],"timeout_ms":2000}`, srv.Addr()))
	if r2.Status != "fail" {
		t.Fatalf("40001 on COMMIT: got status %q, want fail (%+v)", r2.Status, r2)
	}

	// 3. SQLSTATE 40P01 deadlock_detected.
	srv.AddFault(queryFault{matchSubstr: "SELECT v", sqlState: "40P01", message: "deadlock detected"})
	r3 := w.call(t, fmt.Sprintf(`{"id":3,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",3]],"timeout_ms":2000}`, srv.Addr()))
	if r3.Status != "fail" {
		t.Fatalf("40P01 on SELECT: got status %q, want fail (%+v)", r3.Status, r3)
	}

	// 4. Subsequent clean transaction succeeds on the same connection, seeing empty k0 (aborts did not commit).
	r4 := w.call(t, fmt.Sprintf(`{"id":4,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",4]],"timeout_ms":2000}`, srv.Addr()))
	if r4.Status != "ok" {
		t.Fatalf("post-conflict txn failed: %+v", r4)
	}
	if string(r4.Mops) != `[["r","k0",[]],["append","k0",4]]` {
		t.Fatalf("post-conflict read saw uncommitted writes: %s", r4.Mops)
	}

	conns, logs := srv.SnapshotLogs()
	if conns != 1 {
		t.Fatalf("conflicts should not tear down connection: conns=%d", conns)
	}
	begins, rollbacks := 0, 0
	for _, l := range logs {
		if strings.HasPrefix(l.sql, "BEGIN ") {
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

func TestAmbiguousNetworkAndCommitErrorsReturnInfoNullAndReconnect(t *testing.T) {
	srv := newMockPGServer(t, authOk, "postgres", "", "postgres")
	w := startWorkerProc(t, "-dialect", "postgres", "-isolation", "SERIALIZABLE")

	initResp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, srv.Addr()))
	if initResp.Status != "ok" {
		t.Fatalf("init failed: %+v", initResp)
	}

	// 1. Socket drop mid-COMMIT.
	srv.AddFault(queryFault{matchSubstr: "COMMIT", dropConn: true})
	r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",1]],"timeout_ms":2000}`, srv.Addr()))
	if r1.Status != "info" {
		t.Fatalf("drop on COMMIT: got %q, want info (%+v)", r1.Status, r1)
	}
	if string(r1.Mops) != `[["r","k0",null],["append","k0",1]]` {
		t.Fatalf("info response must keep null read values, got %s", r1.Mops)
	}

	// 2. Non-conflict COMMIT PG error (ambiguous durability).
	srv.AddFault(queryFault{matchSubstr: "COMMIT", sqlState: "58030", message: "disk write error"})
	r2 := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",2]],"timeout_ms":2000}`, srv.Addr()))
	if r2.Status != "info" {
		t.Fatalf("ambiguous COMMIT error: got %q, want info (%+v)", r2.Status, r2)
	}
	if string(r2.Mops) != `[["r","k0",null],["append","k0",2]]` {
		t.Fatalf("ambiguous COMMIT info mops = %s", r2.Mops)
	}

	// 3. Query timeout exceeding timeout_ms.
	srv.AddFault(queryFault{matchSubstr: "SELECT v", delay: 300 * time.Millisecond})
	r3 := w.call(t, fmt.Sprintf(`{"id":3,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",3]],"timeout_ms":100}`, srv.Addr()))
	if r3.Status != "info" {
		t.Fatalf("timeout: got %q, want info (%+v)", r3.Status, r3)
	}
	if string(r3.Mops) != `[["r","k0",null],["append","k0",3]]` {
		t.Fatalf("timeout info mops = %s", r3.Mops)
	}

	// 4. Recovery: next transaction succeeds cleanly after reconnecting.
	r4 := w.call(t, fmt.Sprintf(`{"id":4,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",4]],"timeout_ms":2000}`, srv.Addr()))
	if r4.Status != "ok" {
		t.Fatalf("recovery txn failed: %+v", r4)
	}
	if string(r4.Mops) != `[["r","k0",[]],["append","k0",4]]` {
		t.Fatalf("recovery txn mops = %s", r4.Mops)
	}

	conns, _ := srv.SnapshotLogs()
	if conns < 4 {
		t.Fatalf("expected reconnects after each ambiguous error (>= 4 conns), got %d", conns)
	}
}

func TestCleanExitOnShutdownEOFAndSIGTERM(t *testing.T) {
	srv := newMockPGServer(t, authOk, "postgres", "", "postgres")

	t.Run("shutdown_op", func(t *testing.T) {
		bin := getWorkerBin(t)
		cmd := exec.Command(bin, "-dialect", "postgres")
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
		cmd := exec.Command(bin, "-dialect", "postgres")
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
		cmd := exec.Command(bin, "-dialect", "postgres")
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
		// Complete init so signal handler is installed before sending SIGTERM.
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
		"scenario_rr_control.yaml",
		"scenario_serializable_pass.yaml",
		"scenario_immudb.yaml",
		"scenario_immudb_empty_key.yaml",
		"scenario_immudb_range_read.yaml",
		"scenario_pg_faults.yaml",
		"scenario_immudb_faults.yaml",
		"scenario_pg_crashfs.yaml",
		"scenario_immudb_crashfs.yaml",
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

	// Negative control: ensure unknown YAML keys are actually rejected by LoadYAMLTarget.
	t.Run("invalid_yaml_rejected", func(t *testing.T) {
		badPath := filepath.Join(binDir, "bad.yaml")
		badYAML := "name: bad\ntopology:\n  nodes: 1\n  crash_fs: true\n  start: [/bin/true]\nnemesis:\n  duration: 5s\n  interval: 2s\n  actions:\n    - type: power_cut\n      target: \"0\"\n      drop_unsynced: true\n"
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

func TestWorkerResilienceUnderKillAndPauseSimulation(t *testing.T) {
	t.Run("kill_node_abrupt_drop_and_restart_reconnect", func(t *testing.T) {
		srv := newMockPGServer(t, authOk, "postgres", "", "postgres")
		addr := srv.Addr()
		w := startWorkerProc(t, "-dialect", "postgres", "-isolation", "SERIALIZABLE")

		initResp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, addr))
		if initResp.Status != "ok" || initResp.Protocol != 1 {
			t.Fatalf("init failed: %+v", initResp)
		}

		// Abruptly terminate socket mid-INSERT (simulating SIGKILL of postgres/immudb)
		// and stop the listener so immediate reconnect hits connection refused.
		srv.AddFault(queryFault{matchSubstr: "INSERT INTO list_state", dropConn: true})
		r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",1]],"timeout_ms":1000}`, addr))
		if r1.Status != "info" {
			t.Fatalf("mid-txn SIGKILL drop: got %q, want info (%+v)", r1.Status, r1)
		}
		if string(r1.Mops) != `[["r","k0",null],["append","k0",1]]` {
			t.Fatalf("mid-txn SIGKILL drop must return null reads, got %s", r1.Mops)
		}

		// Close server completely to simulate outage window before restart.
		srv.Close()
		rDown := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",2]],"timeout_ms":400}`, addr))
		if rDown.Status != "info" {
			t.Fatalf("during outage: got %q, want info (%+v)", rDown.Status, rDown)
		}
		if string(rDown.Mops) != `[["r","k0",null],["append","k0",2]]` {
			t.Fatalf("during outage must return null reads, got %s", rDown.Mops)
		}

		// Restart a fresh mock PG server on the exact same address.
		ln, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("re-listen on %s: %v", addr, err)
		}
		restarted := &mockPGServer{
			ln:       ln,
			authMode: authOk,
			wantUser: "postgres",
			wantDB:   "postgres",
			store:    make(map[int64][]int64),
		}
		restarted.wg.Add(1)
		go restarted.acceptLoop()
		t.Cleanup(func() { restarted.Close() })

		// Next txn must automatically reconnect and succeed on the restarted server.
		r3 := w.call(t, fmt.Sprintf(`{"id":3,"op":"txn","target":%q,"mops":[["r","k0",null],["append","k0",3]],"timeout_ms":2000}`, addr))
		if r3.Status != "ok" {
			t.Fatalf("post-restart txn failed: %+v", r3)
		}
		if string(r3.Mops) != `[["r","k0",[]],["append","k0",3]]` {
			t.Fatalf("post-restart mops = %s", r3.Mops)
		}
	})

	t.Run("pause_node_stall_timeout_headroom_and_recovery", func(t *testing.T) {
		srv := newMockPGServer(t, authOk, "postgres", "", "postgres")
		w := startWorkerProc(t, "-dialect", "postgres", "-isolation", "SERIALIZABLE")

		initResp := w.call(t, fmt.Sprintf(`{"id":0,"op":"init","worker_id":0,"addrs":[%q]}`, srv.Addr()))
		if initResp.Status != "ok" {
			t.Fatalf("init failed: %+v", initResp)
		}

		// Simulate SIGSTOP stall longer than timeout_ms; worker must return "info"
		// with null reads before timeout_ms elapses, then recover on next txn.
		srv.AddFault(queryFault{matchSubstr: "SELECT v", delay: 500 * time.Millisecond})
		start := time.Now()
		r1 := w.call(t, fmt.Sprintf(`{"id":1,"op":"txn","target":%q,"mops":[["r","k1",null],["append","k1",10]],"timeout_ms":200}`, srv.Addr()))
		elapsed := time.Since(start)
		if r1.Status != "info" {
			t.Fatalf("stalled txn: got %q, want info (%+v)", r1.Status, r1)
		}
		if string(r1.Mops) != `[["r","k1",null],["append","k1",10]]` {
			t.Fatalf("stalled txn must return null reads, got %s", r1.Mops)
		}
		if elapsed > 350*time.Millisecond {
			t.Fatalf("stalled txn took %v; expected timely timeout before host deadline", elapsed)
		}

		// Once stall clears (SIGCONT), next txn reconnects cleanly and commits.
		r2 := w.call(t, fmt.Sprintf(`{"id":2,"op":"txn","target":%q,"mops":[["r","k1",null],["append","k1",11]],"timeout_ms":2000}`, srv.Addr()))
		if r2.Status != "ok" {
			t.Fatalf("post-pause recovery txn failed: %+v", r2)
		}
		if string(r2.Mops) != `[["r","k1",[]],["append","k1",11]]` {
			t.Fatalf("post-pause mops = %s", r2.Mops)
		}
	})
}

func TestRangeProbeEmitsBetweenInsideTxn(t *testing.T) {
	srv := newMockPGServer(t, authCleartext, "immudb", "immudb", "defaultdb")
	w := startWorkerProc(t,
		"-dialect", "immudb",
		"-port", strconv.Itoa(srv.Port()),
		"-isolation", "SERIALIZABLE",
		"-range-probe",
	)

	initResp := w.call(t, `{"id":0,"op":"init","worker_id":0,"addrs":["127.0.0.1:5432"]}`)
	if initResp.Status != "ok" || initResp.Protocol != 1 {
		t.Fatalf("init failed: %+v", initResp)
	}

	r1 := w.call(t, `{"id":1,"op":"txn","mops":[["r","k0",null],["append","k0",7],["r","k2",null]],"timeout_ms":2000}`)
	if r1.Status != "ok" {
		t.Fatalf("range-probe txn failed: %+v", r1)
	}
	if string(r1.Mops) != `[["r","k0",[]],["append","k0",7],["r","k2",[]]]` {
		t.Fatalf("range-probe mops = %s", r1.Mops)
	}

	// Range probe conflict aborts cleanly without retry.
	srv.AddFault(queryFault{matchSubstr: "SELECT COUNT(*) FROM list_state WHERE k BETWEEN", sqlState: "40001", message: "tx read conflict"})
	r2 := w.call(t, `{"id":2,"op":"txn","mops":[["r","k1",null],["append","k1",9]],"timeout_ms":2000}`)
	if r2.Status != "fail" {
		t.Fatalf("range-probe conflict: got %q, want fail (%+v)", r2.Status, r2)
	}

	conns, logs := srv.SnapshotLogs()
	if conns != 1 {
		t.Fatalf("expected 1 persistent connection, got %d", conns)
	}
	var sqls []string
	for _, l := range logs {
		sqls = append(sqls, l.sql)
	}
	wantSeq := []string{
		"BEGIN TRANSACTION",
		"SELECT COUNT(*) FROM list_state WHERE k BETWEEN -1 AND 1",
		"SELECT vals FROM list_state WHERE k = 0",
		"SELECT vals FROM list_state WHERE k = 0",
		"INSERT INTO list_state (k, vals) VALUES (0, '7')",
		"SELECT COUNT(*) FROM list_state WHERE k BETWEEN 1 AND 3",
		"SELECT vals FROM list_state WHERE k = 2",
		"COMMIT",
		"BEGIN TRANSACTION",
		"SELECT COUNT(*) FROM list_state WHERE k BETWEEN 0 AND 2",
		"ROLLBACK",
	}
	// Skip the leading CREATE TABLE DDL entry.
	gotTxnSQL := sqls[1:]
	if len(gotTxnSQL) != len(wantSeq) {
		t.Fatalf("txn SQL count = %d, want %d:\n got: %v\nwant: %v", len(gotTxnSQL), len(wantSeq), gotTxnSQL, wantSeq)
	}
	for i := range wantSeq {
		if gotTxnSQL[i] != wantSeq[i] {
			t.Fatalf("txn SQL[%d] = %q, want %q", i, gotTxnSQL[i], wantSeq[i])
		}
	}

	// Range probe timeout returns "info" with null reads, reconnects, and recovers on next txn.
	srv.AddFault(queryFault{matchSubstr: "SELECT COUNT(*) FROM list_state WHERE k BETWEEN", delay: 400 * time.Millisecond})
	r3 := w.call(t, `{"id":3,"op":"txn","mops":[["r","k2",null],["append","k2",12]],"timeout_ms":150}`)
	if r3.Status != "info" {
		t.Fatalf("range-probe timeout: got %q, want info (%+v)", r3.Status, r3)
	}
	if string(r3.Mops) != `[["r","k2",null],["append","k2",12]]` {
		t.Fatalf("range-probe timeout must keep null reads, got %s", r3.Mops)
	}

	r4 := w.call(t, `{"id":4,"op":"txn","mops":[["r","k0",null],["append","k0",13]],"timeout_ms":2000}`)
	if r4.Status != "ok" {
		t.Fatalf("post-timeout range-probe recovery txn failed: %+v", r4)
	}
	if string(r4.Mops) != `[["r","k0",[7]],["append","k0",13]]` {
		t.Fatalf("post-timeout range-probe recovery mops = %s", r4.Mops)
	}
}

func TestAckLogAndVerifyAcksDurability(t *testing.T) {
	srv := newMockPGServer(t, authCleartext, "immudb", "immudb", "defaultdb")
	ackPath := filepath.Join(t.TempDir(), "acked_appends.txt")
	bin := getWorkerBin(t)

	// Missing ack log without -allow-empty-acks must fail (no vacuous pass).
	failEmpty := exec.Command(bin, "-dialect", "immudb", "-port", strconv.Itoa(srv.Port()), "-verify-acks", ackPath)
	if out, err := failEmpty.CombinedOutput(); err == nil {
		t.Fatalf("expected missing ack log failure, got success: %s", out)
	}

	w := startWorkerProc(t,
		"-dialect", "immudb",
		"-port", strconv.Itoa(srv.Port()),
		"-ack-log", ackPath,
	)
	if resp := w.call(t, `{"id":0,"op":"init","worker_id":0}`); resp.Status != "ok" {
		t.Fatalf("init failed: %+v", resp)
	}
	if resp := w.call(t, `{"id":1,"op":"txn","mops":[["r","k0",null],["append","k0",11],["append","k1",22]],"timeout_ms":2000}`); resp.Status != "ok" {
		t.Fatalf("txn failed: %+v", resp)
	}

	// Verify all acknowledged appends are present.
	okCmd := exec.Command(bin, "-dialect", "immudb", "-port", strconv.Itoa(srv.Port()), "-verify-acks", ackPath)
	out, err := okCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("verify-acks failed when all writes present: %v\n%s", err, out)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(out)), "OK acks=2 keys=2 sha256=") {
		t.Fatalf("unexpected verify-acks digest: %q", string(out))
	}

	// Simulate a lost write (e.g. unsynced drop on power_cut) and verify non-zero exit.
	srv.mu.Lock()
	delete(srv.store, 1)
	srv.mu.Unlock()
	lostCmd := exec.Command(bin, "-dialect", "immudb", "-port", strconv.Itoa(srv.Port()), "-verify-acks", ackPath)
	lostOut, err := lostCmd.CombinedOutput()
	if err == nil {
		t.Fatalf("verify-acks passed despite lost append: %s", lostOut)
	}
	if !strings.Contains(string(lostOut), "lost 1 acknowledged append") || !strings.Contains(string(lostOut), "(k=1,v=22)") {
		t.Fatalf("unexpected lost-write stderr: %s", lostOut)
	}
}

func TestInitSchemaCreatesListState(t *testing.T) {
	srv := newMockPGServer(t, authCleartext, "immudb", "immudb", "defaultdb")
	bin := getWorkerBin(t)
	cmd := exec.Command(bin,
		"-dialect", "immudb",
		"-host", "127.0.0.1",
		"-port", strconv.Itoa(srv.Port()),
		"-dial-timeout", "2s",
		"-init-schema",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("init-schema failed: %v\n%s", err, out)
	}
	_, logs := srv.SnapshotLogs()
	var sqls []string
	for _, l := range logs {
		sqls = append(sqls, l.sql)
	}
	joined := strings.Join(sqls, "\n")
	want := "CREATE TABLE IF NOT EXISTS list_state (k INTEGER NOT NULL, vals VARCHAR(65535) NOT NULL, PRIMARY KEY (k))"
	if !strings.Contains(joined, want) {
		t.Fatalf("init-schema did not create list_state; SQL:\n%s", joined)
	}
}

func TestImmudbCrashfsRunCommandOmitsUnexpandedTemplates(t *testing.T) {
	raw, err := os.ReadFile("scenario_immudb_crashfs.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cmd := runCommandArgv(string(raw), "verify_durability_mid_run")
	if len(cmd) == 0 {
		t.Fatal("scenario_immudb_crashfs.yaml: missing verify_durability_mid_run cmd")
	}
	joined := strings.Join(cmd, " ")
	if strings.Contains(joined, "${dir}") || strings.Contains(joined, "${client_port}") {
		t.Fatalf("run_command cmd still contains unexpanded templates: %v", cmd)
	}
	if !strings.Contains(joined, "-allow-empty-acks") {
		t.Fatalf("mid-run probe must pass -allow-empty-acks, got %v", cmd)
	}

	script := exec.Command("/bin/sh", "scripts/verify-immudb-acks.sh", "5432", "${dir}/acked_appends.txt", "examples/postgres/bin/pgworker")
	out, err := script.CombinedOutput()
	if err == nil {
		t.Fatalf("expected unexpanded placeholder rejection, got success: %s", out)
	}
	if !strings.Contains(string(out), "unexpanded placeholder") {
		t.Fatalf("unexpected placeholder error: %s", out)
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
