package main

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

const (
	mysqlMaxPacketLen    = 0xFFFFFF
	mysqlMaxMessageBytes = 64 << 20
	mysqlCharsetUTF8MB4  = 45

	mysqlComQuit  = 0x01
	mysqlComQuery = 0x03

	mysqlClientLongPassword     uint32 = 1 << 0
	mysqlClientFoundRows        uint32 = 1 << 1
	mysqlClientLongFlag         uint32 = 1 << 2
	mysqlClientConnectWithDB    uint32 = 1 << 3
	mysqlClientProtocol41       uint32 = 1 << 9
	mysqlClientTransactions     uint32 = 1 << 13
	mysqlClientSecureConnection uint32 = 1 << 15
	mysqlClientPluginAuth       uint32 = 1 << 19
	mysqlClientDeprecateEOF     uint32 = 1 << 24

	mysqlAuthNativePassword = "mysql_native_password"
	mysqlAuthClearPassword  = "mysql_clear_password"
)

// MySQLError represents a MySQL ERR_Packet (0xFF).
type MySQLError struct {
	Code     uint16
	SQLState string
	Message  string
}

func (e *MySQLError) Error() string {
	if e == nil {
		return ""
	}
	if e.SQLState != "" {
		return fmt.Sprintf("ERROR %d (%s): %s", e.Code, e.SQLState, e.Message)
	}
	return fmt.Sprintf("ERROR %d: %s", e.Code, e.Message)
}

func asMySQLError(err error) (*MySQLError, bool) {
	var mErr *MySQLError
	if errors.As(err, &mErr) {
		return mErr, true
	}
	return nil, false
}

// isConflictError reports whether err is a definitive serialization, deadlock,
// lock-wait, or Dolt commit-time cell merge conflict that must be rolled back
// and returned as "fail" without retry.
func isConflictError(err error) bool {
	mErr, ok := asMySQLError(err)
	if !ok {
		return false
	}
	switch mErr.Code {
	case 1213, 1205: // ER_LOCK_DEADLOCK, ER_LOCK_WAIT_TIMEOUT
		return true
	}
	if mErr.SQLState == "40001" {
		return true
	}
	low := strings.ToLower(mErr.Message)
	if strings.Contains(low, "deadlock") ||
		strings.Contains(low, "serialization") ||
		strings.Contains(low, "conflict") {
		return true
	}
	if mErr.Code == 1105 && strings.Contains(low, "lock") {
		return true
	}
	return false
}

// isUnknownDatabaseError reports MySQL error 1049 (ER_BAD_DB_ERROR) or Dolt's
// equivalent "database not found" error during handshake.
func isUnknownDatabaseError(err error) bool {
	if err == nil {
		return false
	}
	mErr, ok := asMySQLError(err)
	if ok {
		if mErr.Code == 1049 {
			return true
		}
		low := strings.ToLower(mErr.Message)
		return strings.Contains(low, "unknown database") || strings.Contains(low, "database not found")
	}
	low := strings.ToLower(err.Error())
	return strings.Contains(low, "unknown database") || strings.Contains(low, "database not found")
}

// isMissingTableError reports MySQL error 1146 (ER_NO_SUCH_TABLE) or a
// "table ... doesn't exist" / "does not exist" message.
func isMissingTableError(err error) bool {
	if err == nil {
		return false
	}
	mErr, ok := asMySQLError(err)
	msg := err.Error()
	if ok {
		if mErr.Code == 1146 {
			return true
		}
		msg = mErr.Message
	}
	low := strings.ToLower(msg)
	return strings.Contains(low, "doesn't exist") || strings.Contains(low, "does not exist")
}

func isMissingAcknowledgedSchema(err error) bool {
	return isUnknownDatabaseError(err) || isMissingTableError(err)
}

// isConcurrentDDLError reports benign races when multiple workers execute
// CREATE DATABASE IF NOT EXISTS / CREATE TABLE IF NOT EXISTS simultaneously.
func isConcurrentDDLError(err error) bool {
	mErr, ok := asMySQLError(err)
	if !ok {
		return false
	}
	switch mErr.Code {
	case 1007, 1050, 1061: // ER_DB_CREATE_EXISTS, ER_TABLE_EXISTS_ERROR, ER_DUP_KEYNAME
		return true
	}
	low := strings.ToLower(mErr.Message)
	return strings.Contains(low, "already exists")
}

// QueryResult holds the parsed result of a COM_QUERY command.
type QueryResult struct {
	AffectedRows uint64
	LastInsertID uint64
	StatusFlags  uint16
	Columns      []string
	Rows         [][]string
	Nulls        [][]bool
}

// MySQLConn is one persistent MySQL v10 TCP connection.
type MySQLConn struct {
	conn          net.Conn
	r             *bufio.Reader
	w             *bufio.Writer
	serverVersion string
	connectionID  uint32
	serverCaps    uint32
}

// mysqlNativePassword computes the mysql_native_password auth token:
// SHA1(password) XOR SHA1(scramble20 || SHA1(SHA1(password))).
// Returns an empty slice when password is empty.
func mysqlNativePassword(password string, scramble []byte) []byte {
	if password == "" {
		return nil
	}
	s := scramble
	if len(s) > 20 {
		s = s[:20]
	}
	stage1 := sha1.Sum([]byte(password))
	stage2 := sha1.Sum(stage1[:])

	h := sha1.New()
	h.Write(s)
	h.Write(stage2[:])
	stage3 := h.Sum(nil)

	out := make([]byte, len(stage1))
	for i := range stage1 {
		out[i] = stage1[i] ^ stage3[i]
	}
	return out
}

// DialMySQL connects to a MySQL/Dolt v10 server and completes handshake + auth.
func DialMySQL(addr, user, password, database string, dialTimeout time.Duration) (*MySQLConn, error) {
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	deadline := time.Now().Add(dialTimeout)
	rawConn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, fmt.Errorf("mysql dial %s: %w", addr, err)
	}
	if tcp, ok := rawConn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	c := &MySQLConn{
		conn: rawConn,
		r:    bufio.NewReaderSize(rawConn, 32*1024),
		w:    bufio.NewWriterSize(rawConn, 32*1024),
	}
	if err := c.conn.SetDeadline(deadline); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	if err := c.handshake(user, password, database); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	_ = c.conn.SetDeadline(time.Time{})
	return c, nil
}

type handshakeV10 struct {
	serverVersion string
	connectionID  uint32
	scramble      []byte
	serverCaps    uint32
	authPlugin    string
}

func parseHandshakeV10(pkt []byte) (handshakeV10, error) {
	if len(pkt) == 0 {
		return handshakeV10{}, errors.New("mysql handshake: empty packet")
	}
	if pkt[0] == 0xFF {
		return handshakeV10{}, parseERRPacket(pkt)
	}
	if pkt[0] != 0x0a {
		return handshakeV10{}, fmt.Errorf("mysql handshake: unsupported protocol version %d", pkt[0])
	}
	off := 1
	end := bytes.IndexByte(pkt[off:], 0)
	if end < 0 {
		return handshakeV10{}, errors.New("mysql handshake: unterminated server version")
	}
	hs := handshakeV10{
		serverVersion: string(pkt[off : off+end]),
	}
	off += end + 1

	// connection_id (4) + auth_plugin_data_part_1 (8) + filler (1) + capability_flags_1 (2) = 15 bytes
	if off+15 > len(pkt) {
		return handshakeV10{}, errors.New("mysql handshake: truncated header")
	}
	hs.connectionID = binary.LittleEndian.Uint32(pkt[off : off+4])
	off += 4

	var scramble bytes.Buffer
	scramble.Write(pkt[off : off+8])
	off += 8

	off++ // filler 0x00

	capsLow := uint32(binary.LittleEndian.Uint16(pkt[off : off+2]))
	off += 2
	hs.serverCaps = capsLow

	if off < len(pkt) {
		// character_set (1) + status_flags (2) + capability_flags_2 (2) + auth_plugin_data_len (1) + reserved (10) = 16 bytes
		if off+16 > len(pkt) {
			return handshakeV10{}, errors.New("mysql handshake: truncated extended header")
		}
		off += 1 // charset
		off += 2 // status flags
		capsHigh := uint32(binary.LittleEndian.Uint16(pkt[off : off+2]))
		off += 2
		hs.serverCaps |= capsHigh << 16

		authDataLen := int(pkt[off])
		off++
		off += 10 // reserved

		if hs.serverCaps&mysqlClientSecureConnection != 0 {
			part2Len := 13
			if authDataLen > 8 && authDataLen-8 > part2Len {
				part2Len = authDataLen - 8
			}
			if off+part2Len > len(pkt) {
				part2Len = len(pkt) - off
			}
			part2 := pkt[off : off+part2Len]
			off += part2Len
			part2 = bytes.TrimRight(part2, "\x00")
			scramble.Write(part2)
		}
		if hs.serverCaps&mysqlClientPluginAuth != 0 && off < len(pkt) {
			pEnd := bytes.IndexByte(pkt[off:], 0)
			if pEnd < 0 {
				hs.authPlugin = string(pkt[off:])
			} else {
				hs.authPlugin = string(pkt[off : off+pEnd])
			}
		}
	}
	hs.scramble = scramble.Bytes()
	return hs, nil
}

func buildHandshakeResponse41(user, password, database string, serverCaps uint32, scramble []byte) []byte {
	clientCaps := mysqlClientLongPassword |
		mysqlClientProtocol41 |
		mysqlClientTransactions |
		mysqlClientSecureConnection |
		mysqlClientPluginAuth
	if database != "" && (serverCaps&mysqlClientConnectWithDB != 0) {
		clientCaps |= mysqlClientConnectWithDB
	}

	authResp := mysqlNativePassword(password, scramble)

	var buf bytes.Buffer
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], clientCaps)
	buf.Write(u32[:])
	binary.LittleEndian.PutUint32(u32[:], 16<<20) // max_packet_size
	buf.Write(u32[:])
	buf.WriteByte(mysqlCharsetUTF8MB4)
	buf.Write(make([]byte, 23)) // reserved

	buf.WriteString(user)
	buf.WriteByte(0)

	buf.WriteByte(byte(len(authResp)))
	buf.Write(authResp)

	if clientCaps&mysqlClientConnectWithDB != 0 {
		buf.WriteString(database)
		buf.WriteByte(0)
	}
	if clientCaps&mysqlClientPluginAuth != 0 {
		buf.WriteString(mysqlAuthNativePassword)
		buf.WriteByte(0)
	}
	return buf.Bytes()
}

func (c *MySQLConn) handshake(user, password, database string) error {
	pkt, seq, err := c.readPacket()
	if err != nil {
		return fmt.Errorf("mysql handshake read: %w", err)
	}
	hs, err := parseHandshakeV10(pkt)
	if err != nil {
		return err
	}
	c.serverVersion = hs.serverVersion
	c.connectionID = hs.connectionID
	c.serverCaps = hs.serverCaps

	resp := buildHandshakeResponse41(user, password, database, hs.serverCaps, hs.scramble)
	nextSeq := seq + 1
	if err := c.writePacket(nextSeq, resp); err != nil {
		return fmt.Errorf("mysql handshake write: %w", err)
	}

	for {
		reply, rseq, err := c.readPacket()
		if err != nil {
			return fmt.Errorf("mysql auth reply: %w", err)
		}
		if len(reply) == 0 {
			return errors.New("mysql auth: empty reply packet")
		}
		switch reply[0] {
		case 0x00: // OK_Packet
			return nil
		case 0xFF: // ERR_Packet
			return parseERRPacket(reply)
		case 0xFE: // AuthSwitchRequest
			plugin, data := parseAuthSwitchRequest(reply[1:])
			var switchResp []byte
			switch plugin {
			case "", mysqlAuthNativePassword:
				switchResp = mysqlNativePassword(password, data)
			case mysqlAuthClearPassword:
				switchResp = append([]byte(password), 0)
			default:
				return fmt.Errorf("mysql auth: unsupported auth switch plugin %q", plugin)
			}
			if err := c.writePacket(rseq+1, switchResp); err != nil {
				return fmt.Errorf("mysql auth switch write: %w", err)
			}
		default:
			return fmt.Errorf("mysql auth: unexpected reply byte 0x%02x", reply[0])
		}
	}
}

func parseAuthSwitchRequest(b []byte) (plugin string, data []byte) {
	if len(b) == 0 {
		return "", nil
	}
	idx := bytes.IndexByte(b, 0)
	if idx < 0 {
		return string(b), nil
	}
	plugin = string(b[:idx])
	if idx+1 < len(b) {
		data = bytes.TrimRight(b[idx+1:], "\x00")
	}
	return plugin, data
}

func (c *MySQLConn) readPacket() ([]byte, byte, error) {
	var total bytes.Buffer
	var lastSeq byte
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
			return nil, 0, err
		}
		n := int(uint32(hdr[0]) | uint32(hdr[1])<<8 | uint32(hdr[2])<<16)
		lastSeq = hdr[3]
		if total.Len()+n > mysqlMaxMessageBytes {
			return nil, 0, fmt.Errorf("mysql wire: packet exceeds %d bytes", mysqlMaxMessageBytes)
		}
		if n > 0 {
			chunk := make([]byte, n)
			if _, err := io.ReadFull(c.r, chunk); err != nil {
				return nil, 0, err
			}
			total.Write(chunk)
		}
		if n < mysqlMaxPacketLen {
			return total.Bytes(), lastSeq, nil
		}
	}
}

func (c *MySQLConn) writePacket(seq byte, payload []byte) error {
	for {
		chunkLen := len(payload)
		if chunkLen > mysqlMaxPacketLen {
			chunkLen = mysqlMaxPacketLen
		}
		var hdr [4]byte
		hdr[0] = byte(chunkLen)
		hdr[1] = byte(chunkLen >> 8)
		hdr[2] = byte(chunkLen >> 16)
		hdr[3] = seq
		if _, err := c.w.Write(hdr[:]); err != nil {
			return err
		}
		if chunkLen > 0 {
			if _, err := c.w.Write(payload[:chunkLen]); err != nil {
				return err
			}
		}
		payload = payload[chunkLen:]
		seq++
		if chunkLen < mysqlMaxPacketLen {
			break
		}
	}
	return c.w.Flush()
}

// Query executes one SQL statement via COM_QUERY (0x03) on this connection.
func (c *MySQLConn) Query(sql string, deadline time.Time) (QueryResult, error) {
	if err := c.conn.SetDeadline(deadline); err != nil {
		return QueryResult{}, err
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	req := make([]byte, 1+len(sql))
	req[0] = mysqlComQuery
	copy(req[1:], sql)
	if err := c.writePacket(0, req); err != nil {
		return QueryResult{}, err
	}

	pkt, _, err := c.readPacket()
	if err != nil {
		return QueryResult{}, err
	}
	if len(pkt) == 0 {
		return QueryResult{}, errors.New("mysql query: empty response packet")
	}
	switch pkt[0] {
	case 0x00:
		return parseOKPacket(pkt)
	case 0xFF:
		return QueryResult{}, parseERRPacket(pkt)
	case 0xFB:
		return QueryResult{}, errors.New("mysql query: LOCAL INFILE unsupported")
	}

	colCount, _, err := readLenEncInt(pkt)
	if err != nil {
		return QueryResult{}, fmt.Errorf("mysql query: column count: %w", err)
	}
	if colCount == 0 || colCount > 4096 {
		return QueryResult{}, fmt.Errorf("mysql query: invalid column count %d", colCount)
	}

	res := QueryResult{
		Columns: make([]string, 0, colCount),
	}
	for i := uint64(0); i < colCount; i++ {
		colPkt, _, err := c.readPacket()
		if err != nil {
			return QueryResult{}, err
		}
		if len(colPkt) > 0 && colPkt[0] == 0xFF {
			return QueryResult{}, parseERRPacket(colPkt)
		}
		res.Columns = append(res.Columns, parseColumnDefName(colPkt))
	}

	// Read EOF packet terminating ColumnDefinition41 list (CLIENT_DEPRECATE_EOF is not set).
	eofPkt, _, err := c.readPacket()
	if err != nil {
		return QueryResult{}, err
	}
	if len(eofPkt) > 0 && eofPkt[0] == 0xFF {
		return QueryResult{}, parseERRPacket(eofPkt)
	}
	if !isEOFPacket(eofPkt) {
		return QueryResult{}, fmt.Errorf("mysql query: expected EOF after columns, got 0x%02x (len=%d)", eofPkt[0], len(eofPkt))
	}

	for {
		rowPkt, _, err := c.readPacket()
		if err != nil {
			return QueryResult{}, err
		}
		if len(rowPkt) == 0 {
			return QueryResult{}, errors.New("mysql query: empty resultset row packet")
		}
		if rowPkt[0] == 0xFF {
			return QueryResult{}, parseERRPacket(rowPkt)
		}
		if isEOFPacket(rowPkt) {
			if len(rowPkt) >= 5 {
				res.StatusFlags = binary.LittleEndian.Uint16(rowPkt[3:5])
			}
			return res, nil
		}
		row, nulls, err := parseTextResultsetRow(rowPkt, int(colCount))
		if err != nil {
			return QueryResult{}, err
		}
		res.Rows = append(res.Rows, row)
		res.Nulls = append(res.Nulls, nulls)
	}
}

// Close sends a polite COM_QUIT (0x01) packet and closes the TCP socket.
func (c *MySQLConn) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
	_ = c.writePacket(0, []byte{mysqlComQuit})
	err := c.conn.Close()
	c.conn = nil
	return err
}

func isEOFPacket(pkt []byte) bool {
	return len(pkt) > 0 && pkt[0] == 0xFE && len(pkt) < 9
}

func parseOKPacket(pkt []byte) (QueryResult, error) {
	if len(pkt) < 3 {
		return QueryResult{}, errors.New("mysql wire: truncated OK packet")
	}
	off := 1
	affected, n, err := readLenEncInt(pkt[off:])
	if err != nil {
		return QueryResult{}, err
	}
	off += n
	lastID, n, err := readLenEncInt(pkt[off:])
	if err != nil {
		return QueryResult{}, err
	}
	off += n
	var status uint16
	if off+2 <= len(pkt) {
		status = binary.LittleEndian.Uint16(pkt[off : off+2])
	}
	return QueryResult{
		AffectedRows: affected,
		LastInsertID: lastID,
		StatusFlags:  status,
	}, nil
}

func parseERRPacket(pkt []byte) *MySQLError {
	mErr := &MySQLError{}
	if len(pkt) < 3 {
		mErr.Message = "truncated ERR packet"
		return mErr
	}
	mErr.Code = binary.LittleEndian.Uint16(pkt[1:3])
	if len(pkt) >= 9 && pkt[3] == '#' {
		mErr.SQLState = string(pkt[4:9])
		mErr.Message = string(pkt[9:])
	} else if len(pkt) > 3 {
		mErr.Message = string(pkt[3:])
	}
	return mErr
}

func parseColumnDefName(pkt []byte) string {
	// ColumnDefinition41 fields: catalog, schema, table, org_table, name, org_name (all lenenc strings).
	off := 0
	for field := 0; field < 5; field++ {
		if off >= len(pkt) {
			return ""
		}
		l, n, err := readLenEncInt(pkt[off:])
		if err != nil {
			return ""
		}
		off += n
		if off+int(l) > len(pkt) {
			return ""
		}
		if field == 4 {
			return string(pkt[off : off+int(l)])
		}
		off += int(l)
	}
	return ""
}

func parseTextResultsetRow(pkt []byte, colCount int) ([]string, []bool, error) {
	row := make([]string, colCount)
	nulls := make([]bool, colCount)
	off := 0
	for i := 0; i < colCount; i++ {
		if off >= len(pkt) {
			return nil, nil, fmt.Errorf("mysql row: truncated at col %d", i)
		}
		if pkt[off] == 0xFB {
			nulls[i] = true
			off++
			continue
		}
		l, n, err := readLenEncInt(pkt[off:])
		if err != nil {
			return nil, nil, fmt.Errorf("mysql row col %d len: %w", i, err)
		}
		off += n
		if off+int(l) > len(pkt) {
			return nil, nil, fmt.Errorf("mysql row col %d value truncated", i)
		}
		row[i] = string(pkt[off : off+int(l)])
		off += int(l)
	}
	return row, nulls, nil
}

func readLenEncInt(b []byte) (uint64, int, error) {
	if len(b) == 0 {
		return 0, 0, errors.New("empty length-encoded integer")
	}
	switch b[0] {
	case 0xFC:
		if len(b) < 3 {
			return 0, 0, errors.New("truncated 2-byte lenenc int")
		}
		return uint64(binary.LittleEndian.Uint16(b[1:3])), 3, nil
	case 0xFD:
		if len(b) < 4 {
			return 0, 0, errors.New("truncated 3-byte lenenc int")
		}
		return uint64(b[1]) | uint64(b[2])<<8 | uint64(b[3])<<16, 4, nil
	case 0xFE:
		if len(b) < 9 {
			return 0, 0, errors.New("truncated 8-byte lenenc int")
		}
		return binary.LittleEndian.Uint64(b[1:9]), 9, nil
	default:
		return uint64(b[0]), 1, nil
	}
}
