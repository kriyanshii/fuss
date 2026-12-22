package main

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

const (
	pgProtocolV3     = 196608 // (3 << 16) | 0
	pgMaxMessageSize = 64 << 20

	pgAuthOk                = 0
	pgAuthCleartextPassword = 3
	pgAuthMD5Password       = 5
	pgAuthSASL              = 10
	pgAuthSASLContinue      = 11
	pgAuthSASLFinal         = 12
)

// PGError represents a PostgreSQL ErrorResponse ('E') frame.
type PGError struct {
	Severity string
	Code     string
	Message  string
	Detail   string
}

func (e *PGError) Error() string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		if e.Detail != "" {
			return fmt.Sprintf("SQLSTATE %s: %s (%s)", e.Code, e.Message, e.Detail)
		}
		return fmt.Sprintf("SQLSTATE %s: %s", e.Code, e.Message)
	}
	if e.Detail != "" {
		return fmt.Sprintf("%s (%s)", e.Message, e.Detail)
	}
	return e.Message
}

func asPGError(err error) (*PGError, bool) {
	var pgErr *PGError
	if errors.As(err, &pgErr) {
		return pgErr, true
	}
	return nil, false
}

// isConflictError reports whether err is a definitive serialization or
// deadlock abort that must be rolled back and returned as "fail" without retry.
func isConflictError(err error) bool {
	pgErr, ok := asPGError(err)
	if !ok {
		return false
	}
	switch pgErr.Code {
	case "40001", "40P01":
		return true
	}
	combined := strings.ToLower(pgErr.Message + " " + pgErr.Detail)
	return strings.Contains(combined, "serialization") ||
		strings.Contains(combined, "conflict") ||
		strings.Contains(combined, "could not serialize")
}

// isConcurrentDDLError reports a benign race when multiple workers execute
// CREATE TABLE IF NOT EXISTS / CREATE INDEX IF NOT EXISTS concurrently.
func isConcurrentDDLError(err error) bool {
	pgErr, ok := asPGError(err)
	if !ok {
		return false
	}
	switch pgErr.Code {
	case "23505", "42P07", "42710":
		return true
	}
	low := strings.ToLower(pgErr.Message)
	return strings.Contains(low, "already exists") || strings.Contains(low, "duplicate key")
}

// QueryResult holds the rows and command tag from one Simple Query ('Q').
type QueryResult struct {
	Rows     [][]string
	Tag      string
	TxStatus byte
}

// PGConn is one persistent PostgreSQL v3 TCP connection.
type PGConn struct {
	conn       net.Conn
	r          *bufio.Reader
	w          *bufio.Writer
	txStatus   byte
	backendPID int32
	backendKey int32
}

// DialPG connects to a PostgreSQL v3 server and completes startup and auth.
func DialPG(addr, user, password, database string, dialTimeout time.Duration) (*PGConn, error) {
	if dialTimeout <= 0 {
		dialTimeout = 5 * time.Second
	}
	deadline := time.Now().Add(dialTimeout)
	rawConn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, fmt.Errorf("pg dial %s: %w", addr, err)
	}
	if tcp, ok := rawConn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	c := &PGConn{
		conn:     rawConn,
		r:        bufio.NewReaderSize(rawConn, 32*1024),
		w:        bufio.NewWriterSize(rawConn, 32*1024),
		txStatus: 'I',
	}
	if err := c.conn.SetDeadline(deadline); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	if err := c.startup(user, password, database); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	_ = c.conn.SetDeadline(time.Time{})
	return c, nil
}

func (c *PGConn) startup(user, password, database string) error {
	var body bytes.Buffer
	var proto [4]byte
	binary.BigEndian.PutUint32(proto[:], pgProtocolV3)
	body.Write(proto[:])
	body.WriteString("user\x00")
	body.WriteString(user)
	body.WriteByte(0)
	if database != "" {
		body.WriteString("database\x00")
		body.WriteString(database)
		body.WriteByte(0)
	}
	body.WriteByte(0)

	var length [4]byte
	binary.BigEndian.PutUint32(length[:], uint32(4+body.Len()))
	if _, err := c.w.Write(length[:]); err != nil {
		return err
	}
	if _, err := c.w.Write(body.Bytes()); err != nil {
		return err
	}
	if err := c.w.Flush(); err != nil {
		return err
	}

	var scram *scramClient
	for {
		msgType, payload, err := c.readMessage()
		if err != nil {
			return fmt.Errorf("pg startup read: %w", err)
		}
		switch msgType {
		case 'R':
			if len(payload) < 4 {
				return errors.New("pg startup: truncated auth message")
			}
			authType := binary.BigEndian.Uint32(payload[:4])
			switch authType {
			case pgAuthOk:
				// Wait for ReadyForQuery ('Z').
			case pgAuthCleartextPassword:
				if err := c.writePasswordMessage(password); err != nil {
					return err
				}
			case pgAuthMD5Password:
				if len(payload) < 8 {
					return errors.New("pg startup: truncated md5 salt")
				}
				var salt [4]byte
				copy(salt[:], payload[4:8])
				if err := c.writePasswordMessage(md5Password(user, password, salt)); err != nil {
					return err
				}
			case pgAuthSASL:
				mechs := parseCStrings(payload[4:])
				supported := false
				for _, m := range mechs {
					if m == scramMechanismSHA256 {
						supported = true
						break
					}
				}
				if !supported {
					return fmt.Errorf("pg startup: unsupported SASL mechanisms %v", mechs)
				}
				scram, err = newSCRAMClient(password)
				if err != nil {
					return err
				}
				if err := c.writeSASLInitialResponse(scramMechanismSHA256, scram.clientFirstMessage()); err != nil {
					return err
				}
			case pgAuthSASLContinue:
				if scram == nil {
					return errors.New("pg startup: unexpected SASLContinue")
				}
				clientFinal, err := scram.processServerFirst(string(payload[4:]))
				if err != nil {
					return err
				}
				if err := c.writeSASLResponse(clientFinal); err != nil {
					return err
				}
			case pgAuthSASLFinal:
				if scram == nil {
					return errors.New("pg startup: unexpected SASLFinal")
				}
				if err := scram.verifyServerFinal(string(payload[4:])); err != nil {
					return err
				}
			default:
				return fmt.Errorf("pg startup: unsupported auth method %d", authType)
			}
		case 'S', 'N', 'A':
			// ParameterStatus, NoticeResponse, NotificationResponse: ignore.
		case 'K':
			if len(payload) >= 8 {
				c.backendPID = int32(binary.BigEndian.Uint32(payload[0:4]))
				c.backendKey = int32(binary.BigEndian.Uint32(payload[4:8]))
			}
		case 'Z':
			if len(payload) >= 1 {
				c.txStatus = payload[0]
			}
			return nil
		case 'E':
			return parseErrorResponse(payload)
		default:
			return fmt.Errorf("pg startup: unexpected backend message %q", msgType)
		}
	}
}

func (c *PGConn) writeMessage(msgType byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = msgType
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(payload)))
	if _, err := c.w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := c.w.Write(payload); err != nil {
			return err
		}
	}
	return c.w.Flush()
}

func (c *PGConn) writePasswordMessage(password string) error {
	payload := make([]byte, len(password)+1)
	copy(payload, password)
	return c.writeMessage('p', payload)
}

func (c *PGConn) writeSASLInitialResponse(mech, initial string) error {
	var buf bytes.Buffer
	buf.WriteString(mech)
	buf.WriteByte(0)
	var n [4]byte
	binary.BigEndian.PutUint32(n[:], uint32(len(initial)))
	buf.Write(n[:])
	buf.WriteString(initial)
	return c.writeMessage('p', buf.Bytes())
}

func (c *PGConn) writeSASLResponse(resp string) error {
	return c.writeMessage('p', []byte(resp))
}

func (c *PGConn) readMessage() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	msgType := hdr[0]
	msgLen := int(binary.BigEndian.Uint32(hdr[1:5]))
	if msgLen < 4 || msgLen > pgMaxMessageSize {
		return 0, nil, fmt.Errorf("pg wire: invalid message length %d for type %q", msgLen, msgType)
	}
	payloadLen := msgLen - 4
	if payloadLen == 0 {
		return msgType, nil, nil
	}
	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(c.r, payload); err != nil {
		return 0, nil, err
	}
	return msgType, payload, nil
}

// SimpleQuery executes one SQL query using PostgreSQL Simple Query ('Q') and
// drains all frames through ReadyForQuery ('Z') so the wire stays synchronized.
func (c *PGConn) SimpleQuery(sql string, deadline time.Time) (QueryResult, error) {
	if err := c.conn.SetDeadline(deadline); err != nil {
		return QueryResult{}, err
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	payload := make([]byte, len(sql)+1)
	copy(payload, sql)
	if err := c.writeMessage('Q', payload); err != nil {
		return QueryResult{}, err
	}

	var res QueryResult
	var firstPGErr *PGError
	for {
		msgType, body, err := c.readMessage()
		if err != nil {
			return QueryResult{}, err
		}
		switch msgType {
		case 'T':
			// RowDescription: columns parsed dynamically from DataRow.
		case 'D':
			row, err := parseDataRow(body)
			if err != nil {
				return QueryResult{}, err
			}
			res.Rows = append(res.Rows, row)
		case 'C':
			res.Tag = parseCString(body)
		case 'I':
			// EmptyQueryResponse
		case 'N', 'S', 'A':
			// NoticeResponse, ParameterStatus, NotificationResponse
		case 'E':
			if firstPGErr == nil {
				firstPGErr = parseErrorResponse(body)
			}
		case 'Z':
			if len(body) >= 1 {
				c.txStatus = body[0]
				res.TxStatus = body[0]
			}
			if firstPGErr != nil {
				return res, firstPGErr
			}
			return res, nil
		default:
			return QueryResult{}, fmt.Errorf("pg wire: unexpected query message %q", msgType)
		}
	}
}

// Close sends a polite Terminate ('X') frame and closes the underlying TCP socket.
func (c *PGConn) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
	_ = c.writeMessage('X', nil)
	err := c.conn.Close()
	c.conn = nil
	return err
}

func parseErrorResponse(payload []byte) *PGError {
	pgErr := &PGError{}
	i := 0
	for i < len(payload) {
		fieldType := payload[i]
		i++
		if fieldType == 0 {
			break
		}
		end := bytes.IndexByte(payload[i:], 0)
		var val string
		if end < 0 {
			val = string(payload[i:])
			i = len(payload)
		} else {
			val = string(payload[i : i+end])
			i += end + 1
		}
		switch fieldType {
		case 'S':
			if pgErr.Severity == "" {
				pgErr.Severity = val
			}
		case 'V':
			pgErr.Severity = val
		case 'C':
			pgErr.Code = val
		case 'M':
			pgErr.Message = val
		case 'D':
			pgErr.Detail = val
		}
	}
	return pgErr
}

func parseDataRow(payload []byte) ([]string, error) {
	if len(payload) < 2 {
		return nil, errors.New("pg wire: truncated DataRow header")
	}
	nCols := int(binary.BigEndian.Uint16(payload[:2]))
	off := 2
	cols := make([]string, nCols)
	for i := 0; i < nCols; i++ {
		if off+4 > len(payload) {
			return nil, errors.New("pg wire: truncated DataRow column length")
		}
		colLen := int32(binary.BigEndian.Uint32(payload[off : off+4]))
		off += 4
		if colLen == -1 {
			cols[i] = ""
			continue
		}
		if colLen < 0 || off+int(colLen) > len(payload) {
			return nil, fmt.Errorf("pg wire: invalid DataRow column length %d", colLen)
		}
		cols[i] = string(payload[off : off+int(colLen)])
		off += int(colLen)
	}
	return cols, nil
}

func parseCString(b []byte) string {
	if idx := bytes.IndexByte(b, 0); idx >= 0 {
		return string(b[:idx])
	}
	return string(b)
}

func parseCStrings(b []byte) []string {
	var out []string
	for len(b) > 0 {
		idx := bytes.IndexByte(b, 0)
		if idx < 0 {
			out = append(out, string(b))
			break
		}
		if idx == 0 {
			break
		}
		out = append(out, string(b[:idx]))
		b = b[idx+1:]
	}
	return out
}
