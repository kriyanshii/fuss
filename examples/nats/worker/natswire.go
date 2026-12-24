package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	natsInboxSID     = "1"
	defaultDialWait  = 2 * time.Second
	maxNATSLineBytes = 1 << 20
	maxNATSMsgBytes  = 8 << 20
)

var (
	errNATSClosed   = errors.New("nats connection closed")
	errNATSTimeout  = errors.New("nats deadline exceeded")
	errNoResponders = errors.New("nats 503 no responders")
)

// natsMsg is one inbox delivery from MSG or HMSG.
type natsMsg struct {
	Subject string
	Reply   string
	Header  map[string]string
	Status  int
	Data    []byte
}

// natsConn is one persistent NATS client connection.
type natsConn struct {
	addr    string
	nc      net.Conn
	r       *bufio.Reader
	wmu     sync.Mutex
	inbox   string
	nextReq atomic.Uint64

	mu      sync.Mutex
	pending map[string]chan natsMsg
	closed  chan struct{}
	readErr error
}

type serverInfo struct {
	JetStream bool `json:"jetstream"`
	Headers   bool `json:"headers"`
}

func dialNATS(addr string, timeout time.Duration) (*natsConn, error) {
	if timeout <= 0 {
		timeout = defaultDialWait
	}
	nc, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	c := &natsConn{
		addr:    addr,
		nc:      nc,
		r:       bufio.NewReaderSize(nc, 64*1024),
		pending: make(map[string]chan natsMsg),
		closed:  make(chan struct{}),
	}
	deadline := time.Now().Add(timeout)
	if err := nc.SetDeadline(deadline); err != nil {
		_ = nc.Close()
		return nil, err
	}
	infoLine, err := c.readLine()
	if err != nil {
		_ = nc.Close()
		return nil, err
	}
	if !strings.HasPrefix(infoLine, "INFO ") {
		_ = nc.Close()
		return nil, fmt.Errorf("nats handshake: expected INFO, got %q", infoLine)
	}
	var info serverInfo
	if err := json.Unmarshal([]byte(strings.TrimPrefix(infoLine, "INFO ")), &info); err != nil {
		_ = nc.Close()
		return nil, fmt.Errorf("nats handshake: INFO json: %w", err)
	}
	connect := `CONNECT {"verbose":false,"pedantic":false,"protocol":1,"headers":true,"no_responders":true,"name":"fuss-nats-worker"}` + "\r\nPING\r\n"
	if _, err := io.WriteString(nc, connect); err != nil {
		_ = nc.Close()
		return nil, err
	}
	if err := c.awaitPong(); err != nil {
		_ = nc.Close()
		return nil, err
	}
	inbox, err := randomInbox()
	if err != nil {
		_ = nc.Close()
		return nil, err
	}
	c.inbox = inbox
	if _, err := io.WriteString(nc, "SUB "+inbox+".* "+natsInboxSID+"\r\n"); err != nil {
		_ = nc.Close()
		return nil, err
	}
	if err := nc.SetDeadline(time.Time{}); err != nil {
		_ = nc.Close()
		return nil, err
	}
	go c.readLoop()
	return c, nil
}

func randomInbox() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "_INBOX." + hex.EncodeToString(b[:]), nil
}

func (c *natsConn) awaitPong() error {
	for {
		line, err := c.readLine()
		if err != nil {
			return err
		}
		switch {
		case line == "PONG":
			return nil
		case line == "PING":
			if _, err := io.WriteString(c.nc, "PONG\r\n"); err != nil {
				return err
			}
		case strings.HasPrefix(line, "INFO "):
			continue
		case strings.HasPrefix(line, "-ERR"):
			return fmt.Errorf("nats handshake: %s", line)
		default:
			return fmt.Errorf("nats handshake: unexpected %q", line)
		}
	}
}

func (c *natsConn) Close() error {
	if c == nil || c.nc == nil {
		return nil
	}
	c.mu.Lock()
	select {
	case <-c.closed:
		c.mu.Unlock()
		return nil
	default:
		close(c.closed)
	}
	c.mu.Unlock()
	return c.nc.Close()
}

func (c *natsConn) err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readErr != nil {
		return c.readErr
	}
	return errNATSClosed
}

func (c *natsConn) readLoop() {
	for {
		op, msg, err := c.readOp()
		if err != nil {
			c.fail(err)
			return
		}
		switch op {
		case "PING":
			_ = c.writeRaw([]byte("PONG\r\n"))
		case "PONG", "INFO", "+OK":
		case "-ERR":
			c.fail(fmt.Errorf("nats server error: %s", msg.Subject))
			return
		case "MSG", "HMSG":
			c.deliver(msg)
		}
	}
}

func (c *natsConn) fail(err error) {
	c.mu.Lock()
	if c.readErr == nil {
		c.readErr = err
	}
	pending := c.pending
	c.pending = make(map[string]chan natsMsg)
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	c.mu.Unlock()
	_ = c.nc.Close()
	for _, ch := range pending {
		close(ch)
	}
}

func (c *natsConn) deliver(msg natsMsg) {
	c.mu.Lock()
	ch := c.pending[msg.Subject]
	c.mu.Unlock()
	if ch == nil {
		return
	}
	select {
	case ch <- msg:
	default:
	}
}

func (c *natsConn) writeRaw(p []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.nc == nil {
		return errNATSClosed
	}
	_, err := c.nc.Write(p)
	return err
}

func (c *natsConn) request(subject string, payload []byte, hdr map[string]string, timeout time.Duration) (natsMsg, error) {
	if timeout <= 0 {
		timeout = defaultDialWait
	}
	id := c.nextReq.Add(1)
	reply := c.inbox + "." + strconv.FormatUint(id, 10)
	ch := make(chan natsMsg, 1)
	c.mu.Lock()
	select {
	case <-c.closed:
		c.mu.Unlock()
		return natsMsg{}, c.err()
	default:
	}
	c.pending[reply] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pending, reply)
		c.mu.Unlock()
	}()

	deadline := time.Now().Add(timeout)
	if err := c.nc.SetDeadline(deadline); err != nil {
		return natsMsg{}, err
	}
	defer func() { _ = c.nc.SetDeadline(time.Time{}) }()

	var frame []byte
	if len(hdr) == 0 {
		frame = []byte(fmt.Sprintf("PUB %s %s %d\r\n", subject, reply, len(payload)))
		frame = append(frame, payload...)
		frame = append(frame, '\r', '\n')
	} else {
		hblock := encodeHeaders(hdr)
		frame = []byte(fmt.Sprintf("HPUB %s %s %d %d\r\n", subject, reply, len(hblock), len(hblock)+len(payload)))
		frame = append(frame, hblock...)
		frame = append(frame, payload...)
		frame = append(frame, '\r', '\n')
	}
	if err := c.writeRaw(frame); err != nil {
		return natsMsg{}, err
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case msg, ok := <-ch:
		if !ok {
			return natsMsg{}, c.err()
		}
		if msg.Status == 503 {
			return msg, errNoResponders
		}
		return msg, nil
	case <-timer.C:
		return natsMsg{}, errNATSTimeout
	case <-c.closed:
		return natsMsg{}, c.err()
	}
}

func encodeHeaders(hdr map[string]string) []byte {
	var b strings.Builder
	b.WriteString("NATS/1.0\r\n")
	for k, v := range hdr {
		b.WriteString(k)
		b.WriteString(": ")
		b.WriteString(v)
		b.WriteString("\r\n")
	}
	b.WriteString("\r\n")
	return []byte(b.String())
}

func (c *natsConn) readLine() (string, error) {
	line, err := c.r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return "", fmt.Errorf("nats line exceeds %d bytes", maxNATSLineBytes)
		}
		return "", err
	}
	if len(line) > maxNATSLineBytes {
		return "", fmt.Errorf("nats line exceeds %d bytes", maxNATSLineBytes)
	}
	s := string(line)
	s = strings.TrimSuffix(s, "\n")
	s = strings.TrimSuffix(s, "\r")
	return s, nil
}

func (c *natsConn) readOp() (string, natsMsg, error) {
	line, err := c.readLine()
	if err != nil {
		return "", natsMsg{}, err
	}
	if line == "" {
		return "", natsMsg{}, fmt.Errorf("nats empty protocol line")
	}
	switch {
	case line == "PING":
		return "PING", natsMsg{}, nil
	case line == "PONG":
		return "PONG", natsMsg{}, nil
	case line == "+OK":
		return "+OK", natsMsg{}, nil
	case strings.HasPrefix(line, "INFO "):
		return "INFO", natsMsg{}, nil
	case strings.HasPrefix(line, "-ERR"):
		return "-ERR", natsMsg{Subject: line}, nil
	case strings.HasPrefix(line, "MSG "):
		msg, err := c.readMSG(line, false)
		return "MSG", msg, err
	case strings.HasPrefix(line, "HMSG "):
		msg, err := c.readMSG(line, true)
		return "HMSG", msg, err
	default:
		return "", natsMsg{}, fmt.Errorf("nats unknown op %q", line)
	}
}

func (c *natsConn) readMSG(line string, headers bool) (natsMsg, error) {
	fields := strings.Fields(line)
	// MSG subject sid [reply] nbytes
	// HMSG subject sid [reply] hdrbytes totalbytes
	if headers {
		if len(fields) != 5 && len(fields) != 6 {
			return natsMsg{}, fmt.Errorf("nats bad HMSG %q", line)
		}
	} else if len(fields) != 4 && len(fields) != 5 {
		return natsMsg{}, fmt.Errorf("nats bad MSG %q", line)
	}
	msg := natsMsg{Subject: fields[1]}
	var hdrLen, total int
	var err error
	if headers {
		hdrLen, err = strconv.Atoi(fields[len(fields)-2])
		if err != nil || hdrLen < 0 {
			return natsMsg{}, fmt.Errorf("nats bad HMSG header size %q", line)
		}
		total, err = strconv.Atoi(fields[len(fields)-1])
		if len(fields) == 6 {
			msg.Reply = fields[3]
		}
	} else {
		total, err = strconv.Atoi(fields[len(fields)-1])
		if len(fields) == 5 {
			msg.Reply = fields[3]
		}
	}
	if err != nil || total < 0 || total > maxNATSMsgBytes || hdrLen > total {
		return natsMsg{}, fmt.Errorf("nats bad payload size %q", line)
	}
	buf := make([]byte, total+2)
	if _, err := io.ReadFull(c.r, buf); err != nil {
		return natsMsg{}, err
	}
	if buf[total] != '\r' || buf[total+1] != '\n' {
		return natsMsg{}, fmt.Errorf("nats payload missing CRLF")
	}
	body := buf[:total]
	if headers {
		msg.Header, msg.Status = parseNATSHeaders(body[:hdrLen])
		msg.Data = append([]byte(nil), body[hdrLen:]...)
	} else {
		msg.Data = append([]byte(nil), body...)
	}
	return msg, nil
}

func parseNATSHeaders(raw []byte) (map[string]string, int) {
	text := string(raw)
	lines := strings.Split(text, "\r\n")
	hdr := make(map[string]string)
	status := 0
	if len(lines) > 0 {
		first := lines[0]
		if strings.HasPrefix(first, "NATS/1.0") {
			rest := strings.TrimSpace(strings.TrimPrefix(first, "NATS/1.0"))
			if rest != "" {
				code := rest
				if i := strings.IndexByte(rest, ' '); i >= 0 {
					code = rest[:i]
				}
				if n, err := strconv.Atoi(code); err == nil {
					status = n
				}
			}
		}
	}
	for _, line := range lines[1:] {
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		hdr[strings.TrimSpace(k)] = strings.TrimSpace(v)
		if strings.EqualFold(k, "Status") {
			if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
				status = n
			}
		}
	}
	return hdr, status
}
