package main

import (
	"bufio"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"time"
)

type mockKV struct {
	value   string
	seq     uint64
	deleted bool
	hdrs    string
}

type mockNATS struct {
	ln       net.Listener
	bucket   string
	replicas int

	mu          sync.Mutex
	store       map[string]mockKV
	nextSeq     uint64
	streamReady bool
	dropNext    bool
	unavailable bool
	delay       time.Duration
	closed      bool
	wg          sync.WaitGroup
	conns       map[net.Conn]struct{}
}

func startMockNATS(bucket string) (*mockNATS, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &mockNATS{
		ln:          ln,
		bucket:      bucket,
		replicas:    3,
		store:       make(map[string]mockKV),
		streamReady: true,
		conns:       make(map[net.Conn]struct{}),
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return s, nil
}

func (s *mockNATS) Addr() string { return s.ln.Addr().String() }

func (s *mockNATS) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	s.wg.Wait()
}

func (s *mockNATS) setDropNext(v bool) {
	s.mu.Lock()
	s.dropNext = v
	s.mu.Unlock()
}

func (s *mockNATS) setDelay(d time.Duration) {
	s.mu.Lock()
	s.delay = d
	s.mu.Unlock()
}

func (s *mockNATS) setUnavailable(v bool) {
	s.mu.Lock()
	s.unavailable = v
	s.mu.Unlock()
}

func (s *mockNATS) put(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextSeq++
	s.store[key] = mockKV{value: value, seq: s.nextSeq}
}

func (s *mockNATS) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.serve(c)
			s.mu.Lock()
			delete(s.conns, c)
			s.mu.Unlock()
			_ = c.Close()
		}()
	}
}

func (s *mockNATS) serve(c net.Conn) {
	_, _ = io.WriteString(c, "INFO {\"server_id\":\"mock\",\"version\":\"2.15.3\",\"proto\":1,\"headers\":true,\"jetstream\":true,\"max_payload\":1048576}\r\n")
	r := bufio.NewReader(c)
	subs := map[string]string{}
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		switch {
		case strings.HasPrefix(line, "CONNECT "):
		case line == "PING":
			_, _ = io.WriteString(c, "PONG\r\n")
		case line == "PONG":
		case strings.HasPrefix(line, "SUB "):
			fields := strings.Fields(line)
			if len(fields) >= 3 {
				subs[fields[2]] = fields[1]
			}
		case strings.HasPrefix(line, "PUB ") || strings.HasPrefix(line, "HPUB "):
			if err := s.handlePub(c, r, line, subs); err != nil {
				return
			}
		default:
			_, _ = io.WriteString(c, "-ERR 'unknown'\r\n")
			return
		}
	}
}

func (s *mockNATS) handlePub(c net.Conn, r *bufio.Reader, line string, subs map[string]string) error {
	fields := strings.Fields(line)
	headers := strings.HasPrefix(line, "HPUB ")
	var subject, reply string
	var hdrLen, total int
	var err error
	if headers {
		if len(fields) != 4 && len(fields) != 5 {
			return fmt.Errorf("bad HPUB")
		}
		subject = fields[1]
		if len(fields) == 5 {
			reply = fields[2]
		}
		hdrLen, err = strconv.Atoi(fields[len(fields)-2])
		if err != nil {
			return err
		}
		total, err = strconv.Atoi(fields[len(fields)-1])
	} else {
		if len(fields) != 3 && len(fields) != 4 {
			return fmt.Errorf("bad PUB")
		}
		subject = fields[1]
		if len(fields) == 4 {
			reply = fields[2]
		}
		total, err = strconv.Atoi(fields[len(fields)-1])
	}
	if err != nil || total < 0 {
		return fmt.Errorf("bad size")
	}
	buf := make([]byte, total+2)
	if _, err := io.ReadFull(r, buf); err != nil {
		return err
	}
	payload := buf[:total]
	hdr := map[string]string{}
	if headers {
		hdr, _ = parseNATSHeaders(payload[:hdrLen])
		payload = payload[hdrLen:]
	}

	s.mu.Lock()
	drop := s.dropNext
	delay := s.delay
	if drop {
		s.dropNext = false
	}
	s.mu.Unlock()
	if drop {
		return fmt.Errorf("drop")
	}
	if delay > 0 {
		time.Sleep(delay)
	}

	if reply == "" {
		return nil
	}
	sid := "1"
	for id, subj := range subs {
		if matchInbox(subj, reply) {
			sid = id
			break
		}
	}

	if strings.HasPrefix(subject, "$JS.API.DIRECT.GET.") {
		return s.replyDirect(c, reply, sid, subject)
	}
	body := s.routeAPI(subject, payload, hdr)
	frame := fmt.Sprintf("MSG %s %s %d\r\n%s\r\n", reply, sid, len(body), body)
	_, err = io.WriteString(c, frame)
	return err
}

func matchInbox(sub, subject string) bool {
	if strings.HasSuffix(sub, ".*") {
		return strings.HasPrefix(subject, strings.TrimSuffix(sub, "*"))
	}
	return sub == subject
}

func (s *mockNATS) routeAPI(subject string, payload []byte, hdr map[string]string) string {
	stream := "KV_" + s.bucket
	switch {
	case subject == "$JS.API.INFO":
		return `{"type":"io.nats.jetstream.api.v1.account_info_response","streams":1}`
	case subject == "$JS.API.STREAM.CREATE."+stream:
		s.mu.Lock()
		s.streamReady = true
		s.mu.Unlock()
		return fmt.Sprintf(`{"config":{"name":%q,"subjects":["$KV.%s.*"],"max_msgs_per_subject":1,"num_replicas":3,"allow_direct":true,"allow_rollup_hdrs":true,"deny_delete":true}}`, stream, s.bucket)
	case subject == "$JS.API.STREAM.INFO."+stream:
		s.mu.Lock()
		ready := s.streamReady
		s.mu.Unlock()
		if !ready {
			return `{"error":{"code":404,"err_code":10059,"description":"stream not found"}}`
		}
		return fmt.Sprintf(`{"config":{"name":%q,"num_replicas":3}}`, stream)
	case subject == "$JS.API.STREAM.MSG.GET."+stream:
		var req struct {
			LastBySubj string `json:"last_by_subj"`
		}
		_ = json.Unmarshal(payload, &req)
		key := strings.TrimPrefix(req.LastBySubj, "$KV."+s.bucket+".")
		s.mu.Lock()
		if s.unavailable {
			s.mu.Unlock()
			return `{"error":{"code":503,"err_code":10008,"description":"JetStream system temporarily unavailable"}}`
		}
		ent, ok := s.store[key]
		s.mu.Unlock()
		if !ok {
			return `{"error":{"code":404,"err_code":10037,"description":"no message found"}}`
		}
		msg := map[string]any{"subject": req.LastBySubj, "seq": ent.seq}
		if ent.deleted {
			msg["hdrs"] = base64.StdEncoding.EncodeToString([]byte("NATS/1.0\r\nKV-Operation: DEL\r\n\r\n"))
		} else {
			msg["data"] = base64.StdEncoding.EncodeToString([]byte(ent.value))
			if ent.hdrs != "" {
				msg["hdrs"] = ent.hdrs
			}
		}
		out, _ := json.Marshal(map[string]any{"message": msg})
		return string(out)
	case strings.HasPrefix(subject, "$KV."+s.bucket+"."):
		key := strings.TrimPrefix(subject, "$KV."+s.bucket+".")
		s.mu.Lock()
		defer s.mu.Unlock()
		if exp, ok := hdr["Nats-Expected-Last-Subject-Sequence"]; ok {
			want, _ := strconv.ParseUint(exp, 10, 64)
			have := uint64(0)
			if ent, exists := s.store[key]; exists && !ent.deleted {
				have = ent.seq
			} else if ent, exists := s.store[key]; exists && ent.deleted {
				have = ent.seq
			}
			if have != want {
				return fmt.Sprintf(`{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: %d"},"stream":%q,"seq":0}`, have, stream)
			}
		}
		s.nextSeq++
		s.store[key] = mockKV{value: string(payload), seq: s.nextSeq}
		return fmt.Sprintf(`{"stream":%q,"seq":%d}`, stream, s.nextSeq)
	default:
		return `{"error":{"code":404,"err_code":10059,"description":"no responders"}}`
	}
}

func (s *mockNATS) replyDirect(c net.Conn, reply, sid, subject string) error {
	prefix := "$JS.API.DIRECT.GET.KV_" + s.bucket + ".$KV." + s.bucket + "."
	key := strings.TrimPrefix(subject, prefix)
	s.mu.Lock()
	ent, ok := s.store[key]
	s.mu.Unlock()
	var hblock, payload string
	if !ok {
		hblock = "NATS/1.0 404 Message Not Found\r\n\r\n"
	} else if ent.deleted {
		hblock = "NATS/1.0\r\nKV-Operation: DEL\r\nNats-Sequence: " + strconv.FormatUint(ent.seq, 10) + "\r\n\r\n"
	} else {
		hblock = "NATS/1.0\r\nNats-Sequence: " + strconv.FormatUint(ent.seq, 10) + "\r\n\r\n"
		payload = ent.value
	}
	total := len(hblock) + len(payload)
	frame := fmt.Sprintf("HMSG %s %s %d %d\r\n%s%s\r\n", reply, sid, len(hblock), total, hblock, payload)
	_, err := io.WriteString(c, frame)
	return err
}

type mockMonitor struct {
	srv    *httptest.Server
	leader string
	stale  bool
}

func startMockMonitor(leader string, stale bool) *mockMonitor {
	return startMockMonitorView(leader, !stale)
}

func startMockMonitorView(leader string, leaderView bool) *mockMonitor {
	m := &mockMonitor{leader: leader, stale: !leaderView}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if leaderView {
			fmt.Fprintf(w, `{"account_details":[{"stream_detail":[{"name":"KV_fuss_kv","cluster":{"leader":%q,"replicas":[{"name":"node1","current":true,"offline":false},{"name":"node2","current":true,"offline":false}]}}]}],"meta_cluster":{"leader":%q,"replicas":[{"name":"node1","current":true},{"name":"node2","current":true}]}}`, m.leader, m.leader)
			return
		}
		fmt.Fprintf(w, `{"account_details":[{"stream_detail":[{"name":"KV_fuss_kv","cluster":{"leader":%q,"replicas":[{"name":"node0","current":true,"offline":false},{"name":"node2","current":false,"offline":false}]}}]}],"meta_cluster":{"leader":%q,"replicas":[{"name":"node0","current":true},{"name":"node2","current":false}]}}`, m.leader, m.leader)
	}))
	return m
}

func (m *mockMonitor) Addr() string {
	return strings.TrimPrefix(m.srv.URL, "http://")
}

func (m *mockMonitor) Close() { m.srv.Close() }
