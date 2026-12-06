// repkv is a tiny three-node replicated KV for Fuss scenarios.
// Each node has a client HTTP port (PUT/GET /k/...) and a peer TCP port.
// Peer traffic is meant to go through Fuss proxies. Client ports can too.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const electionTimeout = time.Second

func main() {
	drive := flag.Bool("drive", false, "PUT then fire isolate trigger")
	driveStale := flag.Bool("drive-stale", false, "ack v1, isolate node 0, ack v2 on the new leader")
	armCut := flag.Bool("arm-cut", false, "fire the isolate trigger once the leader is up, without a client write")
	inflight := flag.Bool("inflight", false, "replicate, cut the leader, and let the client time out before any response")
	verify := flag.Bool("verify", false, "GET key from new leader among nodes 1..n-1")
	verifyStale := flag.Bool("verify-stale", false, "GET the isolated old leader after a newer write committed")
	verifyNofsync := flag.Bool("verify-nofsync", false, "GET a key acknowledged before an unsynced power cut")
	id := flag.Int("id", 0, "node index")
	dataDir := flag.String("data-dir", "", "node data directory")
	peerListen := flag.String("peer-listen", "", "peer listen addr (real port)")
	peerAddrs := flag.String("peer-addrs", "", "comma list of peer dial addrs by index (empty=self)")
	client := flag.String("client", "127.0.0.1:0", "client HTTP listen")
	mode := flag.String("mode", "correct", "correct|bug|stale|nofsync")
	gate := flag.String("gate", "", "bug mode: hold replication until this file exists")
	ackFile := flag.String("ack-file", "", "nofsync: acknowledgement recorded outside the data dir")
	dir := flag.String("dir", "", "trial dir (drive/verify)")
	n := flag.Int("n", 3, "node count (drive/verify)")
	key := flag.String("key", "", "key (drive/verify)")
	record := flag.String("record", "", "ack record path (drive)")
	cut := flag.String("cut", "", "isolate trigger file (drive)")
	cutNode := flag.String("cut-node", "node_0", "verify: isolate_applied.json target")
	readFault := flag.String("read-fault", "", "verify: refused dials a closed port after the leader is known")
	porcupineCheck := flag.Bool("porcupine", false, "verify: judge the recorded client history with Porcupine")
	schedule := flag.String("schedule", "", "before, pending, or after; when the cut is applied relative to the write")
	version := flag.Bool("version", false, "print repkv and exit")
	renderHistoryPath := flag.String("render-history", "", "print a saved history JSONL and exit")
	checkHistoryPath := flag.String("check-history", "", "decide whether a client history JSONL admits a legal order, then exit")
	initialValue := flag.String("initial", "0", "known initial value of the one key checked by -check-history")
	flag.Parse()

	if *version {
		fmt.Println("repkv")
		os.Exit(0)
	}
	if *renderHistoryPath != "" {
		b, err := os.ReadFile(*renderHistoryPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		text, err := renderHistory(b)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println(text)
		os.Exit(0)
	}
	if *checkHistoryPath != "" {
		b, err := os.ReadFile(*checkHistoryPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		if *schedule != "" {
			text := scheduleCheck(b, *initialValue, *schedule)
			fmt.Print(text)
			switch {
			case strings.HasPrefix(text, "experiment illegal"):
				os.Exit(1)
			case strings.HasPrefix(text, "experiment pass"), strings.HasPrefix(text, "experiment unknown"):
				os.Exit(0)
			default:
				os.Exit(2)
			}
		}
		if *porcupineCheck {
			text := formatHistoryCheck(b, *initialValue)
			fmt.Print(text)
			switch {
			case strings.HasPrefix(text, "history legal"):
				os.Exit(0)
			case strings.HasPrefix(text, "history illegal"):
				os.Exit(1)
			default:
				os.Exit(2)
			}
		}
		legal, text, err := checkHistory(b, *initialValue)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println(text)
		if !legal {
			os.Exit(1)
		}
		os.Exit(0)
	}

	switch {
	case *verify:
		os.Exit(runVerify(*dir, *n, *key, *cutNode, *readFault, *porcupineCheck, *initialValue, *schedule))
	case *verifyStale:
		os.Exit(runVerifyStale(*dir, *n, *key))
	case *verifyNofsync:
		os.Exit(runVerifyNofsync(*dir, *key, *ackFile))
	case *schedule != "":
		os.Exit(runSchedule(*dir, *n, *key, *cut, *gate, *schedule))
	case *inflight:
		os.Exit(runInflight(*dir, *n, *key, *cut, *gate))
	case *armCut:
		os.Exit(runArmCut(*dir, *n, *cut))
	case *driveStale:
		os.Exit(runDriveStale(*dir, *n, *key, *cut))
	case *drive:
		os.Exit(runDrive(*dir, *n, *key, *record, *cut, *gate, *mode))
	default:
		if *dataDir == "" || *peerListen == "" {
			fmt.Fprintln(os.Stderr, "repkv: -data-dir and -peer-listen required")
			os.Exit(2)
		}
		os.Exit(runNode(*id, *dataDir, *peerListen, *peerAddrs, *client, *mode, *gate, *ackFile, *key))
	}
}

type node struct {
	id          int
	mode        string
	gate        string
	peers       []string // index -> dial addr; peers[id] == ""
	mu          sync.Mutex
	writeMu     sync.Mutex // one leader put at a time, so followers cannot reorder them
	store       map[string]string
	leader      int
	lastHB      time.Time
	heardLeader bool // true after a heartbeat from the bootstrap leader, or on node 0
	term        int
	pending     map[string]string // bug mode: waiting for gate
}

func runNode(id int, dataDir, peerListen, peerAddrs, client, mode, gate, ackFile, key string) int {
	_ = os.MkdirAll(dataDir, 0o755)
	peers := strings.Split(peerAddrs, ",")
	for len(peers) <= id {
		peers = append(peers, "")
	}
	n := &node{
		id: id, mode: mode, gate: gate, peers: peers,
		store: map[string]string{}, pending: map[string]string{},
		leader: 0, lastHB: time.Now(), heardLeader: id == 0,
	}
	if mode == "nofsync" {
		if err := n.plantUnsynced(dataDir, ackFile, key); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	// Node 0 starts as leader; others follow until heartbeats stop.
	if id != 0 {
		n.leader = 0
	} else {
		n.leader = 0
	}

	pln, err := net.Listen("tcp", peerListen)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	go acceptPeers(pln, n)

	cln, err := net.Listen("tcp", client)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	// Publish the address before ready. A reader must not observe an empty
	// client file: the driver used to treat that as "no client" and release
	// the trial before cut_now existed.
	if err := publishFile(filepath.Join(dataDir, "client"), cln.Addr().String()+"\n"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := publishFile(filepath.Join(dataDir, "ready"), "READY\n"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}

	go n.electionLoop()
	go n.heartbeatLoop()
	if mode == "bug" {
		go n.gateLoop()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/k/", n.handleK)
	mux.HandleFunc("/leader", func(w http.ResponseWriter, r *http.Request) {
		n.mu.Lock()
		lead := n.leader
		n.mu.Unlock()
		fmt.Fprintf(w, "%d\n", lead)
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "OK\n")
	})
	fmt.Fprintln(os.Stderr, http.Serve(cln, mux))
	return 1
}

func (n *node) handleK(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/k/")
	switch r.Method {
	case http.MethodGet:
		n.mu.Lock()
		isLeader := n.leader == n.id
		v, ok := n.store[key]
		n.mu.Unlock()
		// Followers apply REPL before the leader stores the value and acks.
		// A local read there can see an in-flight write that a later read
		// of the leader still misses. Correct-mode reads are the leader's
		// committed store. Bug mode keeps the local read.
		if n.mode == "correct" && !isLeader {
			http.Error(w, "not leader", http.StatusServiceUnavailable)
			return
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, v)
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		val := string(body)
		n.mu.Lock()
		isLeader := n.leader == n.id
		n.mu.Unlock()
		if !isLeader {
			http.Error(w, "not leader", http.StatusServiceUnavailable)
			return
		}
		// hold: the write is on every follower before the client is answered.
		// The handler then waits until the client gives up, so the response
		// is still outstanding when Fuss cuts the leader.
		if n.mode == "hold" {
			if !n.replicateEvery(key, val) {
				http.Error(w, "replicate failed", http.StatusServiceUnavailable)
				return
			}
			n.mu.Lock()
			n.store[key] = val
			n.mu.Unlock()
			if n.gate != "" {
				_ = os.WriteFile(n.gate, []byte("REPLICATED\n"), 0o644)
			}
			<-r.Context().Done()
			return
		}
		if n.mode == "bug" {
			n.mu.Lock()
			n.store[key] = val
			n.pending[key] = val
			n.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			return
		}
		// stale: ack after a majority, and keep serving the local value
		// after this node loses the quorum. An isolated old leader can
		// then return the previous value once a new leader has committed.
		if n.mode == "stale" {
			if !n.commitMajority(key, val) {
				http.Error(w, "replicate failed", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			return
		}
		// correct: ack only after every follower has stored this value.
		if !n.commit(key, val) {
			http.Error(w, "replicate failed", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (n *node) replicateEvery(key, val string) bool {
	need, okN := 0, 0
	for j, addr := range n.peers {
		if j == n.id || addr == "" {
			continue
		}
		need++
		if sendRepl(addr, n.id, key, val) {
			okN++
		}
	}
	return need > 0 && okN == need
}

// commitMajority stores val after a majority of voters, including this
// node, have accepted it. Voters that are unreachable are not rolled back
// onto, and this node still serves its previous value if it was not in
// the majority.
func (n *node) commitMajority(key, val string) bool {
	n.writeMu.Lock()
	defer n.writeMu.Unlock()
	voters := 1
	for j, addr := range n.peers {
		if j != n.id && addr != "" {
			voters++
		}
	}
	need := remoteVotesNeeded(voters)
	okN := 0
	for j, addr := range n.peers {
		if j == n.id || addr == "" {
			continue
		}
		if sendRepl(addr, n.id, key, val) {
			okN++
		}
		if okN >= need {
			break
		}
	}
	if okN < need {
		return false
	}
	n.mu.Lock()
	n.store[key] = val
	n.mu.Unlock()
	return true
}

// remoteVotesNeeded is the number of other voters a leader must reach
// before its own vote completes a majority.
func remoteVotesNeeded(voters int) int {
	if voters < 1 {
		return 0
	}
	return voters / 2
}

// commit replicates val to every follower, then stores it locally.
// A partial replicate is rolled back so a failed ack cannot leak onto one peer.
func (n *node) commit(key, val string) bool {
	n.writeMu.Lock()
	defer n.writeMu.Unlock()
	if !n.replicateAll(key, val) {
		return false
	}
	n.mu.Lock()
	n.store[key] = val
	n.mu.Unlock()
	return true
}

func (n *node) replicateAll(key, val string) bool {
	n.mu.Lock()
	prev, had := n.store[key]
	lead := n.id
	n.mu.Unlock()
	var applied []string
	need := 0
	for j, addr := range n.peers {
		if j == n.id || addr == "" {
			continue
		}
		need++
		if sendRepl(addr, lead, key, val) {
			applied = append(applied, addr)
		}
	}
	if len(applied) == need {
		return true
	}
	for _, addr := range applied {
		if had {
			sendRepl(addr, lead, key, prev)
		} else {
			sendDel(addr, lead, key)
		}
	}
	return false
}

func sendRepl(addr string, leader int, key, val string) bool {
	// A follower can miss the first dial, or reject REPL until the next
	// heartbeat restores the leader id. One miss must not fail the commit:
	// the driver only opens the cut after this write is acknowledged.
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			time.Sleep(40 * time.Millisecond)
		}
		if sendReplOnce(addr, leader, key, val) {
			return true
		}
	}
	return false
}

func sendReplOnce(addr string, leader int, key, val string) bool {
	c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(500 * time.Millisecond))
	_, err = fmt.Fprintf(c, "REPL %d %s %s\n", leader, key, val)
	if err != nil {
		return false
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	return err == nil && strings.TrimSpace(line) == "REPL_OK"
}

func sendDel(addr string, leader int, key string) bool {
	c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(500 * time.Millisecond))
	_, err = fmt.Fprintf(c, "DEL %d %s\n", leader, key)
	if err != nil {
		return false
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	return err == nil && strings.TrimSpace(line) == "DEL_OK"
}

func acceptPeers(ln net.Listener, n *node) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		go handlePeer(c, n)
	}
}

func handlePeer(c net.Conn, n *node) {
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(2 * time.Second))
	r := bufio.NewReader(c)
	line, err := r.ReadString('\n')
	if err != nil {
		return
	}
	parts := strings.Fields(strings.TrimSpace(line))
	if len(parts) == 0 {
		return
	}
	switch parts[0] {
	case "HB":
		// HB <leaderId>
		if len(parts) >= 2 {
			lead, _ := strconv.Atoi(parts[1])
			n.mu.Lock()
			// A higher id must not steal leadership while the lower leader's
			// heartbeats are still current. Before the bootstrap leader has
			// been heard, ignore every other candidate so a slow first
			// heartbeat cannot crown a follower.
			accept := false
			switch {
			case lead == 0:
				accept = true
				n.heardLeader = true
			case !n.heardLeader:
				accept = false
			case lead <= n.leader:
				accept = true
			case time.Since(n.lastHB) >= electionTimeout:
				accept = true
			}
			if accept {
				n.leader = lead
				n.lastHB = time.Now()
			}
			n.mu.Unlock()
		}
		_, _ = io.WriteString(c, "OK\n")
	case "REPL":
		if len(parts) < 4 {
			return
		}
		lead, convErr := strconv.Atoi(parts[1])
		if convErr != nil {
			return
		}
		key, val := parts[2], strings.Join(parts[3:], " ")
		n.mu.Lock()
		cur := n.leader
		if cur == lead {
			n.store[key] = val
		}
		n.mu.Unlock()
		if cur != lead {
			_, _ = io.WriteString(c, "REPL_NO\n")
			return
		}
		_, _ = io.WriteString(c, "REPL_OK\n")
	case "DEL":
		if len(parts) < 3 {
			return
		}
		lead, convErr := strconv.Atoi(parts[1])
		if convErr != nil {
			return
		}
		key := parts[2]
		n.mu.Lock()
		cur := n.leader
		if cur == lead {
			delete(n.store, key)
		}
		n.mu.Unlock()
		if cur != lead {
			_, _ = io.WriteString(c, "DEL_NO\n")
			return
		}
		_, _ = io.WriteString(c, "DEL_OK\n")
	case "PING":
		_, _ = io.WriteString(c, "PONG\n")
	case "WHO":
		n.mu.Lock()
		lead := n.leader
		n.mu.Unlock()
		fmt.Fprintf(c, "ID %d LEADER %d\n", n.id, lead)
	}
}

// electionLoop: if we lose the leader for electionTimeout, the lowest-numbered
// reachable node (self included) becomes leader. Reachable means a peer PING
// through the configured dial addr succeeds. Isolation cuts those dials, so an
// isolated node 0 cannot win among {1,2}, and 1 wins as min(1,2).
// The timeout is a full second so a slow proxy accept on a loaded CI runner
// cannot let a follower win before node 0's first heartbeat.
func (n *node) electionLoop() {
	for {
		time.Sleep(50 * time.Millisecond)
		n.mu.Lock()
		lead := n.leader
		since := time.Since(n.lastHB)
		n.mu.Unlock()
		if lead == n.id {
			continue
		}
		if since < electionTimeout {
			continue
		}
		reachable := []int{n.id}
		for j, addr := range n.peers {
			if j == n.id || addr == "" {
				continue
			}
			if pingPeer(addr) {
				reachable = append(reachable, j)
			}
		}
		winner := reachable[0]
		for _, id := range reachable[1:] {
			if id < winner {
				winner = id
			}
		}
		n.mu.Lock()
		n.leader = winner
		if winner == n.id {
			n.lastHB = time.Now()
		}
		n.mu.Unlock()
	}
}

func pingPeer(addr string) bool {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(200 * time.Millisecond))
	_, err = io.WriteString(c, "PING\n")
	if err != nil {
		return false
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	return err == nil && strings.TrimSpace(line) == "PONG"
}

func (n *node) heartbeatLoop() {
	for {
		time.Sleep(50 * time.Millisecond)
		n.mu.Lock()
		isLeader := n.leader == n.id
		n.mu.Unlock()
		if !isLeader {
			continue
		}
		for j, addr := range n.peers {
			if j == n.id || addr == "" {
				continue
			}
			sendHB(addr, n.id)
		}
		n.mu.Lock()
		n.lastHB = time.Now()
		n.mu.Unlock()
	}
}

func sendHB(addr string, leaderID int) {
	c, err := net.DialTimeout("tcp", addr, 300*time.Millisecond)
	if err != nil {
		return
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(200 * time.Millisecond))
	_, _ = fmt.Fprintf(c, "HB %d\n", leaderID)
	_, _ = bufio.NewReader(c).ReadString('\n')
}

func (n *node) gateLoop() {
	for {
		time.Sleep(50 * time.Millisecond)
		if _, err := os.Stat(n.gate); err != nil {
			continue
		}
		n.mu.Lock()
		pending := n.pending
		n.pending = map[string]string{}
		n.mu.Unlock()
		for k, v := range pending {
			n.writeMu.Lock()
			_ = n.replicateAll(k, v)
			n.writeMu.Unlock()
		}
	}
}

// inflightClientTimeout is long enough for replication and the cut to
// finish while the PUT is still waiting, and short enough that the client
// then reports a timeout instead of a response.
const inflightClientTimeout = 2 * time.Second

// runSchedule is one write and one later read. The schedule names the gate
// that decides when cut_now is written, relative to that write.
func runSchedule(dir string, n int, key, cut, gate, schedule string) int {
	defer func() {
		_ = os.WriteFile(filepath.Join(dir, "drive_done"), []byte("DONE\n"), 0o644)
	}()
	clients, ok := waitClients(dir, n, 5*time.Second)
	if !ok {
		return 1
	}
	if !waitLeader(clients[0], 3*time.Second) {
		fmt.Fprintf(os.Stderr, "schedule %s: node 0 not leader\n", schedule)
		return 1
	}
	rec := openRecorder(filepath.Join(dir, "client.jsonl"))
	switch schedule {
	case "before":
		// The cut file is the gate. The write is invoked only after Fuss
		// has recorded the applied cut.
		_ = os.WriteFile(cut, []byte("NOW\n"), 0o644)
		_ = waitIsolateApplied(dir, "node_0", 10*time.Second)
		clientWrite(rec, clients[0], key, "v", 3*time.Second)
	case "pending":
		done := make(chan struct{})
		go func() {
			defer close(done)
			clientWrite(rec, clients[0], key, "v", inflightClientTimeout)
		}()
		if err := waitFile(gate, 5*time.Second); err != nil {
			fmt.Fprintf(os.Stderr, "schedule pending: replication not confirmed: %v\n", err)
			<-done
			return 0
		}
		_ = os.WriteFile(cut, []byte("NOW\n"), 0o644)
		<-done
		_ = waitIsolateApplied(dir, "node_0", 8*time.Second)
	case "after":
		// The acknowledgement is the gate. cut_now is written only after
		// the client has observed success.
		if clientWrite(rec, clients[0], key, "v", 3*time.Second) != "ok" {
			fmt.Fprintln(os.Stderr, "schedule after: write was not acknowledged")
			return 0
		}
		_ = os.WriteFile(cut, []byte("NOW\n"), 0o644)
		_ = waitIsolateApplied(dir, "node_0", 8*time.Second)
	default:
		fmt.Fprintf(os.Stderr, "schedule %q\n", schedule)
		return 1
	}
	return 0
}

func clientWrite(rec *recorder, addr, key, value string, timeout time.Duration) string {
	put := &http.Client{Timeout: timeout}
	req, err := http.NewRequest(http.MethodPut, "http://"+addr+"/k/"+key, strings.NewReader(value))
	if err != nil {
		rec.start("w1", "write", key, value, "")
		rec.end("w1", "write", "error", "", err.Error(), false)
		return "error"
	}
	rec.start("w1", "write", key, value, "")
	resp, err := put.Do(req)
	status := 0
	detail := ""
	if resp != nil {
		status = resp.StatusCode
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		resp.Body.Close()
		detail = strings.TrimSpace(string(b))
	}
	if err != nil {
		detail = err.Error()
	}
	obs := observeHTTP(err, status)
	rec.end("w1", "write", obs, "", detail, false)
	return obs
}

func runInflight(dir string, n int, key, cut, gate string) int {
	defer func() {
		_ = os.WriteFile(filepath.Join(dir, "drive_done"), []byte("DONE\n"), 0o644)
	}()
	clients, ok := waitClients(dir, n, 5*time.Second)
	if !ok {
		return 1
	}
	if !waitLeader(clients[0], 3*time.Second) {
		fmt.Fprintln(os.Stderr, "inflight: node 0 not leader")
		return 1
	}
	rec := openRecorder(filepath.Join(dir, "client.jsonl"))
	done := make(chan struct{})
	go func() {
		defer close(done)
		put := &http.Client{Timeout: inflightClientTimeout}
		req, err := http.NewRequest(http.MethodPut, "http://"+clients[0]+"/k/"+key, strings.NewReader("v"))
		if err != nil {
			rec.end("w1", "write", "error", "", err.Error(), false)
			return
		}
		rec.start("w1", "write", key, "v", "")
		resp, err := put.Do(req)
		status := 0
		if resp != nil {
			status = resp.StatusCode
			resp.Body.Close()
		}
		rec.end("w1", "write", observeHTTP(err, status), "", errText(err), false)
	}()
	if err := waitFile(gate, 5*time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "inflight: replication not confirmed: %v\n", err)
		<-done
		return 0
	}
	_ = os.WriteFile(cut, []byte("NOW\n"), 0o644)
	<-done
	_ = waitIsolateApplied(dir, "node_0", 8*time.Second)
	return 0
}

// publishFile replaces path atomically so a concurrent reader sees either
// the previous file or the full new contents, never a truncated empty file.
func publishFile(path, content string) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func waitClients(dir string, n int, timeout time.Duration) ([]string, bool) {
	clients := make([]string, n)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ok := true
		for i := 0; i < n; i++ {
			b, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("node%d", i), "client"))
			addr := strings.TrimSpace(string(b))
			if err != nil || addr == "" {
				ok = false
				break
			}
			clients[i] = addr
		}
		if ok {
			return clients, true
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i, c := range clients {
		if c == "" {
			fmt.Fprintf(os.Stderr, "drive: no client for node %d\n", i)
		}
	}
	return nil, false
}

func waitLeader(client string, timeout time.Duration) bool {
	poll := &http.Client{Timeout: 300 * time.Millisecond}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := poll.Get("http://" + client + "/leader")
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.TrimSpace(string(b)) == "0" {
				return true
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func waitFile(path string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		st, err := os.Stat(path)
		if err == nil && st.Size() > 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s not written", path)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// plantUnsynced acknowledges key=v by writing the data file without fsync.
// The ack file lives outside the data directory, so a later power cut can
// drop the data file and still leave the acknowledgement in place. A
// restart loads whatever the data file still contains and does not write
// the key again.
func (n *node) plantUnsynced(dataDir, ackFile, key string) error {
	loaded, err := loadKV(filepath.Join(dataDir, "kv"))
	if err != nil {
		return err
	}
	n.store = loaded
	if ackFile == "" || key == "" {
		return nil
	}
	if _, err := os.Stat(ackFile); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := writeNoSync(filepath.Join(dataDir, "kv"), key+"\tv\n"); err != nil {
		return err
	}
	n.store[key] = "v"
	return os.WriteFile(ackFile, []byte("ack "+key+"\n"), 0o644)
}

func loadKV(path string) (map[string]string, error) {
	store := map[string]string{}
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return store, nil
		}
		return nil, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if line == "" {
			continue
		}
		k, v, ok := strings.Cut(line, "\t")
		if !ok {
			continue
		}
		store[k] = v
	}
	return store, nil
}

// writeNoSync creates or replaces path and does not call Sync.
func writeNoSync(path, data string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, werr := f.WriteString(data)
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	return cerr
}

func staleReadLine(value string, newLead int, newValue string) string {
	return fmt.Sprintf("NONLINEARIZABLE stale_read read_from=node_0 value=%s new_leader=node_%d new_value=%s after_cut=yes", value, newLead, newValue)
}

func nofsyncLostLine(key string) string {
	return fmt.Sprintf("LOST WRITE value_missing=yes acked=yes key=%s", key)
}

// runDriveStale acknowledges v1 on node 0, cuts that node away, then
// acknowledges v2 on the leader that remains.
func runDriveStale(dir string, n int, key, cut string) int {
	defer func() {
		_ = os.WriteFile(filepath.Join(dir, "drive_done"), []byte("DONE\n"), 0o644)
	}()
	clients, ok := waitClients(dir, n, 5*time.Second)
	if !ok {
		return 1
	}
	if !waitLeader(clients[0], 8*time.Second) {
		fmt.Fprintln(os.Stderr, "stale: node 0 not leader")
		return 1
	}
	if !putOK(clients[0], key, "v1", 5*time.Second) {
		fmt.Fprintln(os.Stderr, "stale: v1 was not acknowledged")
		return 1
	}
	if err := os.WriteFile(cut, []byte("NOW\n"), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "stale: %v\n", err)
		return 1
	}
	if err := waitIsolateApplied(dir, "node_0", 8*time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "stale: %v\n", err)
		return 0
	}
	newLead := waitNewLeader(clients, 8*time.Second)
	if newLead < 1 {
		fmt.Fprintln(os.Stderr, "stale: no new leader")
		return 0
	}
	if !putOK(clients[newLead], key, "v2", 5*time.Second) {
		fmt.Fprintln(os.Stderr, "stale: v2 was not acknowledged")
		return 0
	}
	return 0
}

func putOK(addr, key, val string, timeout time.Duration) bool {
	put := &http.Client{Timeout: 3 * time.Second}
	deadline := time.Now().Add(timeout)
	for {
		status, err := httpPut(put, addr, key, val)
		if err == nil && status == http.StatusOK {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(40 * time.Millisecond)
	}
}

func httpPut(client *http.Client, addr, key, val string) (int, error) {
	req, err := http.NewRequest(http.MethodPut, "http://"+addr+"/k/"+key, strings.NewReader(val))
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, nil
}

func httpGet(client *http.Client, addr, key string) (int, string, error) {
	resp, err := client.Get("http://" + addr + "/k/" + key)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(b), nil
}

func waitNewLeader(clients []string, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for i := 1; i < len(clients); i++ {
			id, err := leaderID(clients[i])
			if err == nil && id == i {
				return i
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return -1
}

func runVerifyStale(dir string, n int, key string) int {
	doc, err := readIsolateApplied(dir)
	if err != nil || !appliedOK(doc, "node_0") {
		fmt.Println("UNKNOWN reason=cut_not_applied")
		return 0
	}
	clients := make([]string, n)
	for i := 0; i < n; i++ {
		b, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("node%d", i), "client"))
		if err != nil {
			fmt.Println("UNKNOWN reason=no_client")
			return 0
		}
		clients[i] = strings.TrimSpace(string(b))
	}
	newLead := waitNewLeader(clients, 8*time.Second)
	if newLead < 1 {
		fmt.Println("UNKNOWN reason=no_new_leader")
		return 0
	}
	client := &http.Client{Timeout: 2 * time.Second}
	status, body, err := httpGet(client, clients[newLead], key)
	if err != nil || status != http.StatusOK || strings.TrimSpace(body) != "v2" {
		fmt.Printf("UNKNOWN reason=new_value status=%d\n", status)
		return 0
	}
	status, body, err = httpGet(client, clients[0], key)
	if err != nil {
		fmt.Println("UNKNOWN reason=old_read_error")
		return 0
	}
	if status == http.StatusOK && strings.TrimSpace(body) == "v1" {
		fmt.Println(staleReadLine("v1", newLead, "v2"))
		return 0
	}
	fmt.Printf("PASS read_from=node_0 status=%d value=%s new_leader=node_%d new_value=v2\n", status, strings.TrimSpace(body), newLead)
	return 0
}

func runVerifyNofsync(dir, key, ackFile string) int {
	if ackFile == "" {
		ackFile = filepath.Join(dir, "acked")
	}
	b, err := os.ReadFile(ackFile)
	if err != nil || !strings.Contains(string(b), "ack "+key+"\n") {
		fmt.Println("UNKNOWN reason=no_ack")
		return 0
	}
	addrB, err := os.ReadFile(filepath.Join(dir, "node0", "client"))
	if err != nil {
		fmt.Println("UNKNOWN reason=no_client")
		return 0
	}
	client := &http.Client{Timeout: 2 * time.Second}
	status, body, err := httpGet(client, strings.TrimSpace(string(addrB)), key)
	if err != nil {
		fmt.Println("UNKNOWN reason=read_error")
		return 0
	}
	if status == http.StatusNotFound {
		fmt.Println(nofsyncLostLine(key))
		return 0
	}
	if status == http.StatusOK && strings.TrimSpace(body) == "v" {
		fmt.Printf("PASS value_present=yes key=%s\n", key)
		return 0
	}
	fmt.Printf("UNKNOWN reason=read_unexpected status=%d\n", status)
	return 0
}

// runArmCut opens the isolate for the read-error scenario. A slow or missed
// /leader must not skip cut_now: the trial would end UNKNOWN with no
// partition. drive_done is written only after the cut file exists, and after
// Fuss has had time to apply it.
func runArmCut(dir string, n int, cut string) int {
	return armCut(dir, n, cut, 10*time.Second, 5*time.Second, 8*time.Second)
}

func armCut(dir string, n int, cut string, clientsWait, leaderWait, appliedWait time.Duration) int {
	defer func() {
		_ = os.WriteFile(filepath.Join(dir, "drive_done"), []byte("DONE\n"), 0o644)
	}()
	clients, ok := waitClients(dir, n, clientsWait)
	if ok && !waitLeader(clients[0], leaderWait) {
		fmt.Fprintln(os.Stderr, "arm-cut: node 0 not leader")
	}
	if err := os.WriteFile(cut, []byte("NOW\n"), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "arm-cut: %v\n", err)
		return 1
	}
	if err := waitIsolateApplied(dir, "node_0", appliedWait); err != nil {
		fmt.Fprintf(os.Stderr, "arm-cut: %v\n", err)
		return 1
	}
	return 0
}

func runDrive(dir string, n int, key, record, cut, gate, mode string) int {
	// Always release the trial. A stuck dial must not hold the kill file
	// until Fuss treats the run as a broken setup.
	defer func() {
		_ = os.WriteFile(filepath.Join(dir, "drive_done"), []byte("DONE\n"), 0o644)
	}()
	poll := &http.Client{Timeout: 300 * time.Millisecond}
	put := &http.Client{Timeout: 3 * time.Second}
	// An empty client file is the node still publishing its address. Giving
	// up on that read writes drive_done with no cut_now, and the trial ends
	// UNKNOWN.
	clients, ok := waitClients(dir, n, 5*time.Second)
	if !ok {
		return 1
	}
	// Wait until node 0 is leader and accepting. A loaded runner can miss
	// the first heartbeats; giving up here writes drive_done with no cut.
	deadline := time.Now().Add(8 * time.Second)
	for {
		resp, err := poll.Get("http://" + clients[0] + "/leader")
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.TrimSpace(string(b)) == "0" {
				break
			}
		}
		if time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "drive: node 0 not leader")
			return 1
		}
		time.Sleep(20 * time.Millisecond)
	}

	rec := openRecorder()
	// Retry a refused replicate. Under load one follower dial can miss, and
	// the cut file is written only after the ack. Giving up on the first
	// miss ends the trial with no partition.
	var status int
	var err error
	deadline = time.Now().Add(5 * time.Second)
	for {
		req, reqErr := http.NewRequest(http.MethodPut, "http://"+clients[0]+"/k/"+key, strings.NewReader("v"))
		if reqErr != nil {
			err = reqErr
			break
		}
		var resp *http.Response
		resp, err = put.Do(req)
		status = 0
		if resp != nil {
			status = resp.StatusCode
			resp.Body.Close()
		}
		if err == nil && status == 200 {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	rec.start("w1", "write", key, "v", "")
	rec.end("w1", "write", observeHTTP(err, status), "", errText(err), false)
	if err != nil || status != 200 {
		fmt.Fprintf(os.Stderr, "drive: PUT failed: %v status %d\n", err, status)
		return 1
	}
	if record != "" {
		f, err := os.OpenFile(record, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err == nil {
			fmt.Fprintf(f, "ack %s\n", key)
			f.Close()
		}
	}
	_ = os.WriteFile(cut, []byte("NOW\n"), 0o644)
	// Bug mode must not release replication until Fuss has applied the cut.
	// The applied file is that evidence; a sleep is not.
	if err := waitIsolateApplied(dir, "node_0", 8*time.Second); err != nil {
		return 0
	}
	if mode == "bug" && gate != "" {
		_ = os.WriteFile(gate, []byte("GO\n"), 0o644)
	}
	return 0
}

type isolateApplied struct {
	Target       string `json:"target"`
	Direction    string `json:"direction"`
	LinksCut     int    `json:"links_cut"`
	LinksTotal   int    `json:"links_total"`
	TriggerFired bool   `json:"trigger_fired"`
	CutTime      string `json:"cut_time,omitempty"`
}

func waitIsolateApplied(dir, target string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if doc, err := readIsolateApplied(dir); err == nil && appliedOK(doc, target) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("cut not applied")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func readIsolateApplied(dir string) (isolateApplied, error) {
	b, err := os.ReadFile(filepath.Join(dir, "isolate_applied.json"))
	if err != nil {
		return isolateApplied{}, err
	}
	var doc isolateApplied
	if err := json.Unmarshal(b, &doc); err != nil {
		return isolateApplied{}, err
	}
	return doc, nil
}

func appliedOK(doc isolateApplied, target string) bool {
	return doc.TriggerFired && doc.LinksCut > 0 && doc.Target == target
}

// runVerifyHistory records the post-cut read, then asks Porcupine whether
// that client history is linearizable. The cut is not an input to that
// answer. Fuss reports the experiment UNKNOWN when it cannot verify the cut,
// even if this line says the history is legal.
func runVerifyHistory(dir string, n int, key, initial, schedule string) int {
	report := func(prefix string) int {
		saved := writeSavedHistory(dir)
		if schedule != "" {
			fmt.Print(scheduleCheck(saved, initial, schedule))
			return 0
		}
		if prefix != "" {
			fmt.Printf("%stranslation effect=optional bound=open\n%s", prefix, saved)
			return 0
		}
		fmt.Print(formatHistoryCheck(saved, initial))
		return 0
	}
	rec := openRecorder(filepath.Join(dir, "client.jsonl"))
	clients := make([]string, n)
	for i := 0; i < n; i++ {
		b, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("node%d", i), "client"))
		if err != nil {
			return report("history unknown reason=no_client\n")
		}
		clients[i] = strings.TrimSpace(string(b))
	}
	deadline := time.Now().Add(8 * time.Second)
	newLead := -1
	for time.Now().Before(deadline) && newLead < 0 {
		for i := 1; i < n; i++ {
			id, err := leaderID(clients[i])
			if err == nil && id == i {
				newLead = i
				break
			}
		}
		if newLead < 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if newLead < 1 {
		return report("history unknown reason=no_read\n")
	}
	httpClient := &http.Client{Timeout: 2 * time.Second}
	from := fmt.Sprintf("node_%d", newLead)
	rec.start("r1", "read", key, "", from)
	resp, err := httpClient.Get("http://" + clients[newLead] + "/k/" + key)
	var status int
	var body string
	if err == nil {
		status = resp.StatusCode
		b, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if rerr != nil {
			err = rerr
		} else {
			body = string(b)
		}
	}
	obs := observeHTTP(err, status)
	readValue := ""
	missing := false
	if obs == "ok" && status == http.StatusOK {
		readValue = strings.TrimSpace(body)
	}
	if obs == "ok" && status == http.StatusNotFound {
		missing = true
	}
	rec.end("r1", "read", obs, readValue, errText(err), missing)
	if schedule == "" && obs != "ok" {
		return report(fmt.Sprintf("history unknown reason=read_%s\n", obs))
	}
	return report("")
}

func runVerify(dir string, n int, key, cutNode, readFault string, porcupineOn bool, initial, schedule string) int {
	if porcupineOn {
		return runVerifyHistory(dir, n, key, initial, schedule)
	}
	defer writeSavedHistory(dir)
	if cutNode == "" {
		cutNode = "node_0"
	}
	doc, err := readIsolateApplied(dir)
	if err != nil || !appliedOK(doc, cutNode) {
		fmt.Println("UNKNOWN reason=cut_not_applied")
		return 0
	}
	if readFault == "refused" {
		// The refused dial is the observation. It does not need the new
		// leader, and it must not be a privileged port: a drop rule there
		// waits out the client timeout instead of refusing.
		fmt.Println(refusedReadLine())
		return 0
	}
	clients := make([]string, n)
	for i := 0; i < n; i++ {
		b, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("node%d", i), "client"))
		if err != nil {
			fmt.Println("UNKNOWN reason=no_client")
			return 0
		}
		clients[i] = strings.TrimSpace(string(b))
	}
	// The surviving leader is a node other than the isolated one that reports itself.
	deadline := time.Now().Add(8 * time.Second)
	newLead := -1
	for time.Now().Before(deadline) && newLead < 0 {
		for i := 1; i < n; i++ {
			id, err := leaderID(clients[i])
			if err == nil && id == i {
				newLead = i
				break
			}
		}
		if newLead < 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if newLead < 1 {
		fmt.Println("UNKNOWN reason=no_new_leader")
		return 0
	}
	client := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + clients[newLead] + "/k/" + key
	from := fmt.Sprintf("node_%d", newLead)
	rec := openRecorder()
	rec.start("r1", "read", key, "", from)
	resp, err := client.Get(url)
	var status int
	var body string
	if err == nil {
		status = resp.StatusCode
		b, rerr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		if rerr != nil {
			err = rerr
		} else {
			body = string(b)
		}
	}
	obs := observeHTTP(err, status)
	readValue := ""
	missing := false
	if obs == "ok" && status == http.StatusOK {
		readValue = strings.TrimSpace(body)
	}
	if obs == "ok" && status == http.StatusNotFound {
		missing = true
	}
	rec.end("r1", "read", obs, readValue, errText(err), missing)
	kind, reason := classifyRead(status, body, err, "v")
	fmt.Println(verifyLine(kind, reason, newLead, key))
	return 0
}

// refusedReadLine is a dial of a port that just stopped listening.
// A transport failure is UNKNOWN reason=read_error, never a lost write.
func refusedReadLine() string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "UNKNOWN reason=read_error"
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return "UNKNOWN reason=read_error"
	}
	_ = c.Close()
	return "UNKNOWN reason=read_unexpected"
}

func leaderID(client string) (int, error) {
	c := &http.Client{Timeout: time.Second}
	resp, err := c.Get("http://" + client + "/leader")
	if err != nil {
		return -1, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	if err != nil {
		return -1, err
	}
	if resp.StatusCode != http.StatusOK {
		return -1, fmt.Errorf("status %d", resp.StatusCode)
	}
	return strconv.Atoi(strings.TrimSpace(string(b)))
}

// classifyRead distinguishes a missing value from a failed query.
// kind is pass, lost, or unknown. A non-nil err, or any status other than
// 200 or 404, is unknown with reason read_error.
func classifyRead(status int, body string, err error, want string) (kind, reason string) {
	if err != nil {
		return "unknown", "read_error"
	}
	switch status {
	case http.StatusNotFound:
		return "lost", ""
	case http.StatusOK:
		if strings.TrimSpace(body) != want {
			return "unknown", "read_unexpected"
		}
		return "pass", ""
	default:
		return "unknown", "read_error"
	}
}

func verifyLine(kind, reason string, node int, key string) string {
	switch kind {
	case "pass":
		return fmt.Sprintf("PASS read_from=node_%d leader=self after_cut=yes key=%s", node, key)
	case "lost":
		return fmt.Sprintf("LOST WRITE read_from=node_%d leader=self after_cut=yes value_missing=yes key=%s", node, key)
	default:
		if reason == "" {
			reason = "unspecified"
		}
		return "UNKNOWN reason=" + reason
	}
}
