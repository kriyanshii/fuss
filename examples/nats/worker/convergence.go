package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

type jszReport struct {
	AccountDetails []jszAccount `json:"account_details"`
	MetaCluster    *jszCluster  `json:"meta_cluster"`
}

type jszAccount struct {
	StreamDetail []jszStream `json:"stream_detail"`
}

type jszStream struct {
	Name    string      `json:"name"`
	Cluster *jszCluster `json:"cluster"`
}

type jszCluster struct {
	Leader      string       `json:"leader"`
	ClusterSize int          `json:"cluster_size"`
	Replicas    []jszReplica `json:"replicas"`
}

type jszReplica struct {
	Name    string `json:"name"`
	Current bool   `json:"current"`
	Offline bool   `json:"offline"`
}

// VerifyConvergence checks Raft leaders/replicas and every acknowledged key
// on all three NATS client endpoints. An empty ack log is a failure.
func VerifyConvergence(cfg Config, ackPath string, allowEmpty bool) (string, error) {
	if err := cfg.normalize(); err != nil {
		return "", err
	}
	if len(cfg.Endpoints) != 3 {
		return "", fmt.Errorf("want 3 nats endpoints, got %d", len(cfg.Endpoints))
	}
	if len(cfg.Monitors) != 3 {
		return "", fmt.Errorf("want 3 monitor endpoints, got %d", len(cfg.Monitors))
	}
	want, err := readAckLog(ackPath)
	if err != nil {
		if os.IsNotExist(err) && allowEmpty {
			return "OK acks=0 keys=0\n", nil
		}
		return "", err
	}
	if len(want) == 0 {
		if allowEmpty {
			return "OK acks=0 keys=0\n", nil
		}
		return "", fmt.Errorf("ack log %s has 0 acknowledged keys", ackPath)
	}

	leaders := make([]string, 3)
	leaderView := false
	for i, mon := range cfg.Monitors {
		leader, allCurrent, err := checkMonitor(mon, "KV_"+cfg.Bucket)
		if err != nil {
			return "", fmt.Errorf("monitor%d %s: %w", i, mon, err)
		}
		leaders[i] = leader
		if allCurrent {
			leaderView = true
		}
	}
	if leaders[0] == "" || leaders[0] != leaders[1] || leaders[1] != leaders[2] {
		return "", fmt.Errorf("raft stream leaders disagree: %q %q %q", leaders[0], leaders[1], leaders[2])
	}
	if !leaderView {
		return "", fmt.Errorf("no monitor reported every stream replica current")
	}

	var b strings.Builder
	var firstDigest string
	for i, ep := range cfg.Endpoints {
		got, err := readEndpointKeys(cfg, ep, want)
		if err != nil {
			return "", fmt.Errorf("endpoint%d %s: %w", i, ep, err)
		}
		digest := snapshotDigest(got)
		fmt.Fprintf(&b, "node%d keys=%d sha256=%s leader=%s\n", i, len(got), digest, leaders[i])
		if i == 0 {
			firstDigest = digest
		} else if digest != firstDigest {
			return "", fmt.Errorf("endpoint%d digest %s != endpoint0 digest %s", i, digest, firstDigest)
		}
		if err := compareSnapshots(want, got); err != nil {
			return "", fmt.Errorf("endpoint%d: %w", i, err)
		}
	}
	fmt.Fprintf(&b, "acks=%d\n", ackCount(ackPath))
	return b.String(), nil
}

func checkMonitor(addr, stream string) (string, bool, error) {
	url := addr
	if !strings.Contains(url, "://") {
		url = "http://" + url
	}
	url = strings.TrimRight(url, "/") + "/jsz?streams=true&raft=true"
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return "", false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", false, err
	}
	if resp.StatusCode != http.StatusOK {
		return "", false, fmt.Errorf("jsz http %d", resp.StatusCode)
	}
	var report jszReport
	if err := json.Unmarshal(body, &report); err != nil {
		return "", false, fmt.Errorf("jsz json: %w", err)
	}
	var found *jszStream
	for i := range report.AccountDetails {
		for j := range report.AccountDetails[i].StreamDetail {
			st := &report.AccountDetails[i].StreamDetail[j]
			if st.Name == stream {
				found = st
				break
			}
		}
	}
	if found == nil || found.Cluster == nil {
		return "", false, fmt.Errorf("stream %s missing from jsz", stream)
	}
	if strings.TrimSpace(found.Cluster.Leader) == "" {
		return "", false, fmt.Errorf("stream %s has no raft leader", stream)
	}
	allCurrent, err := replicasHealthy(found.Cluster.Leader, found.Cluster.Replicas)
	if err != nil {
		return "", false, err
	}
	if err := metaClusterHealthy(report.MetaCluster, 3); err != nil {
		return "", false, err
	}
	return found.Cluster.Leader, allCurrent, nil
}

// metaClusterHealthy requires a meta leader and the expected cluster size on
// every node. nats-server 2.12.1 omits meta_cluster.replicas on followers, so
// replica currency is checked only when that array is present.
func metaClusterHealthy(meta *jszCluster, expectedSize int) error {
	if meta == nil {
		return fmt.Errorf("meta raft: meta_cluster missing from jsz")
	}
	if strings.TrimSpace(meta.Leader) == "" {
		return fmt.Errorf("meta raft: meta_cluster has no leader")
	}
	if meta.ClusterSize != expectedSize {
		return fmt.Errorf("meta raft: cluster_size %d != %d", meta.ClusterSize, expectedSize)
	}
	if len(meta.Replicas) == 0 {
		return nil
	}
	for _, r := range meta.Replicas {
		if !r.Current {
			return fmt.Errorf("meta raft: replica %s not current", r.Name)
		}
	}
	return nil
}

// replicasHealthy accepts nats-server's observer-dependent JSZ view:
// the stream leader reports every peer current, while a follower reports
// the leader current and may report the other follower as not current.
func replicasHealthy(leader string, reps []jszReplica) (bool, error) {
	if len(reps) == 0 {
		return false, fmt.Errorf("no raft replicas reported")
	}
	allCurrent := true
	sawLeader := false
	for _, r := range reps {
		if r.Offline {
			return false, fmt.Errorf("replica %s offline", r.Name)
		}
		if r.Name == leader {
			sawLeader = true
			if !r.Current {
				return false, fmt.Errorf("leader replica %s not current", r.Name)
			}
		}
		if !r.Current {
			allCurrent = false
		}
	}
	if !sawLeader && !allCurrent {
		return false, fmt.Errorf("follower view missing current leader %s", leader)
	}
	return allCurrent, nil
}

func readEndpointKeys(cfg Config, endpoint string, want map[string]string) (map[string]string, error) {
	wcfg := cfg
	wcfg.Endpoints = []string{endpoint}
	wcfg.AckLog = ""
	w, err := NewWorker(wcfg)
	if err != nil {
		return nil, err
	}
	defer w.Close()
	if err := w.ensureConn(endpoint, 2*time.Second); err != nil {
		return nil, err
	}
	got := make(map[string]string, len(want))
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		entry, err := w.readKey(key, 2*time.Second)
		if err != nil {
			return nil, err
		}
		if !entry.Found {
			return nil, fmt.Errorf("missing key %s", key)
		}
		got[key] = entry.Value
	}
	return got, nil
}

func readAckLog(path string) (map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	want := map[string]string{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		key, val, ok := strings.Cut(line, " ")
		if !ok {
			return nil, fmt.Errorf("bad ack log line %q", line)
		}
		want[key] = val
	}
	return want, sc.Err()
}

func ackCount(path string) int {
	want, err := readAckLog(path)
	if err != nil {
		return 0
	}
	return len(want)
}

func snapshotDigest(got map[string]string) string {
	keys := make([]string, 0, len(got))
	for k := range got {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		fmt.Fprintf(h, "%s %s\n", k, got[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func compareSnapshots(want, got map[string]string) error {
	for k, v := range want {
		have, ok := got[k]
		if !ok {
			return fmt.Errorf("missing key %s", k)
		}
		if have != v {
			return fmt.Errorf("key %s value %q != ack %q", k, have, v)
		}
	}
	return nil
}
