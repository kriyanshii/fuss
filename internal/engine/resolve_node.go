package engine

import (
	"net"
	"net/url"
	"strings"
)

// BuildAddrNodeIndex maps normalized client endpoints from evidence.topology
// to node ids. Nodes whose trimmed id is empty are skipped. Client addresses
// are indexed first. Client proxy addresses are indexed second and overwrite
// any overlap, so a proxy always wins. Peer addresses are not client targets.
func BuildAddrNodeIndex(nodes []TopologyNode) map[string]string {
	index := make(map[string]string)
	for _, n := range nodes {
		if strings.TrimSpace(n.ID) == "" {
			continue
		}
		if key, ok := canonicalEndpoint(n.ClientAddr); ok {
			index[key] = n.ID
		}
	}
	for _, n := range nodes {
		if strings.TrimSpace(n.ID) == "" {
			continue
		}
		if key, ok := canonicalEndpoint(n.ClientProxyAddr); ok {
			index[key] = n.ID
		}
	}
	return index
}

// ResolveTargetNodeID normalizes a workload target and returns the node id.
// An empty target, a comma-separated pool, or an address that is not in the
// index returns "".
func ResolveTargetNodeID(target string, index map[string]string) string {
	if len(index) == 0 {
		return ""
	}
	trimmed := strings.TrimSpace(target)
	if trimmed == "" || strings.Contains(trimmed, ",") {
		return ""
	}
	if key, ok := canonicalEndpoint(trimmed); ok {
		return index[key]
	}
	return index[trimmed]
}

// canonicalEndpoint trims a host:port or URL down to a canonical host:port.
// The host is lowercased and localhost becomes 127.0.0.1. [::1] stays in
// JoinHostPort form. A string with no port is not a canonical endpoint.
func canonicalEndpoint(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.Contains(raw, ",") {
		return "", false
	}
	hostport := raw
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			return "", false
		}
		hostport = u.Host
	}
	host, port, err := net.SplitHostPort(hostport)
	if err != nil {
		return "", false
	}
	host = strings.ToLower(host)
	if host == "localhost" {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port), true
}
