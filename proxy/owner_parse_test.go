package proxy

import (
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestOwnerAddressValidation(t *testing.T) {
	for _, addr := range []net.Addr{
		nil, (*net.TCPAddr)(nil), &net.TCPAddr{Port: 65536},
		&net.UnixAddr{Name: "missing-port"}, &net.UnixAddr{Name: "host:bad"},
	} {
		if _, err := OwnerPID(addr, nil); err == nil {
			t.Errorf("OwnerPID(%v) accepted an invalid address", addr)
		}
	}
	if got, err := addrPort(&net.UDPAddr{IP: net.IPv6loopback, Port: 4123}); err != nil || got != 4123 {
		t.Errorf("addrPort returned %d, %v", got, err)
	}
	if got := normalizePIDs([]int{-1, 42, 0, 7, 42}); !slices.Equal(got, []int{42, 7}) {
		t.Errorf("normalized PIDs = %v", got)
	}
	if _, err := oneOwner([]int{42, 7}, 4123); err == nil || !strings.Contains(err.Error(), "[7 42]") {
		t.Errorf("ambiguous ownership error = %v", err)
	}
}

func TestScanProcNetIgnoresUnusableRows(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "tcp")
	const rows = `sl local_address rem_address st tx_queue tr retrnsmt uid timeout inode
0: 0100007F:101B 0100007F:1250 01 0 0 0 501 0 1234
1: 0100007F:1250 0100007F:101B 01 0 0 0 501 0 9999
2: 0100007F:101B 0100007F:1250 06 0 0 0 501 0 0
3: 0100007F:ZZZZ 0100007F:1250 01 0 0 0 501 0 9998
4: incomplete
5: 0100007F:101B 0100007F:1250 01 0 0 0 501 0 bad
`
	if err := os.WriteFile(path, []byte(rows), 0o600); err != nil {
		t.Fatal(err)
	}
	inodes := make(map[uint64]struct{})
	if got, err := scanProcNet(path, 4123, inodes); err != nil || got != 1 {
		t.Fatalf("scanProcNet = %d, %v", got, err)
	}
	if _, ok := inodes[1234]; !ok || len(inodes) != 1 {
		t.Errorf("matching inodes = %v", inodes)
	}
	if got, err := scanProcNet(filepath.Join(dir, "missing"), 4123, inodes); err != nil || got != -1 {
		t.Errorf("missing table = %d, %v", got, err)
	}
	if _, err := scanProcNet(dir, 4123, inodes); err == nil {
		t.Error("reading a directory as a socket table succeeded")
	}
}

func TestOwnersFromLsofMatchesLocalPortAndFiltersPIDs(t *testing.T) {
	const listing = `COMMAND PID USER FD TYPE DEVICE SIZE/OFF NODE NAME
target 42 user 4u IPv6 dev 0t0 TCP [::1]:4123->[::1]:6000 (ESTABLISHED)
target 42 user 5u IPv4 dev 0t0 TCP 127.0.0.1:4123->127.0.0.1:6001 (ESTABLISHED)
target 7 user 6u IPv4 dev 0t0 TCP 127.0.0.1:6000->127.0.0.1:4123 (ESTABLISHED)
target 7 user 7u IPv4 dev 0t0 TCP 127.0.0.1:4123 (LISTEN)
target 7 user 8u IPv4 dev 0t0 TCP invalid->127.0.0.1:6001 (ESTABLISHED)
target 7 user 9u IPv4 dev 0t0 TCP 127.0.0.1:bad->127.0.0.1:6001 (ESTABLISHED)
other 99 user 4u IPv4 dev 0t0 TCP 127.0.0.1:4123->127.0.0.1:6002 (ESTABLISHED)
`
	if got := ownersFromLsof(listing, 4123, []int{7, 42}); !slices.Equal(got, []int{42}) {
		t.Fatalf("owners = %v, want [42]", got)
	}
}

func TestSocketInodeRejectsNonSocketDescriptors(t *testing.T) {
	for _, link := range []string{"/tmp/log", "socket:[x]", "socket:[0]"} {
		if _, ok := socketInode(link); ok {
			t.Errorf("accepted %q as a socket descriptor", link)
		}
	}
	if got, ok := socketInode("socket:[1234]"); !ok || got != 1234 {
		t.Errorf("socket inode = %d, %v", got, ok)
	}
}
