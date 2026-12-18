package engine

import (
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"syscall"
	"time"
)

const (
	// Allocate dynamic topology and proxy ports strictly inside [20000, 32767]:
	//   - below Linux's default ip_local_port_range (32768-60999) and macOS's
	//     ephemeral range (49152-65535), preventing outbound client sockets
	//     from stealing a probed port before a child process calls bind()
	//   - within PostgreSQL signed int2 (SMALLINT <= 32767)
	//   - above common privileged and local service ports (< 20000)
	firstDynamicPort = 20000
	lastDynamicPort  = 32767
	dynamicPortCount = lastDynamicPort - firstDynamicPort + 1
)

// portLease represents an owned reservation of a single TCP port in a
// portAllocator. Releasing a stale or duplicate lease is a harmless no-op and
// cannot evict a newer owner's reservation for the same port number.
type portLease struct {
	port  int
	token uint64
	alloc *portAllocator
}

func (l portLease) release() {
	if l.alloc == nil || l.token == 0 {
		return
	}
	l.alloc.releaseLease(l)
}

// portAllocator hands out sub-ephemeral TCP ports on 127.0.0.1 using an
// in-process tokenized reservation table and a randomized ring cursor so
// concurrent -jobs trials and separate fuss processes do not collide.
type portAllocator struct {
	mu        sync.Mutex
	minPort   int
	maxPort   int
	cursor    int
	nextToken uint64
	reserved  map[int]uint64
}

func newPortAllocator(minPort, maxPort int) *portAllocator {
	a := &portAllocator{
		minPort:  minPort,
		maxPort:  maxPort,
		cursor:   minPort,
		reserved: make(map[int]uint64),
	}
	if maxPort >= minPort && minPort > 0 {
		span := uint64(maxPort - minPort + 1)
		a.cursor = minPort + int(randomPortSeed()%span)
	}
	return a
}

// randomPortSeed picks an independent starting cursor offset without drawing
// from the trial RNG or math/rand's global source.
func randomPortSeed() uint64 {
	var buf [8]byte
	if _, err := cryptorand.Read(buf[:]); err == nil {
		return binary.LittleEndian.Uint64(buf[:])
	}
	return uint64(time.Now().UnixNano()) ^ uint64(os.Getpid())
}

func isIPv6Unavailable(err error) bool {
	return errors.Is(err, syscall.EADDRNOTAVAIL) ||
		errors.Is(err, syscall.EAFNOSUPPORT) ||
		errors.Is(err, syscall.EPROTONOSUPPORT)
}

// allocListener probes and binds a free TCP port inside [minPort, maxPort],
// recording a tokenized lease until release is called. Callers must close the
// returned listener (or transfer it to proxy.Link.StartListener) and release
// the lease on teardown.
func (a *portAllocator) allocListener() (portLease, net.Listener, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.minPort <= 0 || a.maxPort < a.minPort {
		return portLease{}, nil, fmt.Errorf("invalid dynamic port range %d-%d", a.minPort, a.maxPort)
	}
	span := a.maxPort - a.minPort + 1
	for range span {
		port := a.cursor
		a.cursor++
		if a.cursor > a.maxPort {
			a.cursor = a.minPort
		}
		if _, used := a.reserved[port]; used {
			continue
		}
		portStr := strconv.Itoa(port)
		ln, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", portStr))
		if errors.Is(err, syscall.EADDRINUSE) {
			continue
		}
		if err != nil {
			return portLease{}, nil, err
		}
		// Also probe IPv6 loopback so targets binding wildcard :<port> or
		// localhost:<port> do not collide with an IPv6-only listener.
		ln6, err6 := net.Listen("tcp6", net.JoinHostPort("::1", portStr))
		if err6 == nil {
			_ = ln6.Close()
		} else if errors.Is(err6, syscall.EADDRINUSE) {
			_ = ln.Close()
			continue
		} else if !isIPv6Unavailable(err6) {
			_ = ln.Close()
			return portLease{}, nil, err6
		}
		a.nextToken++
		tok := a.nextToken
		a.reserved[port] = tok
		return portLease{port: port, token: tok, alloc: a}, ln, nil
	}
	return portLease{}, nil, fmt.Errorf("no free dynamic port in %d-%d (%d reserved)", a.minPort, a.maxPort, len(a.reserved))
}

func (a *portAllocator) reserveFixed(ports []int) ([]portLease, error) {
	if len(ports) == 0 {
		return nil, nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	seen := make(map[int]struct{}, len(ports))
	for _, port := range ports {
		if _, dup := seen[port]; dup {
			return nil, fmt.Errorf("topology: duplicate fixed port %d", port)
		}
		if _, used := a.reserved[port]; used {
			return nil, fmt.Errorf("topology: port %d is already reserved", port)
		}
		seen[port] = struct{}{}
	}
	leases := make([]portLease, len(ports))
	for i, port := range ports {
		a.nextToken++
		tok := a.nextToken
		a.reserved[port] = tok
		leases[i] = portLease{port: port, token: tok, alloc: a}
	}
	return leases, nil
}

func (a *portAllocator) releaseLease(l portLease) {
	if l.token == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if cur, ok := a.reserved[l.port]; ok && cur == l.token {
		delete(a.reserved, l.port)
	}
}

func (a *portAllocator) releaseLeases(leases []portLease) {
	if len(leases) == 0 {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, l := range leases {
		if l.token == 0 {
			continue
		}
		if cur, ok := a.reserved[l.port]; ok && cur == l.token {
			delete(a.reserved, l.port)
		}
	}
}

func (a *portAllocator) reservedCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.reserved)
}

func (a *portAllocator) isReserved(port int) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	_, ok := a.reserved[port]
	return ok
}

var defaultPortAllocator = newPortAllocator(firstDynamicPort, lastDynamicPort)

// freePort skips reserved ports before binding inside [20000, 32767]. A
// kernel-selected :0 port could land inside the OS ephemeral range or collide
// with a reserved port while another node is starting or restarting.
func freePort() (portLease, net.Listener, error) {
	return defaultPortAllocator.allocListener()
}

func releasePortLeases(leases []portLease) {
	if len(leases) == 0 {
		return
	}
	var def []portLease
	var byAlloc map[*portAllocator][]portLease
	for _, l := range leases {
		if l.token == 0 {
			continue
		}
		if l.alloc == nil || l.alloc == defaultPortAllocator {
			def = append(def, l)
			continue
		}
		if byAlloc == nil {
			byAlloc = make(map[*portAllocator][]portLease)
		}
		byAlloc[l.alloc] = append(byAlloc[l.alloc], l)
	}
	if len(def) > 0 {
		defaultPortAllocator.releaseLeases(def)
	}
	for alloc, group := range byAlloc {
		alloc.releaseLeases(group)
	}
}
