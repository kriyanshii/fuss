package icefiredb_test

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestStartBarrierPollerExitsWithParent(t *testing.T) {
	if _, err := exec.LookPath("perl"); err != nil {
		t.Fatal("perl is required to detach the poller")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "icefire")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexec sleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs("start-barrier.sh")
	if err != nil {
		t.Fatal(err)
	}
	ports := make([]string, 3)
	for i := range ports {
		ports[i] = freePort(t)
	}
	addrs := make([]string, 3)
	for i, port := range ports {
		addrs[i] = "127.0.0.1:" + port
	}
	var cmds []*exec.Cmd
	t.Cleanup(func() {
		for _, cmd := range cmds {
			if cmd.Process != nil {
				_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			}
		}
		for _, pid := range pollPIDs(dir) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	for i := 0; i < 3; i++ {
		args := []string{
			script, strconv.Itoa(i), dir, filepath.Join(dir, "data"), bin, ports[i],
			addrs[i], addrs[0], addrs[0], addrs[1], addrs[2],
		}
		cmd := exec.Command("/bin/sh", args...)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		cmds = append(cmds, cmd)
	}
	got := waitStablePollers(t, dir, 3, 3*time.Second)
	if len(got) != 3 {
		t.Fatalf("pollers before stop: %v", got)
	}
	for _, cmd := range cmds {
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
	}
	for _, cmd := range cmds {
		_ = cmd.Wait()
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && len(pollPIDs(dir)) > 0 {
		time.Sleep(20 * time.Millisecond)
	}
	if got := pollPIDs(dir); len(got) != 0 {
		t.Fatalf("orphaned --poll processes: %v", got)
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return strconv.Itoa(port)
}

func waitStablePollers(t *testing.T, dir string, want int, timeout time.Duration) []int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last []int
	stable := 0
	for time.Now().Before(deadline) {
		got := pollPIDs(dir)
		if len(got) == want && samePIDs(last, got) {
			stable++
			if stable >= 3 {
				return got
			}
		} else {
			stable = 0
			if len(got) == want {
				stable = 1
			}
		}
		last = got
		time.Sleep(20 * time.Millisecond)
	}
	return pollPIDs(dir)
}

func samePIDs(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func pollPIDs(dir string) []int {
	out, err := exec.Command("ps", "-axww", "-o", "pid=,ppid=,command=").Output()
	if err != nil {
		return nil
	}
	type proc struct {
		pid  int
		ppid int
	}
	var matched []proc
	for _, line := range strings.Split(string(out), "\n") {
		pid, ppid, cmd, ok := parsePS(line)
		if !ok || !isPoller(cmd, dir) {
			continue
		}
		matched = append(matched, proc{pid: pid, ppid: ppid})
	}
	parents := make(map[int]bool, len(matched))
	for _, p := range matched {
		parents[p.pid] = true
	}
	var pids []int
	for _, p := range matched {
		if parents[p.ppid] {
			continue
		}
		pids = append(pids, p.pid)
	}
	sort.Ints(pids)
	return pids
}

func parsePS(line string) (pid, ppid int, cmd string, ok bool) {
	fields := strings.Fields(line)
	if len(fields) < 3 {
		return 0, 0, "", false
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		return 0, 0, "", false
	}
	ppid, err = strconv.Atoi(fields[1])
	if err != nil {
		return 0, 0, "", false
	}
	return pid, ppid, strings.Join(fields[2:], " "), true
}

func isPoller(cmd, dir string) bool {
	if strings.Contains(cmd, "perl") {
		return false
	}
	if !strings.Contains(cmd, "--poll") || !strings.Contains(cmd, dir) {
		return false
	}
	if !strings.Contains(cmd, "start-barrier.sh") {
		return false
	}
	fields := strings.Fields(cmd)
	if len(fields) == 0 {
		return false
	}
	return fields[0] == "/bin/sh" || strings.HasSuffix(fields[0], "/sh")
}
