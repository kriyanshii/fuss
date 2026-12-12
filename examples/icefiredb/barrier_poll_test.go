package icefiredb_test

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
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
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(pollPIDs(dir)) < 3 {
		time.Sleep(20 * time.Millisecond)
	}
	if got := pollPIDs(dir); len(got) != 3 {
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
	deadline = time.Now().Add(time.Second)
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

func pollPIDs(dir string) []int {
	out, err := exec.Command("ps", "-axww", "-o", "pid=,command=").Output()
	if err != nil {
		return nil
	}
	var pids []int
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.Contains(line, "--poll") || !strings.Contains(line, dir) {
			continue
		}
		fields := strings.Fields(line)
		pid, err := strconv.Atoi(fields[0])
		if err != nil {
			continue
		}
		pids = append(pids, pid)
	}
	return pids
}
