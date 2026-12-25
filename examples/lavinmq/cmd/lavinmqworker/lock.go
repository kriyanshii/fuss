package main

import (
	"fmt"
	"os"
	"syscall"
	"time"
)

const (
	verifyLockPoll    = 25 * time.Millisecond
	verifyLockTimeout = 30 * time.Second
)

// acquireVerifyLock takes an exclusive flock on path. The kernel drops the
// lock if the process exits, including SIGKILL. The returned unlock closes
// the file after LOCK_UN.
func acquireVerifyLock(path string, timeout time.Duration) (func(), error) {
	if path == "" {
		return nil, fmt.Errorf("lock file path is required")
	}
	if timeout <= 0 {
		timeout = verifyLockTimeout
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	deadline := time.Now().Add(timeout)
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() {
				_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
				_ = f.Close()
			}, nil
		}
		if err != syscall.EWOULDBLOCK && err != syscall.EAGAIN {
			_ = f.Close()
			return nil, err
		}
		if !time.Now().Before(deadline) {
			_ = f.Close()
			return nil, fmt.Errorf("timed out waiting for verify lock %s", path)
		}
		time.Sleep(verifyLockPoll)
	}
}
