package engine

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// errTimedOut is returned when a ready check or exec_op outlives its deadline.
var errTimedOut = errors.New("timed out")

// kill sends SIGKILL to the process. A process that already exited is not an error.
func kill(cmd *exec.Cmd) error {
	err := signalTopologyCmd(cmd, syscall.SIGKILL)
	if errors.Is(err, os.ErrProcessDone) || errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

// trialCommand cancels a shell and any children in its process group.
func trialCommand(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return kill(cmd) }
	cmd.WaitDelay = 250 * time.Millisecond
	return cmd
}

func waitTrialCommand(cmd *exec.Cmd) error {
	err := cmd.Wait()
	if cmd.SysProcAttr != nil && cmd.SysProcAttr.Setpgid {
		_ = kill(cmd)
	}
	return err
}

// diedOfKill reports whether a waited-for process was ended by SIGKILL.
// Signal succeeding is not proof: an exited but unreaped process accepts it.
func diedOfKill(cmd *exec.Cmd) bool {
	if cmd == nil || cmd.ProcessState == nil {
		return false
	}
	ws, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
	return ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL
}

// pickWeighted chooses an index with probability proportional to weights.
// Non-positive weights are skipped. The draw comes from r, never the global generator.
func pickWeighted(r *rand.Rand, weights []int) int {
	total := 0
	for _, w := range weights {
		if w > 0 {
			total += w
		}
	}
	if total <= 0 || r == nil {
		return 0
	}
	pick := r.Intn(total)
	for i, w := range weights {
		if w <= 0 {
			continue
		}
		if pick < w {
			return i
		}
		pick -= w
	}
	return len(weights) - 1
}

// pickNodeIndex chooses a node index in [0, n).
func pickNodeIndex(r *rand.Rand, n int) int {
	if n <= 1 || r == nil {
		return 0
	}
	return r.Intn(n)
}

// pickMinority shuffles node indexes with r and returns the smaller half.
// A cluster of one node has no minority. The caller sorts for display.
func pickMinority(r *rand.Rand, n int) []int {
	if n <= 1 {
		return nil
	}
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	if r != nil {
		r.Shuffle(len(idx), func(i, j int) { idx[i], idx[j] = idx[j], idx[i] })
	}
	minorN := n / 2
	out := make([]int, minorN)
	copy(out, idx[:minorN])
	return out
}

// deriveRand returns a generator whose seed is one draw from r.
// Each proxy link stores its own generator, so degraded jitter cannot race the scheduler.
func deriveRand(r *rand.Rand) *rand.Rand {
	if r == nil {
		return nil
	}
	return rand.New(rand.NewSource(r.Int63()))
}

// runWithin runs cmd and kills it if it outlives timeout.
func runWithin(cmd *exec.Cmd, timeout time.Duration) error {
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- waitTrialCommand(cmd) }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		_ = kill(cmd)
		<-done
		return fmt.Errorf("still running after %v: %w", timeout, errTimedOut)
	}
}

// appendToFile appends content, creating the file if it does not exist.
func appendToFile(path, content string) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(content)
	return err
}
