package engine

import (
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// trackedProc is a child the trial started. waited is set by the goroutine
// that calls Cmd.Wait, which is what keeps the child from staying a zombie.
type trackedProc struct {
	cmd    *exec.Cmd
	waited bool
}

// procTracker is the process list for nemesis restarts. fatal reaps it on
// abort. procAudit is the zombie / stranded self-check for those PIDs.
type procTracker struct {
	mu    sync.Mutex
	procs map[int]*trackedProc
}

var trialProcs = newProcTracker()

func newProcTracker() *procTracker {
	return &procTracker{procs: map[int]*trackedProc{}}
}

func trackProc(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	trialProcs.track(cmd)
}

// noteRestartedProc registers a node the nemesis started again.
func noteRestartedProc(cmd *exec.Cmd) {
	trackProc(cmd)
}

func noteProcWaited(pid int) {
	trialProcs.noteWaited(pid)
}

func procWasWaited(pid int) bool {
	return trialProcs.wasWaited(pid)
}

func procTracked(pid int) bool {
	return trialProcs.tracked(pid)
}

func (p *procTracker) track(cmd *exec.Cmd) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.procs[cmd.Process.Pid] = &trackedProc{cmd: cmd}
}

func (p *procTracker) noteWaited(pid int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if tp, ok := p.procs[pid]; ok {
		tp.waited = true
	}
}

func (p *procTracker) wasWaited(pid int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	tp, ok := p.procs[pid]
	return ok && tp.waited
}

func (p *procTracker) tracked(pid int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.procs[pid]
	return ok
}

// reapTrackedProcs signals every child that has not been Waited.
// The goroutine blocked in Cmd.Wait reaps it. fatal calls this before exit
// so a restarted node is not left running.
func reapTrackedProcs() {
	trialProcs.reap()
}

func (p *procTracker) reap() {
	if p == nil {
		return
	}
	p.mu.Lock()
	var cmds []*exec.Cmd
	for _, tp := range p.procs {
		if tp != nil && !tp.waited && tp.cmd != nil && tp.cmd.Process != nil {
			cmds = append(cmds, tp.cmd)
		}
	}
	p.mu.Unlock()
	for _, cmd := range cmds {
		_ = kill(cmd)
	}
}

// guardControlProcs runs before the zombie and stranded self-checks so a
// restarted node from an aborted trial is not still in the process table.
func guardControlProcs() {
	reapTrackedProcs()
}

// procAudit reports tracked processes that are still running (stranded) or
// have exited without Wait (zombie).
func procAudit() error {
	return trialProcs.audit()
}

func (p *procTracker) audit() error {
	stranded, zombies := p.leftover()
	if len(stranded) == 0 && len(zombies) == 0 {
		return nil
	}
	return fmt.Errorf("stranded %v zombie %v", stranded, zombies)
}

func leftoverProcs() (stranded, zombies []int) {
	return trialProcs.leftover()
}

func (p *procTracker) leftover() (stranded, zombies []int) {
	if p == nil {
		return nil, nil
	}
	p.mu.Lock()
	var pids []int
	for pid, tp := range p.procs {
		if tp == nil || tp.waited {
			continue
		}
		pids = append(pids, pid)
	}
	p.mu.Unlock()
	for _, pid := range pids {
		alive, zombie := inspectProc(pid)
		if zombie {
			zombies = append(zombies, pid)
		} else if alive {
			stranded = append(stranded, pid)
		}
	}
	sort.Ints(stranded)
	sort.Ints(zombies)
	return stranded, zombies
}

func processAlive(pid int) bool {
	alive, zombie := inspectProc(pid)
	return alive || zombie
}

func inspectProc(pid int) (alive, zombie bool) {
	if pid <= 0 {
		return false, false
	}
	if err := syscall.Kill(pid, 0); err != nil {
		return false, false
	}
	out, err := exec.Command("ps", "-o", "state=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return true, false
	}
	st := strings.TrimSpace(string(out))
	if strings.Contains(st, "Z") {
		return false, true
	}
	if st == "" {
		return true, false
	}
	return true, false
}
