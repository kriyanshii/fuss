//go:build linux

package engine

import (
	"errors"
	"os"
	"strconv"
	"syscall"
)

// processGroupOnlyZombies reports whether /proc shows that every member of
// process group pid is a zombie or already dead. inspected is false when
// /proc cannot be read, so the caller can fall back to kill(-pid, 0).
func processGroupOnlyZombies(pid int) (gone bool, inspected bool) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false, false
	}
	stats := make([]procStat, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if _, err := strconv.Atoi(name); err != nil {
			continue
		}
		data, err := os.ReadFile("/proc/" + name + "/stat")
		if err != nil {
			if os.IsNotExist(err) || errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ESRCH) {
				continue
			}
			return false, false
		}
		state, pgrp, err := parseProcStat(data)
		if err != nil {
			return false, false
		}
		stats = append(stats, procStat{state: state, pgrp: pgrp})
	}
	return processGroupOnlyZombiesFromStats(pid, stats), true
}
