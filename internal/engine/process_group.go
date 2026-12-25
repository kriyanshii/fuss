package engine

import (
	"fmt"
	"strconv"
	"strings"
)

// procStat is the subset of /proc/<pid>/stat needed to decide whether a
// process group still has a live member.
type procStat struct {
	state byte
	pgrp  int
}

// parseProcStat extracts state and pgrp from a /proc/<pid>/stat line.
// comm is bounded by the first '(' and the last ')' so names with spaces
// or parentheses cannot shift later fields. After ") ", field 0 is state
// and field 2 is pgrp.
func parseProcStat(data []byte) (state byte, pgrp int, err error) {
	end := strings.LastIndexByte(string(data), ')')
	if end < 0 || end+1 >= len(data) {
		return 0, 0, fmt.Errorf("proc stat: missing comm")
	}
	fields := strings.Fields(string(data[end+1:]))
	if len(fields) < 3 || fields[0] == "" {
		return 0, 0, fmt.Errorf("proc stat: short fields")
	}
	pgrp, err = strconv.Atoi(fields[2])
	if err != nil {
		return 0, 0, fmt.Errorf("proc stat: pgrp: %w", err)
	}
	return fields[0][0], pgrp, nil
}

func procStateGone(state byte) bool {
	return state == 'Z' || state == 'X' || state == 'x'
}

// processGroupOnlyZombiesFromStats reports whether every process with
// pgrp == pgid is a zombie or dead state. Unrelated groups are ignored.
// A group with no remaining members is treated as gone.
func processGroupOnlyZombiesFromStats(pgid int, stats []procStat) bool {
	for _, st := range stats {
		if st.pgrp != pgid {
			continue
		}
		if !procStateGone(st.state) {
			return false
		}
	}
	return true
}
