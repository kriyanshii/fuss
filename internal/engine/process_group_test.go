package engine

import "testing"

func TestParseProcStat(t *testing.T) {
	tests := []struct {
		name      string
		stat      string
		wantState byte
		wantPgrp  int
		wantErr   bool
	}{
		{
			name:      "plain comm",
			stat:      "54307 (nats-server) S 1 54307 54307 0 -1 4194560 0 0 0 0 0 0 0 0 20 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
			wantState: 'S',
			wantPgrp:  54307,
		},
		{
			name:      "spaces in comm",
			stat:      "12 (nats worker) Z 1 54307 54307 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
			wantState: 'Z',
			wantPgrp:  54307,
		},
		{
			name:      "parentheses in comm",
			stat:      "13 (odd)name) D 1 99 99 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0",
			wantState: 'D',
			wantPgrp:  99,
		},
		{
			name:    "missing comm",
			stat:    "14 nats-server S 1 14",
			wantErr: true,
		},
		{
			name:    "short fields",
			stat:    "15 (short) S 1",
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state, pgrp, err := parseProcStat([]byte(tt.stat))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseProcStat(%q) err=nil, want error", tt.stat)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseProcStat(%q): %v", tt.stat, err)
			}
			if state != tt.wantState || pgrp != tt.wantPgrp {
				t.Fatalf("parseProcStat(%q) = (%q, %d), want (%q, %d)", tt.stat, state, pgrp, tt.wantState, tt.wantPgrp)
			}
		})
	}
}

func TestProcessGroupOnlyZombiesFromStats(t *testing.T) {
	const pgid = 54307
	tests := []struct {
		name  string
		stats []procStat
		gone  bool
	}{
		{
			name: "zombie-only group is gone",
			stats: []procStat{
				{state: 'Z', pgrp: pgid},
				{state: 'X', pgrp: pgid},
				{state: 'x', pgrp: pgid},
			},
			gone: true,
		},
		{
			name: "D member keeps waiting",
			stats: []procStat{
				{state: 'Z', pgrp: pgid},
				{state: 'D', pgrp: pgid},
			},
			gone: false,
		},
		{
			name: "S member keeps waiting",
			stats: []procStat{
				{state: 'Z', pgrp: pgid},
				{state: 'S', pgrp: pgid},
			},
			gone: false,
		},
		{
			name: "unrelated pgrps ignored",
			stats: []procStat{
				{state: 'Z', pgrp: pgid},
				{state: 'S', pgrp: 1},
				{state: 'D', pgrp: 99},
			},
			gone: true,
		},
		{
			name:  "empty snapshot is gone",
			stats: nil,
			gone:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := processGroupOnlyZombiesFromStats(pgid, tt.stats); got != tt.gone {
				t.Fatalf("processGroupOnlyZombiesFromStats(%d, %+v) = %t, want %t", pgid, tt.stats, got, tt.gone)
			}
		})
	}
}
