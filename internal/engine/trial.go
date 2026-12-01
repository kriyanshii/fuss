package engine

import (
	"cmp"
	"fmt"
	"path/filepath"
	"slices"
	"time"
)

// PropertyOutcome is one property on one trial. Hit means the always or
// eventually check passed, or the sometimes condition was observed.
type PropertyOutcome struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	Hit  bool   `json:"hit"`
	Note string `json:"note,omitempty"`
}

// failedBundleSeedDir is the directory for one non-PASS seed.
// A PASS trial returns an empty path so the caller writes nothing.
func failedBundleSeedDir(root string, seed int64, verdict string) string {
	if root == "" || verdict == "PASS" {
		return ""
	}
	return filepath.Join(root, fmt.Sprintf("seed-%d", seed))
}

// nemesisFireCount is how many actions fit in duration, starting at the
// opening of the window and then every interval, while the offset is still
// inside the window. The count does not depend on how long an action takes.
func nemesisFireCount(duration, interval time.Duration) int {
	if duration <= 0 {
		return 0
	}
	if interval <= 0 {
		return 1
	}
	n := 0
	for t := time.Duration(0); t < duration; t += interval {
		n++
		if n > 1_000_000 {
			break
		}
	}
	return n
}

// scheduleNemesis waits out warmup, fires a planned action at each interval,
// then calls recover at the end of duration. quiet is slept after recover and
// before ready, which is the last step before checks.
func scheduleNemesis(warmup, duration, interval, quiet time.Duration, fires int, fire func(int), recover func(), ready func()) (quietStart, quietEnd time.Time) {
	if warmup > 0 {
		time.Sleep(warmup)
	}
	window := time.Now()
	for i := 0; i < fires; i++ {
		due := window
		if interval > 0 {
			due = window.Add(time.Duration(i) * interval)
		}
		if wait := time.Until(due); wait > 0 {
			time.Sleep(wait)
		}
		if fire != nil {
			fire(i)
		}
	}
	if wait := time.Until(window.Add(duration)); wait > 0 {
		time.Sleep(wait)
	}
	if recover != nil {
		recover()
	}
	quietStart = time.Now()
	if quiet > 0 {
		time.Sleep(quiet)
	}
	quietEnd = time.Now()
	if ready != nil {
		ready()
	}
	return quietStart, quietEnd
}

// scheduleFixedNemesis fires events at timestamp_ns from origin, then waits
// until windowEnd (warmup plus duration) before recover, quiet, and ready.
// Recovery is not one of events. The caller still runs it here.
func scheduleFixedNemesis(origin time.Time, windowEnd, quiet time.Duration, events []NemesisEvent, fire func(NemesisEvent), recover func(), ready func()) (quietStart, quietEnd time.Time) {
	ordered := append([]NemesisEvent(nil), events...)
	slices.SortStableFunc(ordered, func(a, b NemesisEvent) int {
		return cmp.Compare(a.TimestampNS, b.TimestampNS)
	})
	for _, ev := range ordered {
		due := origin.Add(time.Duration(ev.TimestampNS))
		if wait := time.Until(due); wait > 0 {
			time.Sleep(wait)
		}
		if fire != nil {
			fire(ev)
		}
	}
	if wait := time.Until(origin.Add(windowEnd)); wait > 0 {
		time.Sleep(wait)
	}
	if recover != nil {
		recover()
	}
	quietStart = time.Now()
	if quiet > 0 {
		time.Sleep(quiet)
	}
	quietEnd = time.Now()
	if ready != nil {
		ready()
	}
	return quietStart, quietEnd
}
