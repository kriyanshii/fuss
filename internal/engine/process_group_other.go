//go:build !linux

package engine

// processGroupOnlyZombies is unused off Linux. The caller falls back to
// kill(-pid, 0).
func processGroupOnlyZombies(pid int) (gone bool, inspected bool) {
	return false, false
}
