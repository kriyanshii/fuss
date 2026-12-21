package regressions

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"
)

// Mismatch is one lock_files digest that did not match the file on disk.
type Mismatch struct {
	Path     string
	Expected string
	Actual   string
}

// UniqueLocks returns every unique resolved lock path in first-seen order.
func (m *Manifest) UniqueLocks() []LockFile {
	if m == nil {
		return nil
	}
	seen := make(map[string]struct{})
	var out []LockFile
	for _, entry := range m.Entries {
		for _, lock := range entry.LockFiles {
			if _, ok := seen[lock.ResolvedPath]; ok {
				continue
			}
			seen[lock.ResolvedPath] = struct{}{}
			out = append(out, lock)
		}
	}
	return out
}

// VerifyLocks hashes every unique lock_files path. A missing or unreadable
// file is returned as err. Digest mismatches are returned in mismatches.
func VerifyLocks(m *Manifest) (mismatches []Mismatch, err error) {
	for _, lock := range m.UniqueLocks() {
		actual, hashErr := fileSHA256(lock.ResolvedPath)
		if hashErr != nil {
			return nil, fmt.Errorf("lock file %s: %w", lock.ResolvedPath, hashErr)
		}
		if !strings.EqualFold(actual, lock.SHA256) {
			mismatches = append(mismatches, Mismatch{
				Path:     lock.ResolvedPath,
				Expected: strings.ToLower(lock.SHA256),
				Actual:   actual,
			})
		}
	}
	return mismatches, nil
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
