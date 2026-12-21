// Package regressions loads and validates a pinned-seed regression manifest
// and verifies lock_files SHA-256 digests before any trial runs.
package regressions

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

const supportedVersion = 1

// Manifest is a validated regressions file. Scenario and lock paths are
// resolved relative to the manifest directory and cleaned.
type Manifest struct {
	Path    string
	Dir     string
	Entries []Entry
}

// Entry is one pinned (scenario, seed) check.
type Entry struct {
	ID               string
	Scenario         string
	ResolvedScenario string
	Seed             int64
	ExpectedVerdict  string
	ExpectedLabel    string
	LockFiles        []LockFile
}

// LockFile is one SHA-256 pin. Path is the cleaned resolved filesystem path.
type LockFile struct {
	Path         string
	SHA256       string
	ResolvedPath string
}

type rawManifest struct {
	Version int        `yaml:"version"`
	Entries []rawEntry `yaml:"entries"`
}

type rawEntry struct {
	ID              string        `yaml:"id"`
	Scenario        string        `yaml:"scenario"`
	Seed            int64         `yaml:"seed"`
	ExpectedVerdict string        `yaml:"expected_verdict"`
	ExpectedLabel   string        `yaml:"expected_label"`
	LockFiles       []rawLockFile `yaml:"lock_files"`
}

type rawLockFile struct {
	Path   string `yaml:"path"`
	SHA256 string `yaml:"sha256"`
}

// Load reads path, validates the schema, resolves files relative to the
// manifest directory, and checks that every locked file exists and is readable.
func Load(path string) (*Manifest, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("-regressions requires a manifest path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("regressions %s: %w", path, err)
	}
	abs = filepath.Clean(abs)
	data, err := os.ReadFile(abs)
	if err != nil {
		return nil, fmt.Errorf("regressions %s: %w", path, err)
	}
	var raw rawManifest
	if err := unmarshalStrictYAML(data, &raw); err != nil {
		return nil, fmt.Errorf("regressions %s: %w", path, err)
	}
	if raw.Version != supportedVersion {
		return nil, fmt.Errorf("regressions %s: unsupported version %d (want %d)", path, raw.Version, supportedVersion)
	}
	if len(raw.Entries) == 0 {
		return nil, fmt.Errorf("regressions %s: entries is empty", path)
	}

	dir := filepath.Clean(filepath.Dir(abs))
	out := &Manifest{Path: abs, Dir: dir, Entries: make([]Entry, 0, len(raw.Entries))}
	seenID := make(map[string]struct{}, len(raw.Entries))
	lockHash := make(map[string]string)

	for i, item := range raw.Entries {
		id := strings.TrimSpace(item.ID)
		if id == "" {
			return nil, fmt.Errorf("regressions %s: entries[%d]: id is empty", path, i)
		}
		if _, dup := seenID[id]; dup {
			return nil, fmt.Errorf("regressions %s: duplicate id %q", path, id)
		}
		seenID[id] = struct{}{}

		scenario := strings.TrimSpace(item.Scenario)
		if scenario == "" {
			return nil, fmt.Errorf("regressions %s: entry %q: scenario is empty", path, id)
		}
		verdict := strings.TrimSpace(item.ExpectedVerdict)
		if verdict == "" {
			return nil, fmt.Errorf("regressions %s: entry %q: expected_verdict is empty", path, id)
		}
		if len(item.LockFiles) == 0 {
			return nil, fmt.Errorf("regressions %s: entry %q: lock_files is missing", path, id)
		}

		resolvedScenario := resolveAgainst(dir, scenario)
		entry := Entry{
			ID:               id,
			Scenario:         scenario,
			ResolvedScenario: resolvedScenario,
			Seed:             item.Seed,
			ExpectedVerdict:  verdict,
			ExpectedLabel:    item.ExpectedLabel,
			LockFiles:        make([]LockFile, 0, len(item.LockFiles)),
		}

		lockedScenario := false
		seenLock := make(map[string]struct{}, len(item.LockFiles))
		for j, lock := range item.LockFiles {
			lockPath := strings.TrimSpace(lock.Path)
			if lockPath == "" {
				return nil, fmt.Errorf("regressions %s: entry %q: lock_files[%d]: path is empty", path, id, j)
			}
			sum := strings.TrimSpace(lock.SHA256)
			if err := validateSHA256(sum); err != nil {
				return nil, fmt.Errorf("regressions %s: entry %q: lock_files[%d]: %w", path, id, j, err)
			}
			resolved := resolveAgainst(dir, lockPath)
			if _, dup := seenLock[resolved]; dup {
				return nil, fmt.Errorf("regressions %s: entry %q: duplicate lock_files path %s", path, id, resolved)
			}
			seenLock[resolved] = struct{}{}
			if resolved == resolvedScenario {
				lockedScenario = true
			}
			if prev, ok := lockHash[resolved]; ok && !strings.EqualFold(prev, sum) {
				return nil, fmt.Errorf("regressions %s: lock_files path %s has conflicting sha256 values", path, resolved)
			}
			lockHash[resolved] = sum
			if err := readableFile(resolved); err != nil {
				return nil, fmt.Errorf("regressions %s: entry %q: lock file %s: %w", path, id, resolved, err)
			}
			entry.LockFiles = append(entry.LockFiles, LockFile{
				Path:         lockPath,
				SHA256:       sum,
				ResolvedPath: resolved,
			})
		}
		if !lockedScenario {
			return nil, fmt.Errorf("regressions %s: entry %q: lock_files must include scenario %s", path, id, resolvedScenario)
		}
		if err := readableFile(resolvedScenario); err != nil {
			return nil, fmt.Errorf("regressions %s: entry %q: scenario %s: %w", path, id, resolvedScenario, err)
		}
		out.Entries = append(out.Entries, entry)
	}
	return out, nil
}

func resolveAgainst(dir, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Clean(filepath.Join(dir, path))
}

func validateSHA256(sum string) error {
	if len(sum) != 64 {
		return fmt.Errorf("sha256 must be 64 hex characters")
	}
	decoded, err := hex.DecodeString(sum)
	if err != nil || len(decoded) != 32 {
		return fmt.Errorf("sha256 is not valid hex")
	}
	return nil
}

func readableFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.IsDir() {
		return fmt.Errorf("is a directory")
	}
	return nil
}

func unmarshalStrictYAML(data []byte, dst any) error {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(dst); err != nil {
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("empty YAML document")
		}
		return err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err == nil {
		return fmt.Errorf("multiple YAML documents are not supported")
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}
