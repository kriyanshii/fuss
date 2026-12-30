package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/kriyanshii/fuss/internal/engine"
)

func TestREADMEToykvQuickstartCommand(t *testing.T) {
	body := readDoc(t, "README.md")
	want := "./fuss -target-config=examples/toykv/toykv.yaml -seed=1 -n=10 -json"
	if !strings.Contains(body, want) {
		t.Fatalf("README.md missing exact Step 1 invocation %q", want)
	}
}

func TestConfigDocumentsCatalogFaults(t *testing.T) {
	body := readDoc(t, "skills/fuss/CONFIG.md")
	for _, action := range engine.CatalogFaultActions() {
		if !strings.Contains(body, action) {
			t.Errorf("skills/fuss/CONFIG.md does not document catalog fault %q", action)
		}
	}
	if !strings.Contains(body, "graceful_stop") {
		t.Fatal("skills/fuss/CONFIG.md does not document graceful_stop")
	}
	if !strings.Contains(body, "grace_timeout") {
		t.Fatal("skills/fuss/CONFIG.md does not document grace_timeout")
	}
}

func TestSubcommandsDocumented(t *testing.T) {
	docs := []string{"README.md", "docs/cli.md", "docs/cli-and-faults.md", "skills/fuss/SKILL.md"}
	bodies := make([]string, len(docs))
	for i, path := range docs {
		bodies[i] = readDoc(t, path)
	}
	for _, cmd := range cliSubcommands {
		want := "fuss " + cmd
		for i, body := range bodies {
			if !strings.Contains(body, want) {
				t.Errorf("%s does not document %q", docs[i], want)
			}
		}
	}
}

func TestDocVersionPinsMatchChangelog(t *testing.T) {
	latest := latestRelease(t, readDoc(t, "CHANGELOG.md"))
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`github\.com/kriyanshii/fuss@v\d+\.\d+\.\d+`),
		regexp.MustCompile(`ghcr\.io/kriyanshii/fuss:v\d+\.\d+\.\d+`),
		regexp.MustCompile(`kriyanshii/fuss@v\d+\.\d+\.\d+`),
	}
	version := regexp.MustCompile(`v\d+\.\d+\.\d+`)
	for _, path := range []string{"README.md", "docs/quickstart.md"} {
		body := readDoc(t, path)
		var pins []string
		for _, pattern := range patterns {
			pins = append(pins, pattern.FindAllString(body, -1)...)
		}
		if len(pins) == 0 {
			t.Errorf("%s: no fuss install, image, or action version pin", path)
			continue
		}
		for _, pin := range pins {
			got := version.FindString(pin)
			if got != latest {
				t.Errorf("%s pin %q is %s, latest CHANGELOG release is %s", path, pin, got, latest)
			}
		}
	}
}

func latestRelease(t *testing.T, changelog string) string {
	t.Helper()
	heading := regexp.MustCompile(`^## (v\d+\.\d+\.\d+)\b`)
	for _, line := range strings.Split(changelog, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, "## Unreleased") {
			continue
		}
		if m := heading.FindStringSubmatch(line); m != nil {
			return m[1]
		}
	}
	t.Fatal("CHANGELOG.md has no released version heading")
	return ""
}

func readDoc(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(body)
}

const (
	llmsTxtPath     = "llms.txt"
	llmsTxtMaxLines = 140
	llmsTxtMaxBytes = 8 * 1024
)

func TestLLMsTxt(t *testing.T) {
	body := readDoc(t, llmsTxtPath)
	t.Run("budget", func(t *testing.T) {
		if strings.TrimSpace(body) == "" {
			t.Fatal("llms.txt is empty")
		}
		if n := docLineCount(body); n > llmsTxtMaxLines {
			t.Errorf("llms.txt has %d lines, limit is %d", n, llmsTxtMaxLines)
		}
		if len(body) > llmsTxtMaxBytes {
			t.Errorf("llms.txt is %d bytes, limit is %d", len(body), llmsTxtMaxBytes)
		}
	})
	t.Run("links", func(t *testing.T) {
		for _, link := range markdownLinks(body) {
			if strings.Contains(link, "://") {
				t.Errorf("llms.txt link %q must be a relative repo path", link)
				continue
			}
			rel := strings.SplitN(link, "#", 2)[0]
			if rel == "" || strings.HasPrefix(rel, "/") {
				t.Errorf("llms.txt link %q must be a relative repo path", link)
				continue
			}
			if _, err := os.Stat(rel); err != nil {
				t.Errorf("llms.txt link %q: %v", link, err)
			}
		}
	})
	t.Run("cli", func(t *testing.T) {
		known := definedCLIFlags(t)
		got := map[string]struct{}{}
		for _, name := range referencedCLIFlags(stripFences(body, "yaml", "json")) {
			got[name] = struct{}{}
			if _, ok := known[name]; !ok {
				t.Errorf("llms.txt flag -%s is not defined in the CLI", name)
			}
		}
		for _, name := range []string{
			"self-check", "target-config", "seed", "n", "strict-exit", "json",
			"save-failed-bundle", "replay-bundle",
		} {
			if _, ok := got[name]; !ok {
				t.Errorf("llms.txt does not reference -%s", name)
			}
		}
		bash := extractFence(t, body, "bash")
		subRE := regexp.MustCompile(`(?m)^fuss ([a-z][a-z0-9-]*)(?:\s|$)`)
		var sawExplain bool
		for _, m := range subRE.FindAllStringSubmatch(bash, -1) {
			if !containsString(cliSubcommands, m[1]) {
				t.Errorf("llms.txt subcommand %q is not in %v", m[1], cliSubcommands)
			}
			if m[1] == "explain" {
				sawExplain = true
			}
		}
		if !sawExplain {
			t.Error("llms.txt bash block does not run fuss explain")
		}
	})
	t.Run("schema", func(t *testing.T) {
		for _, needle := range []string{
			"topology.roles",
			"sidecar: true",
			"check.kind: invariants",
			"FUSS_TRIAL_DIR",
			"FUSS_ROLE_ADDRS",
			"FUSS_FAULT_EVENTS_PATH",
			"nemesis:",
			"type: kill_node",
			"type: cut_link",
			"-replay-bundle",
			"-strict-exit",
		} {
			if !strings.Contains(body, needle) {
				t.Errorf("llms.txt missing %q", needle)
			}
		}
		defined := definedFussEnv(t)
		for _, name := range fussEnvRE.FindAllString(body, -1) {
			if _, ok := defined[name]; !ok {
				t.Errorf("llms.txt env %s is not set by the engine", name)
			}
		}
		scenario := extractFence(t, body, "yaml")
		exact, prefixes := templateVocab(t)
		for _, name := range templateRE.FindAllStringSubmatch(scenario, -1) {
			if !knownTemplate(name[1], exact, prefixes) && !envRefRE.MatchString(name[1]) {
				t.Errorf("llms.txt template ${%s} is not expanded by the engine and is not an env ref", name[1])
			}
		}
	})
	t.Run("yaml", func(t *testing.T) {
		scenario := extractFence(t, body, "yaml")
		dir := t.TempDir()
		path := filepath.Join(dir, "scenario.yaml")
		if err := os.WriteFile(path, []byte(scenario), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.LoadYAMLTarget(path); err != nil {
			t.Fatalf("llms.txt YAML rejected by LoadYAMLTarget: %v", err)
		}
	})
}

func TestLLMsTxtRelativeLinksExist(t *testing.T) {
	body := readDoc(t, llmsTxtPath)
	links := markdownLinks(body)
	if len(links) == 0 {
		t.Fatal("llms.txt has no markdown links")
	}
	for _, link := range links {
		link := link
		t.Run(link, func(t *testing.T) {
			if strings.Contains(link, "://") {
				t.Errorf("llms.txt link %q must be a relative repo path", link)
				return
			}
			rel := strings.SplitN(link, "#", 2)[0]
			if rel == "" || strings.HasPrefix(rel, "/") {
				t.Errorf("llms.txt link %q must be a relative repo path", link)
				return
			}
			if _, err := os.Stat(rel); err != nil {
				t.Errorf("llms.txt link %q: %v", link, err)
			}
		})
	}
}

func TestDocsREADMEIndex(t *testing.T) {
	const indexPath = "docs/README.md"
	body := readDoc(t, indexPath)
	links := markdownLinks(body)
	if len(links) == 0 {
		t.Fatal("docs/README.md has no markdown links")
	}

	linkedDocs := map[string]struct{}{}
	for _, link := range links {
		if strings.Contains(link, "://") {
			t.Errorf("docs/README.md link %q must be a relative path", link)
			continue
		}
		rel := strings.SplitN(link, "#", 2)[0]
		if rel == "" || strings.HasPrefix(rel, "/") {
			t.Errorf("docs/README.md link %q must be a relative path", link)
			continue
		}
		resolved := filepath.Clean(filepath.Join("docs", rel))
		if _, err := os.Stat(resolved); err != nil {
			t.Errorf("docs/README.md link %q: %v", link, err)
			continue
		}
		if filepath.Dir(resolved) == "docs" && strings.HasSuffix(resolved, ".md") {
			linkedDocs[filepath.Base(resolved)] = struct{}{}
		}
	}

	matches, err := filepath.Glob("docs/*.md")
	if err != nil {
		t.Fatal(err)
	}
	if len(matches) == 0 {
		t.Fatal("docs/*.md matched no files")
	}
	for _, path := range matches {
		base := filepath.Base(path)
		if base == "README.md" {
			continue
		}
		if _, ok := linkedDocs[base]; !ok {
			t.Errorf("docs/README.md does not link %s", path)
		}
	}
}

func TestLLMsTxtExitCodes(t *testing.T) {
	body := readDoc(t, llmsTxtPath)
	if !strings.Contains(body, "### Exit Codes") {
		t.Fatal("llms.txt missing ### Exit Codes")
	}
	for _, code := range []string{"`0`", "`1`", "`2`", "`3`", "`4`"} {
		if !strings.Contains(body, code) {
			t.Errorf("llms.txt missing exit code %s", code)
		}
	}
}

func docLineCount(body string) int {
	if body == "" {
		return 0
	}
	n := strings.Count(body, "\n")
	if !strings.HasSuffix(body, "\n") {
		n++
	}
	return n
}

var (
	markdownLinkRE = regexp.MustCompile(`\[[^]\n]*]\(([^)\s]+)\)`)
	cliFlagRE      = regexp.MustCompile(`(?:^|[^A-Za-z0-9-])-([a-z][a-z0-9-]*)`)
	flagDefRE      = regexp.MustCompile(`fs\.(?:String|Bool|Int64|Int)\("([a-z0-9-]+)"`)
	fussEnvRE      = regexp.MustCompile(`FUSS_[A-Z0-9_]+`)
	fussEnvDefRE   = regexp.MustCompile(`"(FUSS_[A-Z0-9_]+)"`)
	templateRE     = regexp.MustCompile(`\$\{([A-Za-z0-9_]+)}`)
	envRefRE       = regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	templateKeysRE = regexp.MustCompile(`keys := \[\]string\{([^}]+)}`)
	templateKeyRE  = regexp.MustCompile(`"([^"]+)"`)
	templatePrefRE = regexp.MustCompile(`strings\.HasPrefix\(k, "([^"]+)"\)`)
)

func markdownLinks(body string) []string {
	var out []string
	for _, m := range markdownLinkRE.FindAllStringSubmatch(body, -1) {
		out = append(out, m[1])
	}
	return out
}

func referencedCLIFlags(body string) []string {
	var out []string
	seen := map[string]struct{}{}
	for _, m := range cliFlagRE.FindAllStringSubmatch(body, -1) {
		if _, ok := seen[m[1]]; ok {
			continue
		}
		seen[m[1]] = struct{}{}
		out = append(out, m[1])
	}
	return out
}

func definedCLIFlags(t *testing.T) map[string]struct{} {
	t.Helper()
	out := map[string]struct{}{}
	for _, path := range []string{"internal/engine/main.go", "internal/engine/fault_cli.go", "explain.go", "init.go"} {
		for _, m := range flagDefRE.FindAllStringSubmatch(readDoc(t, path), -1) {
			out[m[1]] = struct{}{}
		}
	}
	if len(out) == 0 {
		t.Fatal("no CLI flags found in engine, explain, or init sources")
	}
	return out
}

func definedFussEnv(t *testing.T) map[string]struct{} {
	t.Helper()
	out := map[string]struct{}{}
	matches, err := filepath.Glob("internal/engine/*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range matches {
		for _, m := range fussEnvDefRE.FindAllStringSubmatch(readDoc(t, path), -1) {
			out[m[1]] = struct{}{}
		}
	}
	if len(out) == 0 {
		t.Fatal("no FUSS_* env constants found")
	}
	return out
}

func templateVocab(t *testing.T) (exact map[string]struct{}, prefixes []string) {
	t.Helper()
	body := readDoc(t, "internal/engine/yaml_config.go")
	m := templateKeysRE.FindStringSubmatch(body)
	if m == nil {
		t.Fatal("expandTemplates keys slice not found")
	}
	exact = map[string]struct{}{}
	for _, key := range templateKeyRE.FindAllStringSubmatch(m[1], -1) {
		exact[key[1]] = struct{}{}
	}
	if len(exact) == 0 {
		t.Fatal("expandTemplates keys slice is empty")
	}
	for _, pre := range templatePrefRE.FindAllStringSubmatch(body, -1) {
		prefixes = append(prefixes, pre[1])
	}
	if len(prefixes) == 0 {
		t.Fatal("expandTemplates dynamic prefixes not found")
	}
	return exact, prefixes
}

func knownTemplate(name string, exact map[string]struct{}, prefixes []string) bool {
	if _, ok := exact[name]; ok {
		return true
	}
	for _, pre := range prefixes {
		if strings.HasPrefix(name, pre) && len(name) > len(pre) {
			return true
		}
	}
	return false
}

func extractFence(t *testing.T, body, lang string) string {
	t.Helper()
	text, ok := fenceBody(body, lang)
	if !ok {
		t.Fatalf("llms.txt has no %s fence", lang)
	}
	if strings.TrimSpace(text) == "" {
		t.Fatalf("llms.txt %s fence is empty", lang)
	}
	return text
}

func stripFences(body string, langs ...string) string {
	for _, lang := range langs {
		for {
			next, ok := cutFence(body, lang)
			if !ok {
				break
			}
			body = next
		}
	}
	return body
}

func fenceBody(body, lang string) (string, bool) {
	_, rest, ok := splitFence(body, lang)
	if !ok {
		return "", false
	}
	end := strings.Index(rest, "```")
	if end < 0 {
		return "", false
	}
	return rest[:end], true
}

func cutFence(body, lang string) (string, bool) {
	open, rest, ok := splitFence(body, lang)
	if !ok {
		return body, false
	}
	end := strings.Index(rest, "```")
	if end < 0 {
		return body, false
	}
	after := rest[end+len("```"):]
	if strings.HasPrefix(after, "\r\n") {
		after = after[2:]
	} else if strings.HasPrefix(after, "\n") {
		after = after[1:]
	}
	return open + after, true
}

func splitFence(body, lang string) (before, after string, ok bool) {
	for _, nl := range []string{"\n", "\r\n"} {
		open := "```" + lang + nl
		i := strings.Index(body, open)
		if i < 0 {
			continue
		}
		return body[:i], body[i+len(open):], true
	}
	return "", "", false
}

func containsString(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

// Frozen Repro allowlist: current scoreboard rows with no recorded X/10 count.
// New rows must not be added here.
var trophyLegacyReproAllowlist = map[string]struct{}{
	"https://github.com/openbao/openbao/issues/4690":          {},
	"https://github.com/dkron-io/dkron/issues/2131":           {},
	"https://github.com/dolthub/dolt/issues/13063":            {},
	"https://github.com/liftbridge-io/liftbridge/issues/569":  {},
	"https://github.com/liftbridge-io/liftbridge/issues/570":  {},
	"https://github.com/versity/versitygw/issues/2797":        {},
	"https://github.com/codenotary/immudb/issues/2186":        {},
	"https://github.com/netsy-dev/netsy/issues/12":            {},
	"https://github.com/woodpecker-ci/woodpecker/issues/7760": {},
	"https://github.com/woodpecker-ci/woodpecker/issues/7761": {},
}

// Frozen harness allowlist: current rows whose examples/ directory is missing.
// Empty because every current scoreboard row already has a harness on main.
var trophyLegacyNoHarness = map[string]struct{}{}

var trophyReproRE = regexp.MustCompile(`^([1-9][0-9]*)/10$`)

type trophyScoreboardRow struct {
	Project string
	Issue   string
	Status  string
	Repro   string
	Harness string
}

func TestTrophyCaseFilingGate(t *testing.T) {
	rows, err := parseTrophyScoreboard(readDoc(t, "docs/trophy-case.md"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) == 0 {
		t.Fatal("docs/trophy-case.md has no scoreboard rows")
	}
	for _, row := range rows {
		if err := checkTrophyScoreboardRow(row, "docs", trophyLegacyReproAllowlist, trophyLegacyNoHarness); err != nil {
			t.Errorf("%s %s: %v", row.Project, row.Issue, err)
		}
	}
}

func TestTrophyCaseFilingGateRejectsInvalidRows(t *testing.T) {
	root := t.TempDir()
	docsDir := filepath.Join(root, "docs")
	if err := os.MkdirAll(docsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "examples", "vaults3"), 0o755); err != nil {
		t.Fatal(err)
	}
	validHarness := "[harness](../examples/vaults3/)"
	cases := []struct {
		name string
		row  trophyScoreboardRow
	}{
		{
			name: "zero replay",
			row: trophyScoreboardRow{
				Project: "VaultS3",
				Issue:   "[#66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66)",
				Repro:   "0/10",
				Harness: validHarness,
			},
		},
		{
			name: "missing replay",
			row: trophyScoreboardRow{
				Project: "VaultS3",
				Issue:   "[#66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66)",
				Repro:   "—",
				Harness: validHarness,
			},
		},
		{
			name: "missing harness",
			row: trophyScoreboardRow{
				Project: "VaultS3",
				Issue:   "[#66](https://github.com/Kodiqa-Solutions/VaultS3/issues/66)",
				Repro:   "10/10",
				Harness: "[harness](../examples/missing-target/)",
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := checkTrophyScoreboardRow(tc.row, docsDir, nil, nil); err == nil {
				t.Fatalf("checkTrophyScoreboardRow(%+v) succeeded, want error", tc.row)
			}
		})
	}
}

func parseTrophyScoreboard(body string) ([]trophyScoreboardRow, error) {
	lines := strings.Split(body, "\n")
	header := "| Project | Issue | Status | Repro | Harness | What broke |"
	start := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == header {
			start = i
			break
		}
	}
	if start < 0 {
		return nil, fmt.Errorf("scoreboard header %q not found", header)
	}
	var rows []trophyScoreboardRow
	for _, line := range lines[start+2:] {
		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, "|") {
			break
		}
		cells := splitMarkdownRow(line)
		if len(cells) != 6 {
			return nil, fmt.Errorf("scoreboard row %q has %d cells, want 6", line, len(cells))
		}
		rows = append(rows, trophyScoreboardRow{
			Project: cells[0],
			Issue:   cells[1],
			Status:  cells[2],
			Repro:   cells[3],
			Harness: cells[4],
		})
	}
	return rows, nil
}

func splitMarkdownRow(line string) []string {
	line = strings.TrimPrefix(line, "|")
	line = strings.TrimSuffix(line, "|")
	parts := strings.Split(line, "|")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		out = append(out, strings.TrimSpace(part))
	}
	return out
}

func checkTrophyScoreboardRow(row trophyScoreboardRow, docsDir string, reproAllow, harnessAllow map[string]struct{}) error {
	issueURL := firstMarkdownLink(row.Issue)
	if issueURL == "" {
		return fmt.Errorf("issue cell %q has no link", row.Issue)
	}
	if _, allowed := reproAllow[issueURL]; allowed {
		if row.Repro != "—" {
			if err := checkTrophyRepro(row.Repro); err != nil {
				return err
			}
		}
	} else if err := checkTrophyRepro(row.Repro); err != nil {
		return err
	}
	if row.Harness == "—" {
		if _, allowed := harnessAllow[issueURL]; !allowed {
			return fmt.Errorf("harness is missing")
		}
		return nil
	}
	return checkTrophyHarness(row.Harness, docsDir)
}

func checkTrophyRepro(repro string) error {
	m := trophyReproRE.FindStringSubmatch(repro)
	if m == nil {
		return fmt.Errorf("repro %q is not X/10 with X >= 1", repro)
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return fmt.Errorf("repro %q: %v", repro, err)
	}
	if n < 1 || n > 10 {
		return fmt.Errorf("repro %q is not X/10 with X >= 1", repro)
	}
	return nil
}

func checkTrophyHarness(cell, docsDir string) error {
	link := firstMarkdownLink(cell)
	if link == "" {
		return fmt.Errorf("harness cell %q has no relative examples/ link", cell)
	}
	if strings.Contains(link, "://") || strings.HasPrefix(link, "/") {
		return fmt.Errorf("harness link %q must be a relative examples/ path", link)
	}
	rel := strings.SplitN(link, "#", 2)[0]
	resolved := filepath.Clean(filepath.Join(docsDir, rel))
	examplesRoot := filepath.Clean(filepath.Join(docsDir, "..", "examples"))
	relToExamples, err := filepath.Rel(examplesRoot, resolved)
	if err != nil || strings.HasPrefix(relToExamples, "..") {
		return fmt.Errorf("harness link %q is outside examples/", link)
	}
	info, err := os.Stat(resolved)
	if err != nil {
		return fmt.Errorf("harness link %q: %v", link, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("harness link %q is not a directory", link)
	}
	return nil
}

func firstMarkdownLink(cell string) string {
	links := markdownLinks(cell)
	if len(links) == 0 {
		return ""
	}
	return links[0]
}
