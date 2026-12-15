package engine

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

type parsedJUnitResult struct {
	Type    string `xml:"type,attr"`
	Message string `xml:"message,attr"`
	Body    string `xml:",chardata"`
}

type parsedJUnitCase struct {
	Classname string             `xml:"classname,attr"`
	Name      string             `xml:"name,attr"`
	Time      string             `xml:"time,attr"`
	Failure   *parsedJUnitResult `xml:"failure"`
	Error     *parsedJUnitResult `xml:"error"`
}

type parsedJUnitProp struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type parsedJUnitSuite struct {
	Name     string `xml:"name,attr"`
	Tests    int    `xml:"tests,attr"`
	Failures int    `xml:"failures,attr"`
	Errors   int    `xml:"errors,attr"`
	Skipped  int    `xml:"skipped,attr"`
	Time     string `xml:"time,attr"`
	Props    struct {
		Property []parsedJUnitProp `xml:"property"`
	} `xml:"properties"`
	Cases []parsedJUnitCase `xml:"testcase"`
}

type parsedJUnitSuites struct {
	XMLName  xml.Name         `xml:"testsuites"`
	Name     string           `xml:"name,attr"`
	Tests    int              `xml:"tests,attr"`
	Failures int              `xml:"failures,attr"`
	Errors   int              `xml:"errors,attr"`
	Time     string           `xml:"time,attr"`
	Suite    parsedJUnitSuite `xml:"testsuite"`
}

func parseJUnit(t *testing.T, data []byte) parsedJUnitSuites {
	t.Helper()
	if !bytes.HasPrefix(data, []byte(xml.Header)) {
		t.Fatalf("missing XML declaration: %q", data)
	}
	if !bytes.Contains(data, []byte(`skipped="0"`)) {
		t.Fatalf("suite missing skipped=\"0\":\n%s", data)
	}
	var doc parsedJUnitSuites
	if err := xml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("unmarshal: %v\n%s", err, data)
	}
	return doc
}

func assertNonNegativeTime(t *testing.T, label, raw string) {
	t.Helper()
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v < 0 {
		t.Fatalf("%s time %q", label, raw)
	}
}

func assertNoJUnitTemps(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if strings.Contains(d.Name(), ".fuss-junit-") {
			t.Errorf("stray temp file %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestJUnitRoundTripMappingAndOrder(t *testing.T) {
	rep := junitReport{
		Target:    "demo",
		Config:    "examples/demo.yaml",
		Mode:      "live",
		SeedStart: 4,
		Trials:    7,
		Cases: []junitTrial{
			{Seed: 7, Elapsed: time.Millisecond, Verdict: ""},
			{Seed: 2, Elapsed: 2 * time.Millisecond, Verdict: "NONLINEARIZABLE", Reason: "nonlinearizable", Problems: []string{"a<b&c"}, Acks: 4, Bundle: "/tmp/demo/seed-2", FailedChecks: []string{"porcupine"}},
			{Seed: 5, Elapsed: time.Millisecond, Verdict: "UNAVAILABLE", Reason: "eventually_available", Acks: 1},
			{Seed: 1, Elapsed: -time.Second, Verdict: "PASS", Acks: 3},
			{Seed: 4, Elapsed: time.Millisecond, Verdict: "UNKNOWN", Reason: "nodes_not_ready", Problems: []string{"topology: a node was not ready in time"}},
			{Seed: 6, Elapsed: time.Millisecond, Verdict: "UNKNOWN", Reason: "porcupine_timeout"},
			{Seed: 3, Elapsed: 1500 * time.Microsecond, Verdict: "LOST WRITE", Reason: "lost_write", Acks: 2, FailedChecks: []string{"set"}},
		},
		Sometimes: []junitSometimes{{Name: "saw_info", Hits: 0, MinHits: 1, Trials: 7}},
	}
	data, err := buildJUnit(rep)
	if err != nil {
		t.Fatal(err)
	}
	doc := parseJUnit(t, data)
	if doc.Name != "fuss" || doc.Suite.Name != "demo" {
		t.Fatalf("names root=%q suite=%q", doc.Name, doc.Suite.Name)
	}
	if doc.Tests != 8 || doc.Failures != 3 || doc.Errors != 4 || doc.Suite.Tests != 8 || doc.Suite.Failures != 3 || doc.Suite.Errors != 4 || doc.Suite.Skipped != 0 {
		t.Fatalf("counts root=%+v suite tests=%d fail=%d err=%d skip=%d", doc.parsedJUnitSuitesCounts(), doc.Suite.Tests, doc.Suite.Failures, doc.Suite.Errors, doc.Suite.Skipped)
	}
	if len(doc.Suite.Cases) != doc.Tests {
		t.Fatalf("cases %d tests %d", len(doc.Suite.Cases), doc.Tests)
	}
	assertNonNegativeTime(t, "root", doc.Time)
	assertNonNegativeTime(t, "suite", doc.Suite.Time)
	wantProps := []parsedJUnitProp{
		{"target", "demo"},
		{"config", "examples/demo.yaml"},
		{"mode", "live"},
		{"seed_start", "4"},
		{"trials", "7"},
	}
	if len(doc.Suite.Props.Property) != len(wantProps) {
		t.Fatalf("properties %+v", doc.Suite.Props.Property)
	}
	for i, want := range wantProps {
		got := doc.Suite.Props.Property[i]
		if got != want {
			t.Fatalf("property %d = %+v, want %+v", i, got, want)
		}
	}
	wantNames := []string{"seed-1", "seed-2", "seed-3", "seed-4", "seed-5", "seed-6", "seed-7", "sometimes-saw_info"}
	for i, name := range wantNames {
		c := doc.Suite.Cases[i]
		if c.Name != name || c.Classname != "demo" {
			t.Fatalf("case %d = %+v", i, c)
		}
		assertNonNegativeTime(t, c.Name, c.Time)
	}
	pass := doc.Suite.Cases[0]
	if pass.Time != "0.000" || pass.Failure != nil || pass.Error != nil {
		t.Fatalf("PASS case %+v", pass)
	}
	nl := doc.Suite.Cases[1]
	if nl.Failure == nil || nl.Error != nil || nl.Failure.Type != "NONLINEARIZABLE" {
		t.Fatalf("NONLINEARIZABLE case %+v", nl)
	}
	if !strings.Contains(nl.Failure.Message, "a<b&c") || !strings.Contains(nl.Failure.Body, "acks: 4") || !strings.Contains(nl.Failure.Body, "bundle: /tmp/demo/seed-2") || !strings.Contains(nl.Failure.Body, "porcupine") {
		t.Fatalf("NONLINEARIZABLE details message=%q body=%q", nl.Failure.Message, nl.Failure.Body)
	}
	lost := doc.Suite.Cases[2]
	if lost.Failure == nil || lost.Error != nil || lost.Failure.Type != "LOST WRITE" || !strings.Contains(lost.Failure.Body, "failed_checks: set") {
		t.Fatalf("LOST WRITE case %+v", lost)
	}
	unknown := doc.Suite.Cases[3]
	if unknown.Error == nil || unknown.Failure != nil || unknown.Error.Type != "nodes_not_ready" {
		t.Fatalf("UNKNOWN case %+v", unknown)
	}
	unavail := doc.Suite.Cases[4]
	if unavail.Error == nil || unavail.Failure != nil || unavail.Error.Type != "eventually_available" {
		t.Fatalf("UNAVAILABLE case %+v", unavail)
	}
	timeout := doc.Suite.Cases[5]
	if timeout.Error == nil || timeout.Error.Type != "porcupine_timeout" {
		t.Fatalf("porcupine_timeout case %+v", timeout)
	}
	harness := doc.Suite.Cases[6]
	if harness.Error == nil || harness.Failure != nil || harness.Error.Type != "harness" {
		t.Fatalf("harness case %+v", harness)
	}
	sometimes := doc.Suite.Cases[7]
	if sometimes.Failure == nil || sometimes.Error != nil || sometimes.Failure.Type != "UNMET_SOMETIMES" || !strings.Contains(sometimes.Failure.Message, "saw_info") {
		t.Fatalf("sometimes case %+v", sometimes)
	}
}

func (d parsedJUnitSuites) parsedJUnitSuitesCounts() string {
	return strconv.Itoa(d.Tests) + " fail " + strconv.Itoa(d.Failures) + " err " + strconv.Itoa(d.Errors)
}

func TestJUnitReplayMatchAndMismatchElements(t *testing.T) {
	match, err := buildJUnit(junitReport{
		Target:    "saved",
		Mode:      "replay",
		SeedStart: 4,
		Trials:    1,
		Cases:     []junitTrial{{Seed: 4, Name: "replay-saved", Verdict: "NONLINEARIZABLE", Elapsed: time.Millisecond}},
	})
	if err != nil {
		t.Fatal(err)
	}
	doc := parseJUnit(t, match)
	if doc.Tests != 1 || doc.Failures != 0 || doc.Errors != 0 || len(doc.Suite.Cases) != 1 {
		t.Fatalf("match counts %+v", doc)
	}
	if c := doc.Suite.Cases[0]; c.Name != "replay-saved" || c.Failure != nil || c.Error != nil {
		t.Fatalf("match case %+v", c)
	}
	mismatch, err := buildJUnit(junitReport{
		Target:         "saved",
		Mode:           "replay",
		SeedStart:      4,
		Trials:         1,
		ReplayMismatch: "verdict PASS, bundle NONLINEARIZABLE",
		Cases:          []junitTrial{{Seed: 4, Name: "replay-saved", Verdict: "PASS", Elapsed: time.Millisecond, Acks: 2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	doc = parseJUnit(t, mismatch)
	if doc.Tests != 1 || doc.Failures != 1 || doc.Errors != 0 {
		t.Fatalf("mismatch counts tests=%d fail=%d err=%d", doc.Tests, doc.Failures, doc.Errors)
	}
	c := doc.Suite.Cases[0]
	if c.Failure == nil || c.Error != nil || c.Failure.Type != "replay_mismatch" || !strings.Contains(c.Failure.Message, "verdict PASS, bundle NONLINEARIZABLE") || !strings.Contains(c.Failure.Body, "acks: 2") {
		t.Fatalf("mismatch case %+v", c)
	}

	infra, err := buildJUnit(junitReport{
		Target:         "saved",
		Mode:           "replay",
		SeedStart:      1,
		Trials:         1,
		ReplayMismatch: "",
		Cases:          []junitTrial{{Seed: 1, Name: "replay-saved", Verdict: "UNKNOWN", Reason: "nodes_not_ready", Elapsed: time.Millisecond}},
	})
	if err != nil {
		t.Fatal(err)
	}
	doc = parseJUnit(t, infra)
	if doc.Tests != 1 || doc.Failures != 0 || doc.Errors != 1 || len(doc.Suite.Cases) != 1 {
		t.Fatalf("infra counts tests=%d fail=%d err=%d cases=%d", doc.Tests, doc.Failures, doc.Errors, len(doc.Suite.Cases))
	}
	if c := doc.Suite.Cases[0]; c.Failure != nil || c.Error == nil || c.Error.Type != "nodes_not_ready" {
		t.Fatalf("infra case %+v", c)
	}
	mismatchedInfra, err := buildJUnit(junitReport{
		Target:         "saved",
		Mode:           "replay",
		Trials:         1,
		ReplayMismatch: "verdict UNKNOWN (nodes_not_ready), bundle NONLINEARIZABLE",
		Cases:          []junitTrial{{Seed: 1, Name: "replay-saved", Verdict: "UNKNOWN", Reason: "nodes_not_ready"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	doc = parseJUnit(t, mismatchedInfra)
	if doc.Tests != 1 || doc.Failures != 0 || doc.Errors != 1 || doc.Suite.Cases[0].Error == nil || doc.Suite.Cases[0].Error.Type != "nodes_not_ready" {
		t.Fatalf("mismatched infra tests=%d fail=%d err=%d case=%+v", doc.Tests, doc.Failures, doc.Errors, doc.Suite.Cases[0])
	}
}

func TestJUnitSanitizesXML10Controls(t *testing.T) {
	bad := "pre\x00\x01\x02\x03\x04\x05\x06\x07\x08\x0b\x0c\x0e\x1fpost" + string(rune(0xFFFE))
	data, err := buildJUnit(junitReport{
		Target: "ctl",
		Mode:   "live",
		Trials: 1,
		Cases: []junitTrial{{
			Seed:     1,
			Elapsed:  time.Millisecond,
			Verdict:  "NONLINEARIZABLE",
			Reason:   "non" + bad + "linearizable",
			Problems: []string{"boom" + bad},
			Summary:  "line1" + bad + "\nline2",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for i, b := range data {
		if b < 0x09 || b == 0x0B || b == 0x0C || (b >= 0x0E && b < 0x20) {
			t.Fatalf("illegal XML byte %#x at %d", b, i)
		}
	}
	doc := parseJUnit(t, data)
	body := doc.Suite.Cases[0].Failure.Body
	if !strings.Contains(body, "prepost") || !strings.Contains(body, "boomprepost") || !strings.Contains(body, "line1prepost") || !strings.Contains(body, "line2") {
		t.Fatalf("sanitized body = %q", body)
	}
	if strings.ContainsRune(body, 0) || strings.ContainsRune(doc.Suite.Cases[0].Failure.Message, 0xFFFE) {
		t.Fatalf("control character survived: %q", body)
	}
}

func TestJUnitWriteAtomic(t *testing.T) {
	dir := t.TempDir()
	data, err := buildJUnit(junitReport{
		Target: "atomic",
		Mode:   "live",
		Trials: 1,
		Cases:  []junitTrial{{Seed: 1, Verdict: "PASS", Elapsed: time.Millisecond}},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "report.xml")
	if err := writeJUnitFile(path, data); err != nil {
		t.Fatal(err)
	}
	if err := writeJUnitFile(path, data); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("file = %q", got)
	}
	assertNoJUnitTemps(t, dir)

	asDir := filepath.Join(dir, "not-a-file")
	if err := os.Mkdir(asDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeJUnitFile(asDir, data); err == nil || !strings.Contains(err.Error(), "cannot write") {
		t.Fatalf("rename onto directory: %v", err)
	}
	assertNoJUnitTemps(t, dir)

	missing := filepath.Join(dir, "no-such-parent", "report.xml")
	if err := writeJUnitFile(missing, data); err == nil || !strings.Contains(err.Error(), "cannot write") {
		t.Fatalf("missing parent: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(missing)); !os.IsNotExist(err) {
		t.Fatalf("missing parent was created: %v", err)
	}
	assertNoJUnitTemps(t, dir)
}

func junitScenario(name, verdict string, sometimes bool) string {
	body := `
name: ` + name + `
binary: {default: /bin/sh}
args: ["-c", "true"]
start: {wait_exit: true}
kill:
  at: delay
  delay: {min_ms: 0, max_ms: 1}
check:
  rules:
    - else: ` + verdict + `
`
	if sometimes {
		body += `
properties:
  sometimes:
    - name: saw_info
      info_ops_observed: {}
      min_hits: 1
`
	}
	return body
}

func writeJUnitScenario(t *testing.T, name, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name+".yaml")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCLIJUnitOutcomes(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	for _, tc := range []struct {
		name, verdict string
		sometimes     bool
		exit          int
		failure, err  bool
		extra         string
	}{
		{name: "pass", verdict: "PASS", exit: exitPass},
		{name: "nonlinearizable", verdict: "NONLINEARIZABLE", exit: exitFail, failure: true},
		{name: "unknown", verdict: "UNKNOWN", exit: exitFail, err: true},
		{name: "unavailable", verdict: "UNAVAILABLE", exit: exitFail, err: true},
		{name: "sometimes", verdict: "PASS", sometimes: true, exit: exitFail, extra: "sometimes-saw_info"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scenario := writeJUnitScenario(t, tc.name, junitScenario("junit-"+tc.name, tc.verdict, tc.sometimes))
			xmlPath := filepath.Join(t.TempDir(), "out.xml")
			code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-seed", "1", "-junit-xml", xmlPath)
			if code != tc.exit {
				t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
			}
			body, err := os.ReadFile(xmlPath)
			if err != nil {
				t.Fatal(err)
			}
			doc := parseJUnit(t, body)
			assertNonNegativeTime(t, "root", doc.Time)
			if tc.sometimes {
				if doc.Tests != 2 || doc.Failures != 1 || doc.Errors != 0 || len(doc.Suite.Cases) != 2 {
					t.Fatalf("counts tests=%d fail=%d err=%d cases=%d\n%s", doc.Tests, doc.Failures, doc.Errors, len(doc.Suite.Cases), body)
				}
				if doc.Suite.Cases[0].Name != "seed-1" || doc.Suite.Cases[0].Failure != nil || doc.Suite.Cases[0].Error != nil {
					t.Fatalf("PASS seed was not bare: %+v", doc.Suite.Cases[0])
				}
				sm := doc.Suite.Cases[1]
				if sm.Name != tc.extra || sm.Failure == nil || sm.Failure.Type != "UNMET_SOMETIMES" {
					t.Fatalf("sometimes case %+v", sm)
				}
				return
			}
			if doc.Tests != 1 || len(doc.Suite.Cases) != 1 || doc.Suite.Cases[0].Name != "seed-1" {
				t.Fatalf("doc %+v\n%s", doc.Suite.Cases, body)
			}
			c := doc.Suite.Cases[0]
			switch {
			case tc.failure:
				if c.Failure == nil || c.Error != nil || c.Failure.Type != tc.verdict || doc.Failures != 1 || doc.Errors != 0 {
					t.Fatalf("failure case %+v counts fail=%d err=%d", c, doc.Failures, doc.Errors)
				}
			case tc.err:
				if c.Error == nil || c.Failure != nil || c.Error.Type != tc.verdict || doc.Errors != 1 || doc.Failures != 0 {
					t.Fatalf("error case %+v counts fail=%d err=%d", c, doc.Failures, doc.Errors)
				}
			default:
				if c.Failure != nil || c.Error != nil || doc.Failures != 0 || doc.Errors != 0 {
					t.Fatalf("pass case %+v counts fail=%d err=%d", c, doc.Failures, doc.Errors)
				}
			}
		})
	}
}

func TestCLIJUnitJobsSorted(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeJUnitScenario(t, "jobs", junitScenario("junit-jobs", "PASS", false))
	xmlPath := filepath.Join(t.TempDir(), "out.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "4", "-jobs", "4", "-seed", "3", "-junit-xml", xmlPath)
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	doc := parseJUnit(t, readTestFile(t, xmlPath))
	var names []string
	for _, c := range doc.Suite.Cases {
		names = append(names, c.Name)
		if c.Failure != nil || c.Error != nil {
			t.Fatalf("case %s has a child", c.Name)
		}
	}
	want := []string{"seed-3", "seed-4", "seed-5", "seed-6"}
	if strings.Join(names, ",") != strings.Join(want, ",") {
		t.Fatalf("names %v", names)
	}
}

func TestCLIJUnitZeroTrials(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeJUnitScenario(t, "zero", junitScenario("junit-zero", "PASS", false))
	xmlPath := filepath.Join(t.TempDir(), "out.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "0", "-junit-xml", xmlPath)
	if code != exitPass {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	doc := parseJUnit(t, readTestFile(t, xmlPath))
	if doc.Tests != 0 || doc.Failures != 0 || doc.Errors != 0 || doc.Suite.Skipped != 0 || len(doc.Suite.Cases) != 0 {
		t.Fatalf("zero-trial doc tests=%d fail=%d err=%d cases=%d", doc.Tests, doc.Failures, doc.Errors, len(doc.Suite.Cases))
	}
	assertNonNegativeTime(t, "root", doc.Time)
}

var (
	junitTookRE = regexp.MustCompile(`"took_ms":[0-9eE.+\-]+`)
	junitDirRE  = regexp.MustCompile(`"dir":"[^"]*"`)
)

func normalizeJUnitStdout(s string) string {
	s = junitTookRE.ReplaceAllString(s, `"took_ms":0`)
	s = junitDirRE.ReplaceAllString(s, `"dir":""`)
	return s
}

func TestCLIJUnitJSONStdoutUnchanged(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	scenario := writeJUnitScenario(t, "json", junitScenario("junit-json", "PASS", false))
	xmlPath := filepath.Join(t.TempDir(), "out.xml")
	args := []string{"-target-config", scenario, "-n", "2", "-jobs", "2", "-seed", "8", "-json"}
	code, first, err1 := callCLI(t, args...)
	if code != exitPass {
		t.Fatalf("json exit %d\n%s\n%s", code, first, err1)
	}
	code, second, err2 := callCLI(t, args...)
	if code != exitPass {
		t.Fatalf("json exit %d\n%s\n%s", code, second, err2)
	}
	code, combined, err3 := callCLI(t, append(append([]string{}, args...), "-junit-xml", xmlPath)...)
	if code != exitPass {
		t.Fatalf("combined exit %d\n%s\n%s", code, combined, err3)
	}
	if strings.Contains(combined, "<testsuites") || strings.Contains(combined, "<?xml") {
		t.Fatalf("junit leaked onto stdout:\n%s", combined)
	}
	for _, line := range strings.Split(strings.TrimSpace(combined), "\n") {
		if !json.Valid([]byte(line)) {
			t.Fatalf("stdout is not JSONL: %q", line)
		}
	}
	a, b, c := normalizeJUnitStdout(first), normalizeJUnitStdout(second), normalizeJUnitStdout(combined)
	if a != b {
		t.Fatalf("-json runs differ beyond took_ms and dir\n%s\n%s", first, second)
	}
	if c != a {
		t.Fatalf("-json -junit-xml stdout differs from -json\nwith:\n%s\nwithout:\n%s", combined, first)
	}
	doc := parseJUnit(t, readTestFile(t, xmlPath))
	if doc.Tests != 2 || doc.Suite.Cases[0].Name != "seed-8" || doc.Suite.Cases[1].Name != "seed-9" {
		t.Fatalf("xml cases %+v", doc.Suite.Cases)
	}
}

func TestCLIJUnitInvalidPath(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	scenario := writeJUnitScenario(t, "badpath", junitScenario("junit-badpath", "PASS", false))
	missing := filepath.Join(root, "no-such-parent", "report.xml")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-junit-xml", missing)
	if code != exitSetup || !strings.Contains(stderr, "-junit-xml") || !strings.Contains(stderr, "cannot write") {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if strings.Contains(stdout, "seed=") {
		t.Fatalf("trials ran before the path check\nstdout:\n%s", stdout)
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("report exists: %v", err)
	}
	if _, err := os.Stat(filepath.Dir(missing)); !os.IsNotExist(err) {
		t.Fatalf("parent created: %v", err)
	}
	assertNoJUnitTemps(t, root)
}

func TestCLIJUnitReplayMatchAndMismatch(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	t.Run("match", func(t *testing.T) {
		saved := filepath.Join(t.TempDir(), "saved-fail")
		scenario := writeJUnitScenario(t, "replay-fail", junitScenario("junit-replay-fail", "FAIL", false))
		code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-save-bundle", saved)
		if code != exitFail {
			t.Fatalf("save exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		xmlPath := filepath.Join(t.TempDir(), "match.xml")
		code, stdout, stderr = callCLI(t, "-replay-bundle", saved, "-junit-xml", xmlPath)
		if code != exitPass {
			t.Fatalf("replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		doc := parseJUnit(t, readTestFile(t, xmlPath))
		if doc.Tests != 1 || doc.Failures != 0 || doc.Errors != 0 || len(doc.Suite.Cases) != 1 {
			t.Fatalf("doc tests=%d fail=%d err=%d", doc.Tests, doc.Failures, doc.Errors)
		}
		c := doc.Suite.Cases[0]
		if c.Name != "replay-saved-fail" || c.Failure != nil || c.Error != nil {
			t.Fatalf("case %+v", c)
		}
		if doc.Suite.Props.Property == nil {
			t.Fatal("missing properties")
		}
		mode := ""
		for _, p := range doc.Suite.Props.Property {
			if p.Name == "mode" {
				mode = p.Value
			}
		}
		if mode != "replay" {
			t.Fatalf("mode %q", mode)
		}
	})
	t.Run("mismatch", func(t *testing.T) {
		saved := filepath.Join(t.TempDir(), "saved-pass")
		scenario := writeJUnitScenario(t, "replay-pass", junitScenario("junit-replay-pass", "PASS", false))
		code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-save-bundle", saved)
		if code != exitPass {
			t.Fatalf("save exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		bundlePath := filepath.Join(saved, "bundle.json")
		raw, err := os.ReadFile(bundlePath)
		if err != nil {
			t.Fatal(err)
		}
		var meta map[string]any
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		meta["verdict"] = "NONLINEARIZABLE"
		rewritten, err := json.MarshalIndent(meta, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(bundlePath, append(rewritten, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		xmlPath := filepath.Join(t.TempDir(), "mismatch.xml")
		code, stdout, stderr = callCLI(t, "-replay-bundle", saved, "-junit-xml", xmlPath)
		if code != exitFail {
			t.Fatalf("replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		body := readTestFile(t, xmlPath)
		doc := parseJUnit(t, body)
		if doc.Tests != 1 || doc.Failures != 1 || doc.Errors != 0 || len(doc.Suite.Cases) != 1 {
			t.Fatalf("doc tests=%d fail=%d err=%d\n%s", doc.Tests, doc.Failures, doc.Errors, body)
		}
		c := doc.Suite.Cases[0]
		if c.Name != "replay-saved-pass" || c.Failure == nil || c.Error != nil || c.Failure.Type != "replay_mismatch" {
			t.Fatalf("case %+v", c)
		}
		if !strings.Contains(c.Failure.Message, "NONLINEARIZABLE") {
			t.Fatalf("message %q", c.Failure.Message)
		}
	})
	t.Run("infra", func(t *testing.T) {
		saved := filepath.Join(t.TempDir(), "saved-unknown")
		scenario := writeJUnitScenario(t, "replay-unknown", junitScenario("junit-replay-unknown", "UNKNOWN", false))
		code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-save-bundle", saved)
		if code != exitFail {
			t.Fatalf("save exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		xmlPath := filepath.Join(t.TempDir(), "infra.xml")
		code, stdout, stderr = callCLI(t, "-replay-bundle", saved, "-junit-xml", xmlPath)
		if code != exitPass {
			t.Fatalf("replay exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
		}
		doc := parseJUnit(t, readTestFile(t, xmlPath))
		if doc.Tests != 1 || doc.Failures != 0 || doc.Errors != 1 || len(doc.Suite.Cases) != 1 {
			t.Fatalf("doc tests=%d fail=%d err=%d", doc.Tests, doc.Failures, doc.Errors)
		}
		c := doc.Suite.Cases[0]
		if c.Name != "replay-saved-unknown" || c.Failure != nil || c.Error == nil || c.Error.Type != "UNKNOWN" {
			t.Fatalf("case %+v", c)
		}
	})
}

func TestCLIJUnitPreflightPathValidation(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	scenario := writeJUnitScenario(t, "preflight", junitScenario("junit-preflight", "PASS", false))

	existingDir := filepath.Join(root, "existing-dir")
	if err := os.Mkdir(existingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	existingFile := filepath.Join(root, "existing-file")
	if err := os.WriteFile(existingFile, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		path string
	}{
		{"existing directory", existingDir},
		{"trailing slash", existingDir + string(os.PathSeparator)},
		{"whitespace only", "   "},
		{"file as parent", filepath.Join(existingFile, "report.xml")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-junit-xml", tc.path)
			if code != exitSetup || !strings.Contains(stderr, "-junit-xml: cannot write") {
				t.Fatalf("exit=%d stdout=%q stderr=%q; want exit 2 with cannot write", code, stdout, stderr)
			}
			if strings.Contains(stdout, "seed=") {
				t.Fatalf("trials ran before preflight rejection:\n%s", stdout)
			}
			assertNoJUnitTemps(t, root)
		})
	}

	t.Run("read-only parent", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory write bits")
		}
		roDir := filepath.Join(root, "ro-parent")
		if err := os.Mkdir(roDir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o755) })
		out := filepath.Join(roDir, "report.xml")
		code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-junit-xml", out)
		if code != exitSetup || !strings.Contains(stderr, "-junit-xml: cannot write") {
			t.Fatalf("exit=%d stdout=%q stderr=%q; want exit 2 with cannot write", code, stdout, stderr)
		}
		if strings.Contains(stdout, "seed=") {
			t.Fatalf("trials ran before read-only parent rejection:\n%s", stdout)
		}
		assertNoJUnitTemps(t, root)
	})
}

func TestCLIJUnitUnsupportedModes(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	scenario := writeJUnitScenario(t, "unsupported", junitScenario("junit-unsupported", "FAIL", false))

	saved := filepath.Join(root, "saved-fail")
	code, stdout, stderr := callCLI(t, "-target-config", scenario, "-n", "1", "-save-bundle", saved)
	if code != exitFail {
		t.Fatalf("save exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}

	cases := []struct {
		name string
		args []string
	}{
		{"shrink-bundle", []string{"-shrink-bundle", saved}},
		{"self-check", []string{"-self-check"}},
		{"control standalone", []string{"-control", "zombie"}},
		{"control with target-config", []string{"-target-config", scenario, "-control", "zombie"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			xmlPath := filepath.Join(t.TempDir(), "report.xml")
			args := append(append([]string{}, tc.args...), "-junit-xml", xmlPath)
			code, stdout, stderr := callCLI(t, args...)
			if code != exitSetup || !strings.Contains(stderr, "-junit-xml") {
				t.Fatalf("exit=%d stdout=%q stderr=%q; want exit 2 mentioning -junit-xml", code, stdout, stderr)
			}
			if _, err := os.Stat(xmlPath); !os.IsNotExist(err) {
				t.Fatalf("report file unexpectedly created: %v", err)
			}
		})
	}
}

func TestJUnitReplayNameAndMismatchTruncation(t *testing.T) {
	for _, dir := range []string{".", "..", "/", ""} {
		if got := replayJUnitName(dir); got != "replay-bundle" {
			t.Fatalf("replayJUnitName(%q) = %q; want replay-bundle", dir, got)
		}
	}
	if got := replayJUnitName("./runs/seed-4/"); got != "replay-seed-4" {
		t.Fatalf("replayJUnitName(./runs/seed-4/) = %q; want replay-seed-4", got)
	}

	longMismatch := strings.Repeat("é", 400)
	data, err := buildJUnit(junitReport{
		Target:         "saved",
		Mode:           "replay",
		SeedStart:      1,
		Trials:         1,
		ReplayMismatch: longMismatch,
		Cases:          []junitTrial{{Seed: 1, Name: "replay-bundle", Verdict: "PASS", Elapsed: time.Millisecond}},
	})
	if err != nil {
		t.Fatal(err)
	}
	doc := parseJUnit(t, data)
	c := doc.Suite.Cases[0]
	if c.Failure == nil || c.Failure.Type != "replay_mismatch" {
		t.Fatalf("case = %+v", c)
	}
	if got := len([]rune(c.Failure.Message)); got != 300 {
		t.Fatalf("replay mismatch message rune len = %d; want 300", got)
	}
}
