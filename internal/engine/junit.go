package engine

import (
	"cmp"
	"encoding/xml"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// junitXMLPath is the -junit-xml destination. Empty means the report is off.
// junitReplayName is set for -replay-bundle ("replay-<bundle_name>").
var (
	junitXMLPath    string
	junitReplayName string
)

// junitReport is one fuss run rendered as a single JUnit testsuite.
// Mode is "live" or "replay". A replay with an empty ReplayMismatch is a
// passing testcase even when the trial verdict is not PASS. A non-empty
// ReplayMismatch is a failure. Sometimes entries are extra failure cases
// for unmet run-level sometimes checks; seed verdicts stay as they are.
type junitReport struct {
	Target         string
	Config         string
	Mode           string
	SeedStart      int64
	Trials         int
	Cases          []junitTrial
	Sometimes      []junitSometimes
	ReplayMismatch string
}

// junitTrial is one seed (or one replay) before XML rendering.
type junitTrial struct {
	Seed         int64
	Name         string
	Elapsed      time.Duration
	Verdict      string
	Reason       string
	Problems     []string
	Acks         int
	Bundle       string
	Summary      string
	FailedChecks []string
	// StartedReady, FaultsRan, and FromInvariants feed ClassifyTrial. Zero
	// values keep a bare UNAVAILABLE trial inconclusive.
	StartedReady   bool
	FaultsRan      bool
	FromInvariants bool
	// KnownBug is set when the trial matched a known_bugs entry. The live
	// report then emits <skipped> instead of <failure>.
	KnownBug      string
	KnownBugIssue string
}

// junitSometimes is one unmet sometimes check across the sweep.
type junitSometimes struct {
	Name    string
	Hits    int
	MinHits int
	Trials  int
}

type junitRootXML struct {
	XMLName  xml.Name        `xml:"testsuites"`
	Name     string          `xml:"name,attr"`
	Tests    int             `xml:"tests,attr"`
	Failures int             `xml:"failures,attr"`
	Errors   int             `xml:"errors,attr"`
	Skipped  int             `xml:"skipped,attr,omitempty"`
	Time     string          `xml:"time,attr"`
	Suites   []junitSuiteXML `xml:"testsuite"`
}

type junitSuiteXML struct {
	Name       string             `xml:"name,attr"`
	Tests      int                `xml:"tests,attr"`
	Failures   int                `xml:"failures,attr"`
	Errors     int                `xml:"errors,attr"`
	Skipped    int                `xml:"skipped,attr"`
	Time       string             `xml:"time,attr"`
	Properties junitPropertiesXML `xml:"properties"`
	Cases      []junitCaseXML     `xml:"testcase"`
}

type junitPropertiesXML struct {
	Property []junitPropertyXML `xml:"property"`
}

type junitPropertyXML struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type junitCaseXML struct {
	Classname string           `xml:"classname,attr"`
	Name      string           `xml:"name,attr"`
	Time      string           `xml:"time,attr"`
	Skipped   *junitSkippedXML `xml:"skipped,omitempty"`
	Failure   *junitResultXML  `xml:"failure,omitempty"`
	Error     *junitResultXML  `xml:"error,omitempty"`
}

type junitSkippedXML struct {
	Message string `xml:"message,attr"`
}

type junitResultXML struct {
	Type    string `xml:"type,attr"`
	Message string `xml:"message,attr"`
	Body    string `xml:",chardata"`
}

// classifyLive maps a trial to a JUnit outcome through ClassifyTrial.
// PASS has no child. ClassCorrectnessFail is a failure. ClassInconclusive
// (UNAVAILABLE without a post-fault recovery context, UNKNOWN, an empty
// verdict) is an error.
func classifyLive(tr junitTrial) (kind, typ string) {
	switch ClassifyTrial(trialFacts(tr)) {
	case ClassPass:
		return "pass", ""
	case ClassInconclusive:
		typ = tr.Verdict
		if typ == "" {
			typ = "harness"
		} else if tr.Reason != "" {
			typ = tr.Reason
		}
		return "error", typ
	default:
		return "failure", tr.Verdict
	}
}

func junitTrialFrom(seed int64, result *adapterTrialResult, bundle string) junitTrial {
	problems := make([]string, 0, len(result.problems))
	for _, p := range result.problems {
		if p != nil {
			problems = append(problems, p.Error())
		}
	}
	var checks []string
	for _, p := range result.properties {
		if p.Kind == "sometimes" || p.Hit {
			continue
		}
		checks = append(checks, p.Name)
	}
	return junitTrial{
		Seed:         seed,
		Elapsed:      result.took,
		Verdict:      result.verdict,
		Reason:       result.reason,
		Problems:     problems,
		Acks:         result.acks,
		Bundle:       bundle,
		Summary:      result.summary,
		FailedChecks: checks,
		StartedReady:   result.startedReady,
		FaultsRan:      nemesisFaultsRan(result.nemesis, result.nemesisRan),
		FromInvariants: len(result.invariants) > 0,
	}
}

func replayJUnitName(dir string) string {
	base := filepath.Base(filepath.Clean(dir))
	if base == "." || base == ".." || base == "" || base == string(os.PathSeparator) {
		base = "bundle"
	}
	return "replay-" + sanitizeXML(base)
}

// sanitizeXML strips characters XML 1.0 forbids so a log snippet cannot
// make the report unparseable. Tab, LF, and CR are kept.
func sanitizeXML(s string) string {
	return strings.Map(func(r rune) rune {
		if r == 0x09 || r == 0x0A || r == 0x0D ||
			(r >= 0x20 && r <= 0xD7FF) ||
			(r >= 0xE000 && r <= 0xFFFD) ||
			(r >= 0x10000 && r <= 0x10FFFF) {
			return r
		}
		return -1
	}, s)
}

func oneLine(s string) string {
	return strings.Join(strings.Fields(sanitizeXML(s)), " ")
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

func formatSecs(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	return strconv.FormatFloat(d.Seconds(), 'f', 3, 64)
}

func caseMessage(typ string, tr junitTrial) string {
	msg := tr.Verdict
	if msg == "" {
		msg = typ
	}
	if tr.Reason != "" && tr.Reason != tr.Verdict {
		msg += " " + tr.Reason
	}
	if len(tr.Problems) > 0 {
		msg += ": " + tr.Problems[0]
	}
	msg = oneLine(msg)
	if msg == "" {
		msg = oneLine(typ)
	}
	return truncateRunes(msg, 300)
}

func caseBody(tr junitTrial, mismatch string) string {
	var b strings.Builder
	verdict := tr.Verdict
	if verdict == "" {
		verdict = "harness"
	}
	fmt.Fprintf(&b, "verdict: %s\n", verdict)
	if tr.Reason != "" {
		fmt.Fprintf(&b, "reason: %s\n", tr.Reason)
	}
	fmt.Fprintf(&b, "acks: %d\n", tr.Acks)
	if len(tr.FailedChecks) > 0 {
		fmt.Fprintf(&b, "failed_checks: %s\n", strings.Join(tr.FailedChecks, ", "))
	}
	if tr.Bundle != "" {
		fmt.Fprintf(&b, "bundle: %s\n", tr.Bundle)
	}
	for _, p := range tr.Problems {
		if p == "" {
			continue
		}
		fmt.Fprintf(&b, "problem: %s\n", p)
	}
	if tr.Summary != "" {
		b.WriteString(tr.Summary)
		if !strings.HasSuffix(tr.Summary, "\n") {
			b.WriteByte('\n')
		}
	}
	if mismatch != "" {
		fmt.Fprintf(&b, "replay: %s\n", mismatch)
	}
	return sanitizeXML(b.String())
}

func renderCase(tr junitTrial, rep junitReport, classname string) (junitCaseXML, string) {
	name := tr.Name
	if name == "" {
		name = fmt.Sprintf("seed-%d", tr.Seed)
	}
	xc := junitCaseXML{
		Classname: classname,
		Name:      sanitizeXML(name),
		Time:      formatSecs(tr.Elapsed),
	}
	if rep.Mode != "replay" && tr.KnownBug != "" {
		xc.Skipped = &junitSkippedXML{
			Message: oneLine(fmt.Sprintf("known bug: %s (%s)", tr.KnownBug, tr.KnownBugIssue)),
		}
		return xc, "skipped"
	}
	if rep.Mode == "replay" {
		// An inconclusive trial is an <error> even when the replay comparison
		// matched. A matched correctness verdict stays a pass; a mismatch
		// of one is a <failure>. Exit codes follow that comparison.
		if kind, typ := classifyLive(tr); kind == "error" {
			msg := caseMessage(typ, tr)
			if extra := oneLine(rep.ReplayMismatch); extra != "" {
				msg = truncateRunes(oneLine(msg+"; "+extra), 300)
			}
			xc.Error = &junitResultXML{
				Type:    sanitizeXML(typ),
				Message: msg,
				Body:    caseBody(tr, rep.ReplayMismatch),
			}
			return xc, "error"
		}
		if rep.ReplayMismatch == "" {
			return xc, "pass"
		}
		msg := truncateRunes(oneLine(rep.ReplayMismatch), 300)
		if msg == "" {
			msg = "replay mismatch"
		}
		xc.Failure = &junitResultXML{
			Type:    "replay_mismatch",
			Message: msg,
			Body:    caseBody(tr, rep.ReplayMismatch),
		}
		return xc, "failure"
	}
	kind, typ := classifyLive(tr)
	switch kind {
	case "failure":
		xc.Failure = &junitResultXML{
			Type:    sanitizeXML(typ),
			Message: caseMessage(typ, tr),
			Body:    caseBody(tr, ""),
		}
	case "error":
		xc.Error = &junitResultXML{
			Type:    sanitizeXML(typ),
			Message: caseMessage(typ, tr),
			Body:    caseBody(tr, ""),
		}
	}
	return xc, kind
}

func renderSometimes(s junitSometimes, classname string) junitCaseXML {
	msg := fmt.Sprintf("UNMET_SOMETIMES %s hits=%d min_hits=%d trials=%d", s.Name, s.Hits, s.MinHits, s.Trials)
	body := fmt.Sprintf("verdict: UNMET_SOMETIMES\nreason: %s\nhits: %d\nmin_hits: %d\ntrials: %d\n",
		s.Name, s.Hits, s.MinHits, s.Trials)
	return junitCaseXML{
		Classname: classname,
		Name:      sanitizeXML("sometimes-" + s.Name),
		Time:      "0.000",
		Failure: &junitResultXML{
			Type:    "UNMET_SOMETIMES",
			Message: oneLine(msg),
			Body:    sanitizeXML(body),
		},
	}
}

func junitProps(rep junitReport, target string) junitPropertiesXML {
	mode := rep.Mode
	if mode == "" {
		mode = "live"
	}
	pairs := [][2]string{
		{"target", target},
		{"config", rep.Config},
		{"mode", mode},
		{"seed_start", strconv.FormatInt(rep.SeedStart, 10)},
		{"trials", strconv.Itoa(rep.Trials)},
	}
	props := make([]junitPropertyXML, 0, len(pairs))
	for _, p := range pairs {
		props = append(props, junitPropertyXML{Name: p[0], Value: sanitizeXML(p[1])})
	}
	return junitPropertiesXML{Property: props}
}

// buildJUnit renders rep as UTF-8 XML. Testcases are ordered by ascending seed.
// Unmet sometimes checks follow the seed cases.
func buildJUnit(rep junitReport) ([]byte, error) {
	target := sanitizeXML(rep.Target)
	if target == "" {
		target = "fuss"
	}
	cases := append([]junitTrial(nil), rep.Cases...)
	slices.SortStableFunc(cases, func(a, b junitTrial) int {
		return cmp.Compare(a.Seed, b.Seed)
	})
	var rendered []junitCaseXML
	var total time.Duration
	failures, errors, skipped := 0, 0, 0
	for _, tr := range cases {
		xc, kind := renderCase(tr, rep, target)
		rendered = append(rendered, xc)
		if tr.Elapsed > 0 {
			total += tr.Elapsed
		}
		switch kind {
		case "failure":
			failures++
		case "error":
			errors++
		case "skipped":
			skipped++
		}
	}
	for _, s := range rep.Sometimes {
		rendered = append(rendered, renderSometimes(s, target))
		failures++
	}
	n := len(rendered)
	secs := formatSecs(total)
	root := junitRootXML{
		Name:     "fuss",
		Tests:    n,
		Failures: failures,
		Errors:   errors,
		Skipped:  skipped,
		Time:     secs,
		Suites: []junitSuiteXML{{
			Name:       target,
			Tests:      n,
			Failures:   failures,
			Errors:     errors,
			Skipped:    skipped,
			Time:       secs,
			Properties: junitProps(rep, target),
			Cases:      rendered,
		}},
	}
	body, err := xml.MarshalIndent(root, "", "  ")
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(xml.Header)+len(body)+1)
	out = append(out, xml.Header...)
	out = append(out, body...)
	out = append(out, '\n')
	return out, nil
}

// checkJUnitPath validates a -junit-xml destination before any trial runs:
// rejects whitespace-only paths, trailing path separators, existing directories,
// missing/non-directory parents, and non-writable parent directories.
func checkJUnitPath(path string) error {
	if strings.TrimSpace(path) == "" {
		return fmt.Errorf("-junit-xml: cannot write %q: path is empty", path)
	}
	if strings.HasSuffix(path, string(os.PathSeparator)) || strings.HasSuffix(path, "/") {
		return fmt.Errorf("-junit-xml: cannot write %s: path ends with a directory separator", path)
	}
	if st, err := os.Stat(path); err == nil && st.IsDir() {
		return fmt.Errorf("-junit-xml: cannot write %s: %s is a directory", path, path)
	}
	dir := filepath.Dir(path)
	st, err := os.Stat(dir)
	if err != nil || !st.IsDir() {
		if err == nil {
			err = fmt.Errorf("%s is not a directory", dir)
		}
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, err)
	}
	probe, err := os.CreateTemp(dir, ".fuss-junit-probe-*")
	if err != nil {
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, err)
	}
	probePath := probe.Name()
	closeErr := probe.Close()
	rmErr := os.Remove(probePath)
	if closeErr != nil {
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, closeErr)
	}
	if rmErr != nil {
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, rmErr)
	}
	return nil
}

// writeJUnitFile replaces path atomically. The temporary file is created in
// the destination directory and removed if the rename does not succeed.
func writeJUnitFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".fuss-junit-*.xml")
	if err != nil {
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, err)
	}
	tmp := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("-junit-xml: cannot write %s: %w", path, err)
	}
	cleanup = false
	return nil
}

// finishJUnit writes the report when -junit-xml is set and returns code.
// A write failure prints to stderr and returns exitSetup (2).
func finishJUnit(code int, target, config string, seed int64, trials int, cases []junitTrial, unmet []propertyTally, replayMismatch string) int {
	if junitXMLPath == "" {
		return code
	}
	mode := "live"
	if junitReplayName != "" {
		mode = "replay"
		named := append([]junitTrial(nil), cases...)
		for i := range named {
			named[i].Name = junitReplayName
		}
		cases = named
	}
	var sometimes []junitSometimes
	if mode == "live" {
		for _, u := range unmet {
			sometimes = append(sometimes, junitSometimes{
				Name:    u.Name,
				Hits:    u.Hits,
				MinHits: u.minHits(),
				Trials:  u.Trials,
			})
		}
	}
	data, err := buildJUnit(junitReport{
		Target:         target,
		Config:         config,
		Mode:           mode,
		SeedStart:      seed,
		Trials:         trials,
		Cases:          cases,
		Sometimes:      sometimes,
		ReplayMismatch: replayMismatch,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss: -junit-xml: %v\n", err)
		return exitSetup
	}
	if err := writeJUnitFile(junitXMLPath, data); err != nil {
		fmt.Fprintf(os.Stderr, "fuss: %s\n", err)
		return exitSetup
	}
	return code
}
