package engine

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestActionRunScript(t *testing.T) {
	script := "scripts/action_run.sh"
	if _, err := os.Stat(script); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		fuss       string
		bundle     bool
		expected   string
		wantExit   int
		wantStderr string
		wantKeep   string
	}{
		{
			name:     "pass",
			expected: "PASS",
			fuss: `#!/bin/sh
printf '%s\n' '{"type":"trial","verdict":"PASS","seed":1}'
printf '%s\n' '{"type":"summary","pass":1,"fail":0,"properties":[{"name":"fault_during_inflight","kind":"sometimes","hits":1,"min_hits":1,"passed":true}]}'
exit 0
`,
			wantExit: 0,
		},
		{
			name:     "unmet sometimes",
			expected: "PASS",
			fuss: `#!/bin/sh
printf '%s\n' '{"type":"trial","verdict":"PASS","seed":1}'
printf '%s\n' '{"type":"summary","pass":1,"fail":0,"properties":[{"name":"fault_during_inflight","kind":"sometimes","hits":0,"min_hits":1,"total_trials":1,"passed":false}]}'
exit 1
`,
			wantExit:   1,
			wantStderr: "UNMET_SOMETIMES",
		},
		{
			name:     "nonlinearizable bundle",
			expected: "PASS",
			bundle:   true,
			fuss: `#!/bin/sh
bundle=""
prev=""
for arg in "$@"; do
  if [ "$prev" = "-save-failed-bundle" ]; then
    bundle=$arg
  fi
  prev=$arg
done
if [ -z "$bundle" ]; then
  echo "missing -save-failed-bundle" >&2
  exit 2
fi
mkdir -p "$bundle/seed-1"
printf 'saved-bundle\n' > "$bundle/seed-1/bundle.json"
printf '%s\n' '{"type":"trial","verdict":"NONLINEARIZABLE","seed":1}'
printf '%s\n' '{"type":"summary","pass":0,"fail":1}'
exit 1
`,
			wantExit:   1,
			wantStderr: "NONLINEARIZABLE",
			wantKeep:   "seed-1/bundle.json",
		},
		{
			name:     "config error",
			expected: "PASS",
			fuss: `#!/bin/sh
echo 'fuss: field quite_period not found' >&2
exit 2
`,
			wantExit:   2,
			wantStderr: "config/setup error",
		},
		{
			name:     "expected lost write",
			expected: "LOST WRITE",
			fuss: `#!/bin/sh
printf '%s\n' '{"type":"trial","verdict":"LOST WRITE","seed":1}'
printf '%s\n' '{"type":"summary","pass":0,"fail":1}'
exit 1
`,
			wantExit: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fuss := filepath.Join(dir, "fuss")
			if err := os.WriteFile(fuss, []byte(tc.fuss), 0o755); err != nil {
				t.Fatal(err)
			}
			bundle := ""
			if tc.bundle {
				bundle = filepath.Join(dir, "runs")
			}
			githubPath := filepath.Join(dir, "github_path")
			githubOut := filepath.Join(dir, "github_output")
			code, stdout, stderr := runActionScript(t, script, []string{
				"PATH=" + os.Getenv("PATH"),
				"HOME=" + os.Getenv("HOME"),
				"FUSS_BIN=" + fuss,
				"FUSS_CONFIG=" + filepath.Join(dir, "fuss.yaml"),
				"FUSS_SEED=1",
				"FUSS_N=1",
				"EXPECTED_VERDICT=" + tc.expected,
				"FUSS_SAVE_FAILED_BUNDLE=" + bundle,
				"FUSS_JSON_OUT=" + filepath.Join(dir, "fuss.json"),
				"GITHUB_PATH=" + githubPath,
				"GITHUB_OUTPUT=" + githubOut,
			})
			if code != tc.wantExit {
				t.Fatalf("exit %d, want %d\nstdout:\n%s\nstderr:\n%s", code, tc.wantExit, stdout, stderr)
			}
			if tc.wantStderr != "" && !strings.Contains(stderr, tc.wantStderr) {
				t.Fatalf("stderr %q, want %q", stderr, tc.wantStderr)
			}
			if tc.wantKeep != "" {
				kept := filepath.Join(bundle, tc.wantKeep)
				body, err := os.ReadFile(kept)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(body), "saved-bundle") {
					t.Fatalf("bundle %s = %q", kept, body)
				}
			}
			pathBody, err := os.ReadFile(githubPath)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(pathBody), dir) {
				t.Fatalf("GITHUB_PATH %q, want %s", pathBody, dir)
			}
			outBody, err := os.ReadFile(githubOut)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(outBody), "fuss-rc=") {
				t.Fatalf("GITHUB_OUTPUT %q", outBody)
			}
			if tc.bundle && !strings.Contains(string(outBody), "bundle-dir="+bundle) {
				t.Fatalf("GITHUB_OUTPUT %q, want bundle-dir %s", outBody, bundle)
			}
		})
	}
}

func TestActionRunScriptWithoutGitHubPath(t *testing.T) {
	dir := t.TempDir()
	fuss := filepath.Join(dir, "fuss")
	body := []byte("#!/bin/sh\nprintf '%s\\n' '{\"type\":\"trial\",\"verdict\":\"PASS\",\"seed\":1}'\nexit 0\n")
	if err := os.WriteFile(fuss, body, 0o755); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runActionScript(t, "scripts/action_run.sh", []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + os.Getenv("HOME"),
		"FUSS_BIN=" + fuss,
		"FUSS_CONFIG=" + filepath.Join(dir, "fuss.yaml"),
		"FUSS_SEED=1",
		"FUSS_N=1",
		"EXPECTED_VERDICT=PASS",
		"FUSS_JSON_OUT=" + filepath.Join(dir, "fuss.json"),
	})
	if code != 0 {
		t.Fatalf("exit %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

func runActionScript(t *testing.T, script string, env []string) (int, string, string) {
	t.Helper()
	cmd := exec.Command("bash", script)
	cmd.Env = env
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return 0, stdout.String(), stderr.String()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), stdout.String(), stderr.String()
	}
	t.Fatal(err)
	return 0, "", ""
}
