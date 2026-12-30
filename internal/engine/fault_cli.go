package engine

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
)

const (
	faultsUsage = "usage: fuss faults --config <path> [--json] [--md] [--only ready|guarded|na] [--no-color]"
	matrixUsage = "usage: fuss matrix [dir] [--json] [--md] [--missing-only] [--repo <name>] [--no-color]"
)

// FaultsCLI evaluates catalog applicability for one YAML scenario.
func FaultsCLI(args []string) int {
	fs := flag.NewFlagSet("faults", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	config := fs.String("config", "", "path to a YAML scenario")
	jsonOut := fs.Bool("json", false, "print structured JSON")
	mdOut := fs.Bool("md", false, "print a GitHub-flavored Markdown table")
	only := fs.String("only", "", "keep rows whose status is ready, guarded, or na")
	noColor := fs.Bool("no-color", false, "disable ANSI colors in the default table")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), faultsUsage)
		fs.PrintDefaults()
	}
	if err := fs.Parse(reorderFaultArgs(args, map[string]bool{"config": true, "only": true})); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitPass
		}
		return exitSetup
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "fuss faults: unexpected argument %q\n", fs.Arg(0))
		return exitSetup
	}
	if strings.TrimSpace(*config) == "" {
		fmt.Fprintln(os.Stderr, "fuss faults: missing --config")
		fmt.Fprintln(os.Stderr, faultsUsage)
		return exitSetup
	}
	format, err := faultOutputFormat(*jsonOut, *mdOut)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss faults: %v\n", err)
		return exitSetup
	}
	onlyStatus := strings.TrimSpace(*only)
	if onlyStatus != "" && onlyStatus != string(FaultReady) && onlyStatus != string(FaultGuarded) && onlyStatus != string(FaultNA) {
		fmt.Fprintf(os.Stderr, "fuss faults: invalid --only %q (want ready, guarded, or na)\n", *only)
		return exitSetup
	}
	report, err := EvaluateFaultsFile(*config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss faults: %v\n", err)
		return exitSetup
	}
	filtered := filterFaultReport(report, onlyStatus)
	var out string
	if format == "text" {
		out = formatFaultReportText(filtered, colorEnabled(*noColor))
	} else {
		var err error
		out, err = FormatFaultReport(filtered, format)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fuss faults: %v\n", err)
			return exitSetup
		}
	}
	fmt.Fprint(os.Stdout, out)
	return exitPass
}

// MatrixCLI scans examples (or dir) and prints per-repo fault coverage.
func MatrixCLI(args []string) int {
	fs := flag.NewFlagSet("matrix", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	jsonOut := fs.Bool("json", false, "print structured JSON")
	mdOut := fs.Bool("md", false, "print a GitHub-flavored Markdown table")
	missingOnly := fs.Bool("missing-only", false, "keep repos with at least one ready uncovered fault")
	repo := fs.String("repo", "", "keep a single repo subdirectory")
	noColor := fs.Bool("no-color", false, "disable ANSI colors in the default table")
	fs.Usage = func() {
		fmt.Fprintln(fs.Output(), matrixUsage)
		fs.PrintDefaults()
	}
	if err := fs.Parse(reorderFaultArgs(args, map[string]bool{"repo": true})); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitPass
		}
		return exitSetup
	}
	if fs.NArg() > 1 {
		fmt.Fprintf(os.Stderr, "fuss matrix: unexpected argument %q\n", fs.Arg(1))
		return exitSetup
	}
	format, err := faultOutputFormat(*jsonOut, *mdOut)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss matrix: %v\n", err)
		return exitSetup
	}
	dir := "examples"
	if fs.NArg() == 1 {
		dir = fs.Arg(0)
	}
	matrix, err := BuildFaultMatrix(dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss matrix: %v\n", err)
		return exitSetup
	}
	matrix, err = FilterFaultMatrix(matrix, *repo, *missingOnly)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss matrix: %v\n", err)
		return exitSetup
	}
	var out string
	if format == "text" {
		out = formatFaultMatrixText(matrix, colorEnabled(*noColor))
	} else {
		var err error
		out, err = FormatFaultMatrix(matrix, format)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fuss matrix: %v\n", err)
			return exitSetup
		}
	}
	fmt.Fprint(os.Stdout, out)
	return exitPass
}

func faultOutputFormat(jsonOut, mdOut bool) (string, error) {
	if jsonOut && mdOut {
		return "", fmt.Errorf("--json and --md cannot be used together")
	}
	if jsonOut {
		return "json", nil
	}
	if mdOut {
		return "md", nil
	}
	return "text", nil
}

func reorderFaultArgs(args []string, valueFlags map[string]bool) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if len(a) > 1 && strings.HasPrefix(a, "-") {
			flags = append(flags, a)
			name, _, hasValue := strings.Cut(strings.TrimLeft(a, "-"), "=")
			if valueFlags[name] && !hasValue {
				i++
				if i < len(args) {
					flags = append(flags, args[i])
				}
			}
			continue
		}
		pos = append(pos, a)
	}
	if len(pos) > 0 {
		return append(append(flags, "--"), pos...)
	}
	return flags
}
