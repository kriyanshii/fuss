package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/kriyanshii/fuss/internal/engine"
)

// runExplain prints a plain-English reading of a saved bundle.
// args are the arguments after "explain".
// Invalid flags, arguments, and unreadable bundles exit 2. Help exits 0.
// A bundle whose verdict is not PASS still exits 0: explain describes it.
func runExplain(args []string) int {
	fs := flag.NewFlagSet("explain", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	format := fs.String("format", "text", "output format: text, md, or json")
	maxOps := fs.Int("max-ops", 4, "acknowledged writes to show before the failing operation")
	noLogs := fs.Bool("no-logs", false, "do not scan node logs for clues")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: fuss explain [--format text|md|json] [--max-ops N] [--no-logs] <bundle-dir>\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 1 {
		if fs.NArg() == 0 {
			fmt.Fprintln(os.Stderr, "fuss explain: missing bundle directory")
		} else {
			fmt.Fprintf(os.Stderr, "fuss explain: unexpected argument %q\n", fs.Arg(1))
		}
		return 2
	}
	if *maxOps < 1 {
		fmt.Fprintln(os.Stderr, "fuss explain: --max-ops must be >= 1")
		return 2
	}
	name := strings.TrimSpace(*format)
	switch name {
	case "text", "md", "json":
	default:
		fmt.Fprintf(os.Stderr, "fuss explain: unknown format %q (text, md, or json)\n", *format)
		return 2
	}
	exp, err := engine.ExplainBundle(fs.Arg(0), engine.ExplainOptions{
		MaxOps: *maxOps,
		NoLogs: *noLogs,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fuss explain: %v\n", err)
		return 2
	}
	var write func(io.Writer) error
	switch name {
	case "md":
		write = exp.FormatMarkdown
	case "json":
		write = exp.FormatJSON
	default:
		write = exp.FormatText
	}
	if err := write(os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "fuss explain: %v\n", err)
		return 2
	}
	return 0
}
