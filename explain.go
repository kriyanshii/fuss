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
	// The standard flag parser stops at the first positional argument.
	// Reorder so --format, --max-ops, --no-logs, and -h/--help may follow
	// the bundle directory, matching fuss shrink. "--" ends flag parsing.
	if err := fs.Parse(reorderExplainArgs(args)); err != nil {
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

// reorderExplainArgs lets explain flags follow the bundle directory.
// "--" ends flag parsing; everything after it stays positional.
func reorderExplainArgs(args []string) []string {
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
			if (name == "format" || name == "max-ops") && !hasValue {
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
