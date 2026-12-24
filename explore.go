package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/kriyanshii/fuss/internal/engine"
)

func runExplore(args []string) int {
	return runExploreWith(args, nil)
}

func runExploreWith(args []string, runner engine.ExploreRunner) int {
	fs := flag.NewFlagSet("explore", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	budget := fs.String("budget", "5m", "wall-clock cap for the search sweep; 0 bounds solely by --max-trials")
	maxTrials := fs.Int("max-trials", 20, "hard upper bound on sweep trials")
	seed := fs.Int64("seed", 1, "base seed; trial i uses seed+i")
	templates := fs.String("templates", "auto", "comma-separated template filter")
	corruptGlob := fs.String("corrupt-glob", "", "relative glob enabling kill_corrupt_* templates")
	repeat := fs.Int("repeat", 10, "replay runs against the shrunk reproducer; 0 skips replay")
	noShrink := fs.Bool("no-shrink", false, "skip ddmin shrinking")
	out := fs.String("out", "", "output directory")
	keepPassing := fs.Bool("keep-passing", false, "keep passing trial artifact directories")
	jsonOut := fs.Bool("json", false, "print summary.json to stdout")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "usage: fuss explore [flags] <scenario.yaml>\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(reorderExploreArgs(args)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 3
	}
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "fuss explore: missing scenario YAML")
		return 3
	}
	budgetDur, err := time.ParseDuration(*budget)
	if err != nil || budgetDur < 0 {
		fmt.Fprintf(os.Stderr, "fuss explore: invalid --budget %q\n", *budget)
		return 3
	}
	if budgetDur == 0 && *maxTrials <= 0 {
		fmt.Fprintln(os.Stderr, "fuss explore: at least one of --budget or --max-trials must be positive")
		return 3
	}
	if *maxTrials < 0 {
		fmt.Fprintln(os.Stderr, "fuss explore: --max-trials must be >= 0")
		return 3
	}
	if *repeat < 0 {
		fmt.Fprintln(os.Stderr, "fuss explore: --repeat must be >= 0")
		return 3
	}
	outDir := strings.TrimSpace(*out)
	if outDir == "" {
		outDir = "fuss-explore-" + time.Now().Format("20060102-150405")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	sigCode := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case sig := <-signals:
			sigCode = 128 + int(sig.(syscall.Signal))
			cancel()
		case <-ctx.Done():
		}
	}()
	scenario := fs.Arg(0)
	code := 0
	templateList := splitExploreTemplates(*templates)
	if err := engine.CheckExploreTemplates(scenario, templateList, *corruptGlob); err != nil {
		fmt.Fprintf(os.Stderr, "fuss explore: %v\n", err)
		code = 3
	} else if runner == nil {
		if err := engine.PrepareLiveExplore(ctx, scenario, ""); err != nil {
			fmt.Fprintf(os.Stderr, "fuss explore: %v\n", err)
			code = 3
		} else {
			runner = engine.LiveExploreRunner{}
		}
	}
	if code == 0 {
		opts := engine.ExploreOptions{
			Budget:      budgetDur,
			MaxTrials:   *maxTrials,
			BaseSeed:    *seed,
			Templates:   templateList,
			CorruptGlob: *corruptGlob,
			Repeat:      *repeat,
			NoShrink:    *noShrink,
			OutDir:      outDir,
			KeepPassing: *keepPassing,
			Scenario:    scenario,
		}
		summary, err := engine.Explore(ctx, scenario, opts, runner)
		if *jsonOut {
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			_ = enc.Encode(summary)
		} else if ctx.Err() == nil {
			printExploreSummary(summary)
		}
		switch {
		case err != nil && summary.ExitCode == 0:
			code = 3
		case summary.ExitCode != 0:
			code = summary.ExitCode
		case err != nil:
			fmt.Fprintf(os.Stderr, "fuss explore: %v\n", err)
			code = 3
		}
	}
	cancel()
	<-done
	if sigCode != 0 {
		return sigCode
	}
	return code
}

func splitExploreTemplates(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return []string{"auto"}
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

func printExploreSummary(summary engine.ExploreSummary) {
	fmt.Printf("status: %s\n", summary.Status)
	fmt.Printf("trials: %d\n", summary.TrialsRun)
	if summary.WinningTemplate != "" {
		fmt.Printf("template: %s seed=%d verdict=%s\n", summary.WinningTemplate, summary.WinningSeed, summary.Verdict)
	}
	if summary.FailingDir != "" {
		fmt.Printf("failing: %s\n", summary.FailingDir)
	}
	if summary.ShrunkDir != "" {
		fmt.Printf("shrunk: %s (%d -> %d actions)\n", summary.ShrunkDir, summary.ActionsBeforeShrink, summary.ActionsAfterShrink)
	}
	if summary.ReplayRuns > 0 {
		fmt.Printf("replay: %d/%d\n", summary.ReplayReproduced, summary.ReplayRuns)
	}
	if summary.Error != "" {
		fmt.Printf("error: %s\n", summary.Error)
	}
	if summary.ExplainCmd != "" {
		fmt.Println(summary.ExplainCmd)
	}
}

func reorderExploreArgs(args []string) []string {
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
			switch name {
			case "budget", "max-trials", "seed", "templates", "corrupt-glob", "repeat", "out":
				if !hasValue {
					i++
					if i < len(args) {
						flags = append(flags, args[i])
					}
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
