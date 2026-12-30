// Command fuss runs seeded, zero-root fault injection against an unmodified
// program and checks the history with Porcupine.
//
//	go install github.com/kriyanshii/fuss@v1.2.0
//	fuss init [--template kv|raft] [--binary path] [-o path]
//	fuss explain [--format text|md|json] [--max-ops N] [--no-logs] <bundle-dir>
//	fuss shrink <bundle-dir> [-out dir] [-attempts N] [-max-steps N] [-repeat N] [-min-matches N]
//	fuss faults --config <yaml> [--json] [--md] [--only ready|guarded|na]
//	fuss matrix [dir] [--json] [--md] [--missing-only] [--repo <name>]
package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/kriyanshii/fuss/internal/engine"
)

// cliSubcommands is the root command list. Order is init, explain, shrink,
// faults, matrix. init, explain, faults, and matrix are dispatched here.
// shrink is dispatched by engine.Main. The unexpected-argument error is
// built from this slice.
var cliSubcommands = []string{"init", "explain", "shrink", "faults", "matrix"}

// version is the release version printed by -version.
// GoReleaser sets it with -ldflags "-X main.version=<version>".
// A local go build or go run leaves it as dev.
var version = "dev"

var exitProcess = os.Exit

func init() {
	engine.BuildVersion = version
	engine.RootSubcommands = cliSubcommands
}

func main() {
	if len(os.Args) > 1 && !strings.HasPrefix(os.Args[1], "-") {
		switch os.Args[1] {
		case cliSubcommands[0]:
			exitProcess(runInit(os.Args[2:]))
			return
		case cliSubcommands[1]:
			exitProcess(runExplain(os.Args[2:]))
			return
		case cliSubcommands[2]:
			// shrink is dispatched inside engine.Main.
		case cliSubcommands[3]:
			exitProcess(engine.FaultsCLI(os.Args[2:]))
			return
		case cliSubcommands[4]:
			exitProcess(engine.MatrixCLI(os.Args[2:]))
			return
		case "explore":
			exitProcess(runExplore(os.Args[2:]))
			return
		default:
			fmt.Fprintf(os.Stderr, "fuss: unexpected argument %q (subcommands: %s)\n", os.Args[1], strings.Join(cliSubcommands, ", "))
			exitProcess(2)
			return
		}
	}
	exitProcess(engine.Main(os.Args[1:]))
}
