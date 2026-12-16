// Command fuss runs seeded, zero-root fault injection against an unmodified
// program and checks the history with Porcupine.
//
//	go install github.com/kriyanshii/fuss@v1.1.2
//	fuss init [--template kv|raft] [--binary path] [-o path]
//	fuss explain [--format text|md|json] [--max-ops N] [--no-logs] <bundle-dir>
//	fuss shrink <bundle-dir> [-out dir] [-attempts N] [-max-steps N]
package main

import (
	"os"

	"github.com/kriyanshii/fuss/internal/engine"
)

// version is the release version printed by -version.
// GoReleaser sets it with -ldflags "-X main.version=<version>".
// A local go build or go run leaves it as dev.
var version = "dev"

var exitProcess = os.Exit

func init() {
	engine.BuildVersion = version
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "init" {
		exitProcess(runInit(os.Args[2:]))
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "explain" {
		exitProcess(runExplain(os.Args[2:]))
		return
	}
	exitProcess(engine.Main(os.Args[1:]))
}
