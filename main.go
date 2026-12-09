// Command fuss runs seeded, zero-root fault injection against an unmodified
// program and checks the history with Porcupine.
//
//	go install github.com/kriyanshii/fuss@v0.3.0
//	fuss shrink <bundle-dir> [-out dir] [-attempts N] [-max-steps N]
package main

import (
	"os"

	"github.com/kriyanshii/fuss/internal/engine"
)

var exitProcess = os.Exit

func main() {
	exitProcess(engine.Main(os.Args[1:]))
}
