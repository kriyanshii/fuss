// Command fuss runs seeded, zero-root fault injection against an unmodified
// program and checks the history with Porcupine.
//
//	go install github.com/kriyanshii/fuss@v0.3.0
package main

import (
	"os"

	"github.com/kriyanshii/fuss/internal/engine"
)

func main() {
	os.Exit(engine.Main(os.Args[1:]))
}
