package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	fs := flag.NewFlagSet("seaweedworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	ackLog := fs.String("ack-log", "", "Append acknowledged '<key> <value>' pairs to this path")
	verify := fs.Bool("verify-convergence", false, "Check every acknowledged key on all filer endpoints")
	filers := fs.String("filers", "", "Comma-separated filer HTTP addresses for -verify-convergence")
	allowEmpty := fs.Bool("allow-empty-acks", false, "Allow a missing or empty ack log during mid-run probes")
	if err := fs.Parse(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "seaweedworker: %v\n", err)
		os.Exit(2)
	}

	if *verify {
		digest, err := VerifyConvergence(*ackLog, *filers, *allowEmpty)
		if err != nil {
			fmt.Fprintf(os.Stderr, "seaweedworker verify-convergence: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(digest)
		return
	}

	w := NewWorker(*ackLog)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.Run(ctx, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "seaweedworker: %v\n", err)
		os.Exit(1)
	}
}
