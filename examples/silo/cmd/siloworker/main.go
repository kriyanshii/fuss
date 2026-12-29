package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func stringsTrim(s string) string {
	return strings.TrimSpace(s)
}

func main() {
	fs := flag.NewFlagSet("siloworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	verify := fs.Bool("verify-convergence", false, "Check GET and LIST for every StatusOK write")
	httpRead := fs.String("http-read", "", "Listen address for unsigned GET /kv/<key> read-back")
	fsyncDir := fs.String("fsync-dir", "", "Recursively fsync a directory tree for the steady-state control")
	createBucket := fs.Bool("create-bucket", false, "Create the test bucket on -endpoint")
	endpoint := fs.String("endpoint", "", "Silo HTTP address for worker, verify, or -http-read")
	history := fs.String("history", "", "History NDJSON path; defaults to FUSS_HISTORY_PATH")
	trialDir := fs.String("trial-dir", "", "Trial directory for verify-errors.log")
	if err := fs.Parse(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "siloworker: %v\n", err)
		os.Exit(2)
	}

	bucket := envOr("SILO_BUCKET", "fuss")
	access := envOr("SILO_ACCESS_KEY", "siloadmin")
	secret := envOr("SILO_SECRET_KEY", "siloadminsecret")

	if *fsyncDir != "" {
		if err := fsyncTree(*fsyncDir); err != nil {
			fmt.Fprintf(os.Stderr, "siloworker fsync-dir: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if *createBucket {
		client := newS3Client(*endpoint, bucket, access, secret, 0)
		if err := client.createBucket(context.Background()); err != nil {
			fmt.Fprintf(os.Stderr, "siloworker create-bucket: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if *verify {
		hist := *history
		if hist == "" {
			hist = os.Getenv("FUSS_HISTORY_PATH")
		}
		client := newS3Client(*endpoint, bucket, access, secret, 0)
		digest, err := verifyConvergence(client, hist, *trialDir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "siloworker verify-convergence: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(digest)
		return
	}

	if *httpRead != "" {
		if stringsTrim(*endpoint) == "" {
			fmt.Fprintf(os.Stderr, "siloworker: -http-read requires -endpoint\n")
			os.Exit(2)
		}
		if err := serveReadBridge(*httpRead, *endpoint, bucket, access, secret); err != nil {
			fmt.Fprintf(os.Stderr, "siloworker http-read: %v\n", err)
			os.Exit(1)
		}
		return
	}

	protocolOut := os.Stdout
	os.Stdout = os.Stderr
	w := newWorker(bucket, access, secret, *endpoint)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.run(ctx, os.Stdin, protocolOut); err != nil {
		fmt.Fprintf(os.Stderr, "siloworker: %v\n", err)
		os.Exit(1)
	}
}
