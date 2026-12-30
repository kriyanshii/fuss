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

func main() {
	fs := flag.NewFlagSet("garageworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	httpRead := fs.String("http-read", "", "Listen address for unsigned GET /kv/<key> read-back")
	endpoint := fs.String("endpoint", "", "Garage S3 HTTP address for -http-read")
	creds := fs.String("credentials", "", "Path to GARAGE_ACCESS_KEY / GARAGE_SECRET_KEY file")
	if err := fs.Parse(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "garageworker: %v\n", err)
		os.Exit(2)
	}

	bucket := envOr("GARAGE_BUCKET", "test")
	access := envOr("GARAGE_ACCESS_KEY", "")
	secret := envOr("GARAGE_SECRET_KEY", "")
	credsPath := strings.TrimSpace(*creds)
	if credsPath == "" {
		credsPath = envOr("GARAGE_CREDENTIALS", "")
	}

	if *httpRead != "" {
		if strings.TrimSpace(*endpoint) == "" {
			fmt.Fprintf(os.Stderr, "garageworker: -http-read requires -endpoint\n")
			os.Exit(2)
		}
		if credsPath == "" && (access == "" || secret == "") {
			fmt.Fprintf(os.Stderr, "garageworker: -http-read requires credentials\n")
			os.Exit(2)
		}
		if credsPath == "" {
			fmt.Fprintf(os.Stderr, "garageworker: -http-read requires -credentials\n")
			os.Exit(2)
		}
		if err := serveReadBridge(*httpRead, *endpoint, bucket, credsPath); err != nil {
			fmt.Fprintf(os.Stderr, "garageworker http-read: %v\n", err)
			os.Exit(1)
		}
		return
	}

	protocolOut := os.Stdout
	os.Stdout = os.Stderr
	w := newWorker(bucket, access, secret)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.run(ctx, os.Stdin, protocolOut); err != nil {
		fmt.Fprintf(os.Stderr, "garageworker: %v\n", err)
		os.Exit(1)
	}
}
