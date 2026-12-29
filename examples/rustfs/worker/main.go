package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
)

func main() {
	fs := flag.NewFlagSet("rustfsworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	payload := fs.String("payload-size", "", "Fixed object size in bytes; empty mixes 512 B and 256 KiB by key")
	httpRead := fs.String("http-read", "", "Listen address for unsigned GET /kv/<key> read-back")
	endpoint := fs.String("endpoint", "", "RustFS HTTP address for -http-read")
	if err := fs.Parse(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "rustfsworker: %v\n", err)
		os.Exit(2)
	}

	size := 0
	raw := strings.TrimSpace(*payload)
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("RUSTFS_PAYLOAD_SIZE"))
	}
	if raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			fmt.Fprintf(os.Stderr, "rustfsworker: payload size %q is invalid\n", raw)
			os.Exit(2)
		}
		size = n
	}

	bucket := envOr("RUSTFS_BUCKET", "fuss")
	access := envOr("RUSTFS_ACCESS_KEY", "")
	secret := envOr("RUSTFS_SECRET_KEY", "")
	if access == "" || secret == "" {
		fmt.Fprintf(os.Stderr, "rustfsworker: RUSTFS_ACCESS_KEY and RUSTFS_SECRET_KEY are required\n")
		os.Exit(2)
	}

	if *httpRead != "" {
		if strings.TrimSpace(*endpoint) == "" {
			fmt.Fprintf(os.Stderr, "rustfsworker: -http-read requires -endpoint\n")
			os.Exit(2)
		}
		if err := serveReadBridge(*httpRead, *endpoint, bucket, access, secret); err != nil {
			fmt.Fprintf(os.Stderr, "rustfsworker http-read: %v\n", err)
			os.Exit(1)
		}
		return
	}

	protocolOut := os.Stdout
	os.Stdout = os.Stderr
	w := newWorker(bucket, access, secret, size)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.run(ctx, os.Stdin, protocolOut); err != nil {
		fmt.Fprintf(os.Stderr, "rustfsworker: %v\n", err)
		os.Exit(1)
	}
}
