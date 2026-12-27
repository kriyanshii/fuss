package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	var (
		httpListen      string
		ursulaAddr      string
		endpoints       string
		pingAddr        string
		verify          bool
		nodeURL         string
		historyPath     string
		trialDir        string
		mode            string
		verifyProto     bool
		verifyProtoConv bool
	)
	fs := flag.NewFlagSet("ursulaworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&httpListen, "http-bridge", "", "Serve the Ursula reverse proxy and GET /kv/<key> on this address")
	fs.StringVar(&ursulaAddr, "ursula", "", "Local Ursula client address for -http-bridge")
	fs.StringVar(&endpoints, "endpoints", "", "Comma-separated Ursula client addresses")
	fs.StringVar(&pingAddr, "ping", "", "Check GET /__ursula/ready on this address")
	fs.BoolVar(&verify, "verify-convergence", false, "Check StatusOK writes on one node")
	fs.StringVar(&nodeURL, "node-url", "", "Ursula client address for -verify-convergence")
	fs.StringVar(&historyPath, "history", "", "History NDJSON path; default FUSS_HISTORY_PATH")
	fs.StringVar(&trialDir, "trial-dir", "", "Trial directory for verify-errors.log")
	fs.StringVar(&mode, "mode", "", "Worker mode: empty for KV, protocol for Suite 3")
	fs.BoolVar(&verifyProto, "verify-protocol", false, "Verify Suite 3 protocol ledgers and streams")
	fs.BoolVar(&verifyProtoConv, "verify-protocol-convergence", false, "Dump Suite 3 protocol streams on one node")
	if err := fs.Parse(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ursulaworker: %v\n", err)
		os.Exit(2)
	}

	if httpListen != "" {
		if ursulaAddr == "" {
			fmt.Fprintf(os.Stderr, "ursulaworker: -ursula is required with -http-bridge\n")
			os.Exit(2)
		}
		if err := ServeHTTPBridge(httpListen, ursulaAddr); err != nil {
			fmt.Fprintf(os.Stderr, "ursulaworker http-bridge: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if pingAddr != "" {
		w, err := NewWorker(Config{})
		if err != nil {
			fmt.Fprintf(os.Stderr, "ursulaworker: %v\n", err)
			os.Exit(2)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := w.Ping(ctx, pingAddr); err != nil {
			fmt.Fprintf(os.Stderr, "ursulaworker ping: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
		return
	}

	if verifyProtoConv {
		if trialDir == "" {
			trialDir = os.Getenv("FUSS_TRIAL_DIR")
		}
		digest, err := VerifyProtocolConvergence(nodeURL, trialDir)
		if err != nil {
			appendVerifyError(trialDir, err.Error())
			fmt.Fprintf(os.Stderr, "ursulaworker verify-protocol-convergence: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(digest)
		return
	}

	if verifyProto {
		if trialDir == "" {
			trialDir = os.Getenv("FUSS_TRIAL_DIR")
		}
		results, err := EvaluateProtocol(trialDir, nodeURL, endpoints)
		if err != nil {
			appendVerifyError(trialDir, err.Error())
			fmt.Fprintf(os.Stderr, "ursulaworker verify-protocol: %v\n", err)
			os.Exit(1)
		}
		for _, r := range results {
			line, mErr := json.Marshal(r)
			if mErr != nil {
				fmt.Fprintf(os.Stderr, "ursulaworker verify-protocol: %v\n", mErr)
				os.Exit(1)
			}
			fmt.Println(string(line))
			if r.Kind == "always" && !r.Passed {
				appendVerifyError(trialDir, r.Name+": "+r.Detail)
			}
		}
		return
	}

	if verify {
		digest, err := VerifyConvergence(nodeURL, historyPath, trialDir)
		if err != nil {
			appendVerifyError(trialDir, err.Error())
			fmt.Fprintf(os.Stderr, "ursulaworker verify-convergence: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(digest)
		return
	}

	cfg := Config{Mode: mode, TrialDir: trialDir}
	if endpoints != "" {
		cfg.Endpoints = strings.Split(endpoints, ",")
	}
	if cfg.Mode != "" && cfg.Mode != "protocol" {
		fmt.Fprintf(os.Stderr, "ursulaworker: -mode must be protocol when set\n")
		os.Exit(2)
	}
	w, err := NewWorker(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "ursulaworker: %v\n", err)
		os.Exit(2)
	}
	proto := os.Stdout
	os.Stdout = os.Stderr
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.Run(ctx, os.Stdin, proto); err != nil {
		fmt.Fprintf(os.Stderr, "ursulaworker: %v\n", err)
		os.Exit(1)
	}
}
