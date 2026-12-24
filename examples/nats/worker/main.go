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
	"time"
)

type runFlags struct {
	ping           bool
	ensureBucket   bool
	waitBucket     bool
	verify         bool
	allowEmptyAcks bool
	httpListen     string
}

func parseFlags(args []string) (Config, runFlags, error) {
	var cfg Config
	var rf runFlags
	var endpoints, monitors, endpointsFile, endpointsDir, httpListen string

	fs := flag.NewFlagSet("natsworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&endpoints, "endpoints", "", "Comma-separated NATS client addresses")
	fs.StringVar(&endpointsFile, "endpoints-file", "", "File with comma-separated or newline-separated NATS client addresses")
	fs.StringVar(&endpointsDir, "endpoints-dir", "", "Trial directory containing nats_0, nats_1, and nats_2 client ports")
	fs.StringVar(&httpListen, "http-bridge", "", "Serve GET /kv/<key> on this address for Fuss HTTP read-back")
	fs.StringVar(&cfg.Bucket, "bucket", defaultBucket, "JetStream KV bucket name")
	fs.StringVar(&cfg.ReadMode, "read-mode", "leader", "KV read mode: leader or direct")
	fs.StringVar(&cfg.AckLog, "ack-log", "", "Append acknowledged '<key> <value>' pairs to this path")
	fs.StringVar(&monitors, "monitors", "", "Comma-separated HTTP monitor addresses for -verify-convergence")
	fs.DurationVar(&cfg.DialTimeout, "dial-timeout", 2*time.Second, "TCP dial and handshake timeout")
	fs.BoolVar(&rf.ping, "ping", false, "Verify NATS handshake and JetStream readiness")
	fs.BoolVar(&rf.ensureBucket, "ensure-bucket", false, "Create the R=3 KV stream if it does not exist")
	fs.BoolVar(&rf.waitBucket, "wait-bucket", false, "Wait until the KV stream exists")
	fs.BoolVar(&rf.verify, "verify-convergence", false, "Check Raft leaders and every acknowledged key on all endpoints")
	fs.BoolVar(&rf.allowEmptyAcks, "allow-empty-acks", false, "Allow a missing or empty ack log during mid-run probes")

	if err := fs.Parse(args); err != nil {
		return Config{}, runFlags{}, err
	}
	rf.httpListen = httpListen
	if endpoints != "" {
		cfg.Endpoints = strings.Split(endpoints, ",")
	}
	if endpointsFile != "" {
		body, err := os.ReadFile(endpointsFile)
		if err != nil {
			return Config{}, runFlags{}, err
		}
		cfg.Endpoints = append(cfg.Endpoints, strings.FieldsFunc(string(body), func(r rune) bool {
			return r == ',' || r == '\n' || r == '\r' || r == ' ' || r == '\t'
		})...)
	}
	if endpointsDir != "" {
		for _, name := range []string{"nats_0", "nats_1", "nats_2"} {
			body, err := os.ReadFile(endpointsDir + "/" + name)
			if err != nil {
				return Config{}, runFlags{}, err
			}
			port := strings.TrimSpace(string(body))
			if port != "" {
				cfg.Endpoints = append(cfg.Endpoints, "127.0.0.1:"+port)
			}
		}
	}
	if monitors != "" {
		cfg.Monitors = strings.Split(monitors, ",")
	}
	return cfg, rf, nil
}

func main() {
	cfg, rf, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "natsworker: %v\n", err)
		os.Exit(2)
	}

	w, err := NewWorker(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "natsworker: %v\n", err)
		os.Exit(2)
	}

	if rf.httpListen != "" {
		if err := ServeHTTPBridge(rf.httpListen, w.cfg); err != nil {
			fmt.Fprintf(os.Stderr, "natsworker http-bridge: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if rf.ping {
		if err := w.Ping(); err != nil {
			fmt.Fprintf(os.Stderr, "natsworker ping: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
		return
	}

	if rf.ensureBucket {
		if err := w.EnsureBucket(); err != nil {
			fmt.Fprintf(os.Stderr, "natsworker ensure-bucket: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
		return
	}

	if rf.waitBucket {
		if err := w.WaitBucket(); err != nil {
			fmt.Fprintf(os.Stderr, "natsworker wait-bucket: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
		return
	}

	if rf.verify {
		digest, err := VerifyConvergence(w.cfg, w.cfg.AckLog, rf.allowEmptyAcks)
		if err != nil {
			fmt.Fprintf(os.Stderr, "natsworker verify-convergence: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(digest)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.Run(ctx, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "natsworker: %v\n", err)
		os.Exit(1)
	}
}
