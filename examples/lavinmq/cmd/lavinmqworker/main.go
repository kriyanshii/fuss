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
	ensureQueue    bool
	waitQueue      bool
	verify         bool
	allowEmptyAcks bool
	lockFile       string
}

func parseFlags(args []string) (Config, runFlags, error) {
	var cfg Config
	var rf runFlags
	var endpoints, endpointsDir string

	fs := flag.NewFlagSet("lavinmqworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&endpoints, "endpoints", "", "Comma-separated AMQP addresses")
	fs.StringVar(&endpoints, "addrs", "", "Comma-separated AMQP addresses")
	fs.StringVar(&endpointsDir, "endpoints-dir", "", "Trial directory containing amqp_0, amqp_1, and amqp_2 ports")
	fs.StringVar(&cfg.Queue, "queue", defaultQueue, "Durable classic queue name")
	fs.StringVar(&cfg.User, "user", defaultUser, "AMQP username")
	fs.StringVar(&cfg.Password, "password", defaultPassword, "AMQP password")
	fs.StringVar(&cfg.VHost, "vhost", defaultVHost, "AMQP vhost")
	fs.StringVar(&cfg.AckLog, "ack-log", "", "Append acknowledged '<key> <value>' pairs to this path")
	fs.DurationVar(&cfg.DialTimeout, "dial-timeout", 2*time.Second, "TCP dial and handshake timeout")
	fs.BoolVar(&rf.ping, "ping", false, "Verify AMQP handshake and queue declare")
	fs.BoolVar(&rf.ensureQueue, "ensure-queue", false, "Declare the durable queue if needed")
	fs.BoolVar(&rf.waitQueue, "wait-queue", false, "Wait until the durable queue can be declared")
	fs.BoolVar(&rf.verify, "verify-convergence", false, "Check every acknowledged write and a fresh confirm")
	fs.BoolVar(&rf.allowEmptyAcks, "allow-empty-acks", false, "Allow a missing or empty history during mid-run probes")
	fs.StringVar(&rf.lockFile, "lock-file", "", "Exclusive flock path serializing concurrent verify-convergence scans")

	if err := fs.Parse(args); err != nil {
		return Config{}, runFlags{}, err
	}
	if endpoints != "" {
		cfg.Endpoints = strings.Split(endpoints, ",")
	}
	if endpointsDir != "" {
		for _, name := range []string{"amqp_0", "amqp_1", "amqp_2"} {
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
	return cfg, rf, nil
}

func main() {
	cfg, rf, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "lavinmqworker: %v\n", err)
		os.Exit(2)
	}

	w, err := NewWorker(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "lavinmqworker: %v\n", err)
		os.Exit(2)
	}

	if rf.ping || rf.ensureQueue || rf.waitQueue {
		deadline := time.Now().Add(15 * time.Second)
		var last error
		for time.Now().Before(deadline) {
			if rf.waitQueue {
				last = w.EnsureQueue()
			} else {
				last = w.EnsureQueue()
			}
			if last == nil {
				fmt.Println("OK")
				return
			}
			w.Close()
			time.Sleep(200 * time.Millisecond)
		}
		fmt.Fprintf(os.Stderr, "lavinmqworker: %v\n", last)
		os.Exit(1)
	}

	if rf.verify {
		if rf.lockFile != "" {
			unlock, err := acquireVerifyLock(rf.lockFile, verifyLockTimeout)
			if err != nil {
				fmt.Fprintf(os.Stderr, "lavinmqworker verify-convergence: %v\n", err)
				os.Exit(1)
			}
			defer unlock()
		}
		history := os.Getenv("FUSS_HISTORY_PATH")
		digest, err := VerifyConvergence(w.cfg, history, rf.allowEmptyAcks)
		if err != nil {
			fmt.Fprintf(os.Stderr, "lavinmqworker verify-convergence: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(digest)
		return
	}

	proto := os.Stdout
	os.Stdout = os.Stderr
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := w.Run(ctx, os.Stdin, proto); err != nil {
		fmt.Fprintf(os.Stderr, "lavinmqworker: %v\n", err)
		os.Exit(1)
	}
}
