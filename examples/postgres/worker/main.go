package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"
)

type runFlags struct {
	ping           bool
	initSchema     bool
	syncTree       string
	verifyAcks     string
	allowEmptyAcks bool
}

func parseFlags(args []string) (Config, runFlags, error) {
	var cfg Config
	var rf runFlags

	fs := flag.NewFlagSet("pgworker", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&cfg.Host, "host", "", "PostgreSQL/immudb host (defaults to target/addrs or 127.0.0.1)")
	fs.IntVar(&cfg.Port, "port", 0, "PostgreSQL/immudb TCP port (0 uses Fuss target/addrs)")
	fs.StringVar(&cfg.User, "user", "", "Database user (defaults: postgres or immudb)")
	fs.StringVar(&cfg.Password, "password", "", "Database password (defaults: empty for postgres, immudb for immudb)")
	fs.StringVar(&cfg.Database, "database", "", "Database name (defaults: postgres or defaultdb)")
	fs.StringVar(&cfg.Dialect, "dialect", dialectPostgres, "SQL dialect: postgres or immudb")
	fs.StringVar(&cfg.Isolation, "isolation", "SERIALIZABLE", "Transaction isolation level: READ COMMITTED, REPEATABLE READ, or SERIALIZABLE")
	fs.DurationVar(&cfg.DialTimeout, "dial-timeout", 5*time.Second, "TCP dial and startup timeout")
	fs.BoolVar(&cfg.RangeProbe, "range-probe", false, "Execute SELECT COUNT(*) FROM list_state WHERE k BETWEEN k-1 AND k+1 before each read in the same transaction")
	fs.StringVar(&cfg.AckLog, "ack-log", "", "Optional path (outside data_dir) to append committed '<k> <v>' pairs for post-heal durability verification")
	fs.BoolVar(&rf.ping, "ping", false, "Connect, execute SELECT 1, print OK, and exit")
	fs.BoolVar(&rf.initSchema, "init-schema", false, "Connect, create list_state if needed, close cleanly, and exit")
	fs.StringVar(&rf.syncTree, "sync-tree", "", "Recursively fsync files and directories under this path and exit")
	fs.StringVar(&rf.verifyAcks, "verify-acks", "", "Verify every committed '<k> <v>' pair in this ack log exists in list_state and print a deterministic digest")
	fs.BoolVar(&rf.allowEmptyAcks, "allow-empty-acks", false, "Allow missing or empty ack log when running -verify-acks mid-workload")

	if err := fs.Parse(args); err != nil {
		return Config{}, runFlags{}, err
	}
	return cfg, rf, nil
}

func main() {
	cfg, rf, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgworker: %v\n", err)
		os.Exit(2)
	}

	w, err := NewWorker(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgworker: %v\n", err)
		os.Exit(2)
	}

	if rf.ping {
		if err := w.Ping(); err != nil {
			fmt.Fprintf(os.Stderr, "pgworker ping: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
		return
	}

	if rf.initSchema {
		if err := w.InitSchema(); err != nil {
			fmt.Fprintf(os.Stderr, "pgworker init-schema: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if rf.syncTree != "" {
		if err := syncTree(rf.syncTree); err != nil {
			fmt.Fprintf(os.Stderr, "pgworker sync-tree: %v\n", err)
			os.Exit(1)
		}
		return
	}

	if rf.verifyAcks != "" {
		digest, err := w.VerifyAcks(rf.verifyAcks, rf.allowEmptyAcks)
		if err != nil {
			fmt.Fprintf(os.Stderr, "pgworker verify-acks: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(digest)
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := w.Run(ctx, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "pgworker: %v\n", err)
		os.Exit(1)
	}
}
