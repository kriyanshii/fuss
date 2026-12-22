package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	var cfg Config
	var ping bool

	flag.StringVar(&cfg.Host, "host", "", "PostgreSQL/immudb host (defaults to target/addrs or 127.0.0.1)")
	flag.IntVar(&cfg.Port, "port", 0, "PostgreSQL/immudb TCP port (0 uses Fuss target/addrs)")
	flag.StringVar(&cfg.User, "user", "", "Database user (defaults: postgres or immudb)")
	flag.StringVar(&cfg.Password, "password", "", "Database password (defaults: empty for postgres, immudb for immudb)")
	flag.StringVar(&cfg.Database, "database", "", "Database name (defaults: postgres or defaultdb)")
	flag.StringVar(&cfg.Dialect, "dialect", dialectPostgres, "SQL dialect: postgres or immudb")
	flag.StringVar(&cfg.Isolation, "isolation", "SERIALIZABLE", "Transaction isolation level: READ COMMITTED, REPEATABLE READ, or SERIALIZABLE")
	flag.DurationVar(&cfg.DialTimeout, "dial-timeout", 5*time.Second, "TCP dial and startup timeout")
	flag.BoolVar(&ping, "ping", false, "Connect, execute SELECT 1, print OK, and exit")
	flag.Parse()

	w, err := NewWorker(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "pgworker: %v\n", err)
		os.Exit(2)
	}

	if ping {
		if err := w.Ping(); err != nil {
			fmt.Fprintf(os.Stderr, "pgworker ping: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
		return
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := w.Run(ctx, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "pgworker: %v\n", err)
		os.Exit(1)
	}
}
