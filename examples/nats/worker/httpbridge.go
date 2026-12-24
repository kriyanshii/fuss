package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// ServeHTTPBridge exposes GET /kv/<key> for Fuss pipe_kv read-back.
// The engine issues HTTP reads after the pipe workers have stopped, so the
// bridge talks NATS to the local server and stays up with the node process group.
// Transient JetStream errors are retried until the request context ends so a
// single 10008 during post-heal recovery does not make read-back indeterminate.
func ServeHTTPBridge(listen string, cfg Config) error {
	w, err := NewWorker(cfg)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/kv/", func(rw http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			http.Error(rw, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		key := strings.TrimPrefix(req.URL.Path, "/kv/")
		if key == "" || strings.Contains(key, "/") {
			http.Error(rw, "bad key", http.StatusBadRequest)
			return
		}
		entry, err := readKeyRetry(req.Context(), w, key)
		if err != nil {
			http.Error(rw, err.Error(), http.StatusServiceUnavailable)
			return
		}
		if !entry.Found {
			http.NotFound(rw, req)
			return
		}
		rw.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(rw, entry.Value)
	})
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 2 * time.Second}
	fmt.Fprintf(httpBridgeLog, "natsworker http bridge on %s\n", ln.Addr())

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case err := <-errCh:
		if err == http.ErrServerClosed {
			return nil
		}
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		w.Close()
		return nil
	}
}

func readKeyRetry(ctx context.Context, w *Worker, key string) (kvEntry, error) {
	deadline := time.Now().Add(1500 * time.Millisecond)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	var last error
	for {
		if err := w.ensureConn("", w.cfg.DialTimeout); err != nil {
			last = err
		} else {
			entry, err := w.readKey(key, 2*time.Second)
			if err == nil {
				return entry, nil
			}
			w.dropConn()
			last = err
			if !ambiguousErr(err) {
				return kvEntry{}, err
			}
		}
		if time.Now().After(deadline) {
			if last == nil {
				last = fmt.Errorf("read %s timed out", key)
			}
			return kvEntry{}, last
		}
		select {
		case <-ctx.Done():
			if last == nil {
				last = ctx.Err()
			}
			return kvEntry{}, last
		case <-time.After(50 * time.Millisecond):
		}
	}
}

var httpBridgeLog io.Writer = io.Discard
