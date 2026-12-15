// liftcli is the exec_op client for the Liftbridge example.
// It is built against the client module in a local Liftbridge checkout:
//
//	go build -o /tmp/liftcli .
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	lift "github.com/liftbridge-io/liftbridge/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const opTimeout = 2 * time.Second

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: liftcli ready | put <addr> <key> <value> | get <addr> <key>")
		os.Exit(1)
	}
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(exitCode(os.Args[1], err))
	}
}

func run(args []string) error {
	switch args[0] {
	case "ready":
		return ready()
	case "put":
		if len(args) != 4 {
			return errors.New("usage: liftcli put <addr> <key> <value>")
		}
		return put(args[1], args[2], args[3])
	case "get":
		if len(args) != 3 {
			return errors.New("usage: liftcli get <addr> <key>")
		}
		return get(args[1], args[2])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func ready() error {
	id := os.Getenv("FUSS_NODE_ID")
	addr := os.Getenv("FUSS_CLIENT_ADDR")
	if id == "" || addr == "" {
		return errors.New("FUSS_NODE_ID and FUSS_CLIENT_ADDR are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	c, err := dial(ctx, addr)
	if err != nil {
		return err
	}
	defer c.Close()

	meta, err := c.FetchMetadata(ctx)
	if err != nil {
		return err
	}
	brokers := meta.Brokers()
	if len(brokers) != 3 {
		return fmt.Errorf("metadata brokers=%d, want 3", len(brokers))
	}
	var member bool
	for _, b := range brokers {
		if b.ID() == id {
			member = true
			break
		}
	}
	if !member {
		return fmt.Errorf("%s is not in the metadata broker list", id)
	}
	if err := ensureStream(ctx, c, "fuss-ready"); err != nil {
		return err
	}
	info, err := c.FetchPartitionMetadata(ctx, "fuss-ready", 0)
	if err != nil {
		return err
	}
	if info.Leader() == nil || info.Leader().ID() == "" {
		return errors.New("fuss-ready has no partition leader")
	}
	for _, b := range info.ISR() {
		if b.ID() == id {
			fmt.Printf("READY %s\n", id)
			return nil
		}
	}
	return fmt.Errorf("%s is not in the fuss-ready ISR", id)
}

func put(addr, key, value string) error {
	name, err := streamName(key)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	c, err := dial(ctx, addr)
	if err != nil {
		return err
	}
	defer c.Close()
	// Create runs before any publish. A failure here did not write a message.
	if err := ensureStream(ctx, c, name); err != nil {
		return fmt.Errorf("create %s: %w", name, err)
	}
	_, err = c.Publish(ctx, name, []byte(value), lift.AckPolicyAll())
	return err
}

func get(addr, key string) error {
	name, err := streamName(key)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	c, err := dial(ctx, addr)
	if err != nil {
		return err
	}
	defer c.Close()

	// fuss-ready is created before the workload. A metadata view that does not
	// list it has not caught up, so a missing key stream is not absence.
	// One broker can list fuss-ready and still be replaying later creates, so
	// absence needs two brokers that both omit the key stream.
	meta, err := c.FetchMetadata(ctx)
	if err != nil {
		return err
	}
	if meta.GetStream("fuss-ready") == nil {
		return errors.New("metadata is missing fuss-ready")
	}
	if meta.GetStream(name) == nil {
		known, err := streamKnown(ctx, meta, name)
		if err != nil || !known {
			return err
		}
	}
	info, err := c.FetchPartitionMetadata(ctx, name, 0)
	if err != nil {
		return err
	}
	hw := info.HighWatermark()
	// An empty log has no committed message. A high watermark that is still
	// unset while the log has data is a leader that has not recovered its
	// commit point, which is not a confirmed empty read.
	if hw < 0 {
		logPartitionRead(info, -1)
		if info.NewestOffset() < 0 {
			return nil
		}
		return errors.New("high watermark is unset")
	}

	got := make(chan readValue, 1)
	subErr := make(chan error, 1)
	err = c.Subscribe(ctx, name, func(msg *lift.Message, err error) {
		if msg != nil && msg.Offset() == hw {
			select {
			case got <- readValue{offset: msg.Offset(), value: append([]byte(nil), msg.Value()...)}:
			default:
			}
		}
		if err != nil {
			select {
			case subErr <- err:
			default:
			}
		}
	}, lift.StartAtOffset(hw), lift.StopAtOffset(hw))
	if err != nil {
		logPartitionRead(info, -1)
		return err
	}
	select {
	case v := <-got:
		logPartitionRead(info, v.offset)
		_, err = os.Stdout.Write(v.value)
		return err
	case err := <-subErr:
		select {
		case v := <-got:
			logPartitionRead(info, v.offset)
			_, werr := os.Stdout.Write(v.value)
			return werr
		default:
			logPartitionRead(info, -1)
			return err
		}
	case <-ctx.Done():
		select {
		case v := <-got:
			logPartitionRead(info, v.offset)
			_, werr := os.Stdout.Write(v.value)
			return werr
		default:
			logPartitionRead(info, -1)
			return ctx.Err()
		}
	}
}

type readValue struct {
	offset int64
	value  []byte
}

func logPartitionRead(info *lift.PartitionInfo, gotOffset int64) {
	if info == nil {
		return
	}
	leader := ""
	if b := info.Leader(); b != nil {
		leader = b.ID()
	}
	ids := make([]string, 0, len(info.ISR()))
	for _, b := range info.ISR() {
		if b != nil {
			ids = append(ids, b.ID())
		}
	}
	line := fmt.Sprintf("leader=%s isr=%s hw=%d newest=%d got_offset=%d\n",
		leader, strings.Join(ids, ","), info.HighWatermark(), info.NewestOffset(), gotOffset)
	fmt.Fprint(os.Stderr, line)
	if path := os.Getenv("LIFTCLI_TRACE"); path != "" {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			fmt.Fprintf(os.Stderr, "liftcli trace: %v\n", err)
			return
		}
		_, _ = f.WriteString(line)
		_ = f.Close()
	}
}

func dial(ctx context.Context, addr string) (lift.Client, error) {
	return lift.ConnectCtx(ctx, []string{addr},
		lift.AckWaitTime(opTimeout),
		lift.MetadataRefreshInterval(time.Second),
	)
}

// streamKnown reports whether name exists. A missing stream is confirmed
// only when two brokers list fuss-ready and both omit name. One broker
// replaying Raft can list fuss-ready before it applies a later create.
func streamKnown(ctx context.Context, meta *lift.Metadata, name string) (bool, error) {
	missing := 0
	var firstErr error
	for _, b := range meta.Brokers() {
		if ctx.Err() != nil {
			break
		}
		c, err := dial(ctx, b.Addr())
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		view, err := c.FetchMetadata(ctx)
		c.Close()
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if view.GetStream("fuss-ready") == nil {
			continue
		}
		if view.GetStream(name) != nil {
			return true, nil
		}
		missing++
	}
	if missing >= 2 {
		return false, nil
	}
	if firstErr != nil {
		return false, firstErr
	}
	return false, errors.New("fewer than 2 brokers confirm the stream is absent")
}

func ensureStream(ctx context.Context, c lift.Client, name string) error {
	err := c.CreateStream(ctx, name, lift.ReplicationFactor(3), lift.MinISR(2), lift.Partitions(1))
	if err == nil || errors.Is(err, lift.ErrStreamExists) {
		return nil
	}
	return err
}

func streamName(key string) (string, error) {
	if key == "" || strings.ContainsAny(key, "/\\,<>:\"|?*") || strings.TrimSpace(key) != key {
		return "", fmt.Errorf("invalid key %q", key)
	}
	return "fuss-" + key, nil
}

func exitCode(cmd string, err error) int {
	if cmd != "put" {
		return 1
	}
	if createFailed(err) || !indeterminate(err) {
		return 1
	}
	code := os.Getenv("FUSS_INFO_EXIT_CODE")
	if code == "" {
		code = "120"
	}
	var n int
	if _, scanErr := fmt.Sscan(code, &n); scanErr != nil || n <= 0 {
		return 120
	}
	return n
}

func createFailed(err error) bool {
	return err != nil && strings.HasPrefix(err.Error(), "create ")
}

func indeterminate(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, lift.ErrAckTimeout) || errors.Is(err, lift.ErrBrokerUnavailable) || errors.Is(err, lift.ErrNoBrokers) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	switch status.Code(err) {
	case codes.OK, codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied, codes.FailedPrecondition, codes.OutOfRange, codes.Unimplemented, codes.Unauthenticated:
		return false
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable, codes.Aborted, codes.ResourceExhausted, codes.Internal, codes.Unknown, codes.DataLoss:
		return true
	default:
		msg := strings.ToLower(err.Error())
		for _, s := range []string{"timeout", "connection refused", "connection reset", "broken pipe", "transport", "unavailable", "eof"} {
			if strings.Contains(msg, s) {
				return true
			}
		}
		return false
	}
}
