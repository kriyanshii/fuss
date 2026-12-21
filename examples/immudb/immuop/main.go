// Command immuop is a minimal gRPC client helper for Fuss crashfs probes against immudb.
//
//	immuop health <addr>
//	immuop init-bootstrap <addr> <dataDir>
//	immuop put-default <addr> <key> <value>
//	immuop get-default <addr> <key> <ignored>
//	immuop put-newdb <addr> <key> <value>
//	immuop get-newdb <addr> <key> <ignored>
package main

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/codenotary/immudb/pkg/api/schema"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	adminUser       = "immudb"
	adminPass       = "immudb"
	defaultDB       = "defaultdb"
	defaultInfoExit = 120
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) < 2 {
		fmt.Fprintf(os.Stderr, "usage: immuop <op> <addr> ...\n")
		return 1
	}

	op, addr := args[0], args[1]
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial %s: %v\n", addr, err)
		return exitForOp(op)
	}
	defer conn.Close()
	cli := schema.NewImmuServiceClient(conn)

	switch op {
	case "health":
		resp, err := cli.Health(ctx, &emptypb.Empty{})
		if err != nil {
			fmt.Fprintf(os.Stderr, "health: %v\n", err)
			return 1
		}
		if !resp.Status {
			fmt.Fprintf(os.Stderr, "health: status=false\n")
			return 1
		}
		fmt.Println("OK")
		return 0

	case "init-bootstrap":
		if len(args) != 3 {
			fmt.Fprintf(os.Stderr, "usage: immuop init-bootstrap <addr> <dataDir>\n")
			return 1
		}
		return initBootstrap(ctx, cli, args[2])

	case "put-default":
		if len(args) != 4 {
			fmt.Fprintf(os.Stderr, "usage: immuop put-default <addr> <key> <value>\n")
			return 1
		}
		return putDefault(ctx, cli, args[2], args[3])

	case "get-default":
		if len(args) != 4 {
			fmt.Fprintf(os.Stderr, "usage: immuop get-default <addr> <key> <ignored>\n")
			return 1
		}
		return getDefault(ctx, cli, args[2])

	case "put-newdb":
		if len(args) != 4 {
			fmt.Fprintf(os.Stderr, "usage: immuop put-newdb <addr> <key> <value>\n")
			return 1
		}
		return putNewDB(ctx, cli, args[2], args[3])

	case "get-newdb":
		if len(args) != 4 {
			fmt.Fprintf(os.Stderr, "usage: immuop get-newdb <addr> <key> <ignored>\n")
			return 1
		}
		return getNewDB(ctx, cli, args[2])
	}

	fmt.Fprintf(os.Stderr, "unknown op %q\n", op)
	return 1
}

func exitForOp(op string) int {
	if op == "put-default" || op == "put-newdb" {
		return infoExit()
	}
	return 1
}

func parseKeyNum(key string) (string, error) {
	n, ok := strings.CutPrefix(key, "k")
	if !ok || n == "" {
		return "", fmt.Errorf("%q is not k<n>", key)
	}
	for _, c := range n {
		if c < '0' || c > '9' {
			return "", fmt.Errorf("%q is not k<n>", key)
		}
	}
	return n, nil
}

func openSession(ctx context.Context, cli schema.ImmuServiceClient, dbName string) (context.Context, func(), error) {
	resp, err := cli.OpenSession(ctx, &schema.OpenSessionRequest{
		Username:     []byte(adminUser),
		Password:     []byte(adminPass),
		DatabaseName: dbName,
	})
	if err != nil {
		return nil, nil, err
	}
	sctx := metadata.NewOutgoingContext(ctx, metadata.Pairs("sessionid", resp.SessionID))
	cleanup := func() {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		cctx = metadata.NewOutgoingContext(cctx, metadata.Pairs("sessionid", resp.SessionID))
		_, _ = cli.CloseSession(cctx, &emptypb.Empty{})
	}
	return sctx, cleanup, nil
}

func initBootstrap(ctx context.Context, cli schema.ImmuServiceClient, dataDir string) int {
	resp, err := cli.Health(ctx, &emptypb.Empty{})
	if err != nil || !resp.Status {
		fmt.Fprintf(os.Stderr, "health: %v\n", err)
		return 1
	}

	// Open defaultdb and read its current state so lazy DBManager initialization
	// creates defaultdb's tx/commit/val_0/aht/index directories before we fsync.
	sctx, closeSess, err := openSession(ctx, cli, defaultDB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open defaultdb session: %v\n", err)
		return 1
	}
	_, err = cli.CurrentState(sctx, &emptypb.Empty{})
	closeSess()
	if err != nil {
		fmt.Fprintf(os.Stderr, "defaultdb current state: %v\n", err)
		return 1
	}

	if err := syncTree(dataDir); err != nil {
		fmt.Fprintf(os.Stderr, "sync data tree %s: %v\n", dataDir, err)
		return 1
	}
	return 0
}

// syncTree fsyncs all regular files and directories under root (bottom-up) using read-only opens.
func syncTree(root string) error {
	var dirs []string
	var files []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			dirs = append(dirs, p)
		} else if d.Type().IsRegular() {
			files = append(files, p)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := syncPath(f); err != nil {
			return err
		}
	}
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := syncPath(dirs[i]); err != nil {
			return err
		}
	}
	return nil
}

func syncPath(p string) error {
	f, err := os.Open(p)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func putDefault(ctx context.Context, cli schema.ImmuServiceClient, key, value string) int {
	if value == "" {
		fmt.Fprintf(os.Stderr, "empty payload\n")
		return 1
	}
	sctx, closeSess, err := openSession(ctx, cli, defaultDB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open defaultdb: %v\n", err)
		return infoExit()
	}
	defer closeSess()

	_, err = cli.Set(sctx, &schema.SetRequest{
		KVs: []*schema.KeyValue{{Key: []byte(key), Value: []byte(value)}},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "set defaultdb %s: %v\n", key, err)
		return infoExit()
	}
	return 0
}

func getDefault(ctx context.Context, cli schema.ImmuServiceClient, key string) int {
	sctx, closeSess, err := openSession(ctx, cli, defaultDB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open defaultdb: %v\n", err)
		return 1
	}
	defer closeSess()

	entry, err := cli.Get(sctx, &schema.KeyRequest{Key: []byte(key)})
	if err != nil {
		if isKeyNotFound(err) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "get defaultdb %s: %v\n", key, err)
		return 1
	}
	if _, err := os.Stdout.Write(entry.Value); err != nil {
		fmt.Fprintf(os.Stderr, "stdout: %v\n", err)
		return 1
	}
	return 0
}

func putNewDB(ctx context.Context, cli schema.ImmuServiceClient, key, value string) int {
	if value == "" {
		fmt.Fprintf(os.Stderr, "empty payload\n")
		return 1
	}
	n, err := parseKeyNum(key)
	if err != nil {
		fmt.Fprintf(os.Stderr, "key: %v\n", err)
		return 1
	}
	dbName := "db_new_" + n

	sctx, closeSess, err := openSession(ctx, cli, defaultDB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open defaultdb: %v\n", err)
		return infoExit()
	}
	_, err = cli.CreateDatabaseV2(sctx, &schema.CreateDatabaseRequest{
		Name:        dbName,
		IfNotExists: true,
		Settings: &schema.DatabaseNullableSettings{
			Autoload:      &schema.NullableBool{Value: true},
			SyncFrequency: &schema.NullableMilliseconds{Value: 0},
		},
	})
	closeSess()
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		fmt.Fprintf(os.Stderr, "create database %s: %v\n", dbName, err)
		return infoExit()
	}

	dbCtx, closeDBSess, err := openSession(ctx, cli, dbName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "open %s: %v\n", dbName, err)
		return infoExit()
	}
	defer closeDBSess()

	_, err = cli.Set(dbCtx, &schema.SetRequest{
		KVs: []*schema.KeyValue{{Key: []byte(key), Value: []byte(value)}},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "set %s/%s: %v\n", dbName, key, err)
		return infoExit()
	}
	return 0
}

func getNewDB(ctx context.Context, cli schema.ImmuServiceClient, key string) int {
	n, err := parseKeyNum(key)
	if err != nil {
		fmt.Fprintf(os.Stderr, "key: %v\n", err)
		return 1
	}
	dbName := "db_new_" + n

	dbCtx, closeDBSess, err := openSession(ctx, cli, dbName)
	if err != nil {
		if isDBNotFound(err) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "open %s: %v\n", dbName, err)
		return 1
	}
	defer closeDBSess()

	entry, err := cli.Get(dbCtx, &schema.KeyRequest{Key: []byte(key)})
	if err != nil {
		if isKeyNotFound(err) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "get %s/%s: %v\n", dbName, key, err)
		return 1
	}
	if _, err := os.Stdout.Write(entry.Value); err != nil {
		fmt.Fprintf(os.Stderr, "stdout: %v\n", err)
		return 1
	}
	return 0
}

func isKeyNotFound(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "key not found")
}

func isDBNotFound(err error) bool {
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "database does not exist") || strings.Contains(s, "database not found")
}

func infoExit() int {
	if v := os.Getenv("FUSS_INFO_EXIT_CODE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return defaultInfoExit
}
