package main

import (
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/codenotary/immudb/pkg/api/schema"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestParseKeyNum(t *testing.T) {
	if got, err := parseKeyNum("k0"); err != nil || got != "0" {
		t.Fatalf("k0 -> %q %v", got, err)
	}
	if got, err := parseKeyNum("k14"); err != nil || got != "14" {
		t.Fatalf("k14 -> %q %v", got, err)
	}
	for _, bad := range []string{"", "k", "k-1", "db", "14"} {
		if _, err := parseKeyNum(bad); err == nil {
			t.Fatalf("non k<n> key %q was accepted", bad)
		}
	}
}

func TestSyncTree(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "defaultdb", "tx")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "00000000.tx"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := syncTree(root); err != nil {
		t.Fatalf("syncTree: %v", err)
	}
}

type fakeImmuServer struct {
	schema.UnimplementedImmuServiceServer

	mu         sync.Mutex
	dbs        map[string]map[string][]byte
	sessions   map[string]string
	lastCreate *schema.CreateDatabaseRequest
}

func newFakeImmuServer() *fakeImmuServer {
	return &fakeImmuServer{
		dbs: map[string]map[string][]byte{
			defaultDB: {},
		},
		sessions: map[string]string{},
	}
}

func (f *fakeImmuServer) Health(context.Context, *emptypb.Empty) (*schema.HealthResponse, error) {
	return &schema.HealthResponse{Status: true}, nil
}

func (f *fakeImmuServer) OpenSession(_ context.Context, req *schema.OpenSessionRequest) (*schema.OpenSessionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.dbs[req.DatabaseName]; !ok {
		return nil, status.Errorf(codes.NotFound, "database does not exist")
	}
	id := "sess-" + req.DatabaseName
	f.sessions[id] = req.DatabaseName
	return &schema.OpenSessionResponse{SessionID: id}, nil
}

func (f *fakeImmuServer) CloseSession(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		for _, id := range md.Get("sessionid") {
			delete(f.sessions, id)
		}
	}
	return &emptypb.Empty{}, nil
}

func (f *fakeImmuServer) CurrentState(context.Context, *emptypb.Empty) (*schema.ImmutableState, error) {
	return &schema.ImmutableState{Db: defaultDB}, nil
}

func (f *fakeImmuServer) CreateDatabaseV2(_ context.Context, req *schema.CreateDatabaseRequest) (*schema.CreateDatabaseResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastCreate = req
	if _, ok := f.dbs[req.Name]; !ok {
		f.dbs[req.Name] = map[string][]byte{}
	}
	return &schema.CreateDatabaseResponse{Name: req.Name, Settings: req.Settings}, nil
}

func (f *fakeImmuServer) dbFor(ctx context.Context) (string, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", status.Errorf(codes.Unauthenticated, "missing session")
	}
	ids := md.Get("sessionid")
	if len(ids) == 0 {
		return "", status.Errorf(codes.Unauthenticated, "missing sessionid")
	}
	db, ok := f.sessions[ids[0]]
	if !ok {
		return "", status.Errorf(codes.Unauthenticated, "unknown session")
	}
	return db, nil
}

func (f *fakeImmuServer) Set(ctx context.Context, req *schema.SetRequest) (*schema.TxHeader, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	db, err := f.dbFor(ctx)
	if err != nil {
		return nil, err
	}
	for _, kv := range req.KVs {
		f.dbs[db][string(kv.Key)] = append([]byte(nil), kv.Value...)
	}
	return &schema.TxHeader{Id: 1}, nil
}

func (f *fakeImmuServer) Get(ctx context.Context, req *schema.KeyRequest) (*schema.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	db, err := f.dbFor(ctx)
	if err != nil {
		return nil, err
	}
	val, ok := f.dbs[db][string(req.Key)]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "key not found")
	}
	return &schema.Entry{Key: req.Key, Value: val}, nil
}

func startFakeServer(t *testing.T) (string, *fakeImmuServer) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	fake := newFakeImmuServer()
	schema.RegisterImmuServiceServer(srv, fake)
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String(), fake
}

func TestImmuOpCommands(t *testing.T) {
	addr, fake := startFakeServer(t)

	var out strings.Builder
	if code := captureStdout(&out, func() int { return run([]string{"health", addr}) }); code != 0 || strings.TrimSpace(out.String()) != "OK" {
		t.Fatalf("health exit %d stdout %q", code, out.String())
	}

	dataDir := t.TempDir()
	if code := run([]string{"init-bootstrap", addr, dataDir}); code != 0 {
		t.Fatalf("init-bootstrap exit %d", code)
	}

	if code := run([]string{"put-default", addr, "k1", "v1-0"}); code != 0 {
		t.Fatalf("put-default exit %d", code)
	}
	out.Reset()
	if code := captureStdout(&out, func() int { return run([]string{"get-default", addr, "k1", "ignored"}) }); code != 0 || out.String() != "v1-0" {
		t.Fatalf("get-default exit %d stdout %q", code, out.String())
	}
	out.Reset()
	if code := captureStdout(&out, func() int { return run([]string{"get-default", addr, "k99", "ignored"}) }); code != 0 || out.String() != "" {
		t.Fatalf("missing default key exit %d stdout %q", code, out.String())
	}

	// Missing DB before creation is definitive absence.
	out.Reset()
	if code := captureStdout(&out, func() int { return run([]string{"get-newdb", addr, "k14", "ignored"}) }); code != 0 || out.String() != "" {
		t.Fatalf("missing db exit %d stdout %q", code, out.String())
	}

	if code := run([]string{"put-newdb", addr, "k14", "v1-3"}); code != 0 {
		t.Fatalf("put-newdb exit %d", code)
	}
	if fake.lastCreate == nil || fake.lastCreate.Name != "db_new_14" || !fake.lastCreate.Settings.Autoload.Value || fake.lastCreate.Settings.SyncFrequency.Value != 0 {
		t.Fatalf("unexpected CreateDatabaseV2 request: %+v", fake.lastCreate)
	}
	out.Reset()
	if code := captureStdout(&out, func() int { return run([]string{"get-newdb", addr, "k14", "ignored"}) }); code != 0 || out.String() != "v1-3" {
		t.Fatalf("get-newdb exit %d stdout %q", code, out.String())
	}
}

func captureStdout(dst *strings.Builder, fn func() int) int {
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		panic(err)
	}
	os.Stdout = w
	code := fn()
	w.Close()
	os.Stdout = old
	_, _ = io.Copy(dst, r)
	r.Close()
	return code
}
