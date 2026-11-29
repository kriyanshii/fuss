package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWaitClientsRetriesEmptyAddr(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 3; i++ {
		node := filepath.Join(dir, fmt.Sprintf("node%d", i))
		if err := os.Mkdir(node, 0o755); err != nil {
			t.Fatal(err)
		}
		// The address file exists before its contents do. A single empty
		// read must not end the wait.
		if err := os.WriteFile(filepath.Join(node, "client"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	errc := make(chan error, 1)
	go func() {
		time.Sleep(80 * time.Millisecond)
		var err error
		for i := 0; i < 3; i++ {
			path := filepath.Join(dir, fmt.Sprintf("node%d", i), "client")
			if werr := publishFile(path, fmt.Sprintf("127.0.0.1:%d\n", 2000+i)); werr != nil {
				err = werr
				break
			}
		}
		errc <- err
	}()
	clients, ok := waitClients(dir, 3, time.Second)
	if werr := <-errc; werr != nil {
		t.Fatal(werr)
	}
	if !ok {
		t.Fatal("gave up while client files were still empty")
	}
	if clients[0] != "127.0.0.1:2000" || clients[1] != "127.0.0.1:2001" || clients[2] != "127.0.0.1:2002" {
		t.Fatalf("clients %v", clients)
	}
}
