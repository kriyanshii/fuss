//go:build linux

package crashfs

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestCorruptReadSameHandleDirect(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	if err := CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backingDir, mountDir := t.TempDir(), t.TempDir()
	mount, err := MountWithOptions(backingDir, mountDir, MountOptions{IOMode: IOModeDirect})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mount.Close(); err != nil {
			t.Error(err)
		}
	})

	orig := []byte("0123456789abcdef")
	path := filepath.Join(mountDir, "data.wal")
	wf, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wf.Write(orig); err != nil {
		_ = wf.Close()
		t.Fatal(err)
	}
	if err := wf.Sync(); err != nil {
		_ = wf.Close()
		t.Fatal(err)
	}
	if err := wf.Close(); err != nil {
		t.Fatal(err)
	}

	ctrl := mount.CorruptReads()
	ctrl.Activate(1, 42, CorruptReadConfig{Bits: 3, Probability: 1, Mode: "flip"})

	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	got := make([]byte, len(orig))
	if _, err := io.ReadFull(f, got); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if bytes.Equal(got, orig) {
		_ = f.Close()
		t.Fatal("direct read returned uncorrupted bytes")
	}

	hits, flipped, ok := ctrl.ClearGen(1)
	if !ok || hits < 1 || flipped < 1 {
		_ = f.Close()
		t.Fatalf("ClearGen hits=%d bytes=%d ok=%v", hits, flipped, ok)
	}

	if _, err := f.Seek(0, io.SeekStart); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	clean := make([]byte, len(orig))
	if _, err := io.ReadFull(f, clean); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(clean, orig) {
		t.Fatalf("read after ClearGen = %q, want original", clean)
	}
	backing, err := os.ReadFile(filepath.Join(backingDir, "data.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(backing, orig) {
		t.Fatalf("backing file mutated: %q", backing)
	}
}

func TestCorruptReadGlobIsolation(t *testing.T) {
	device, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		t.Skipf("/dev/fuse unavailable: %v", err)
	}
	device.Close()
	if err := CheckSupport(); err != nil {
		t.Skipf("crashfs unsupported: %v", err)
	}

	backingDir, mountDir := t.TempDir(), t.TempDir()
	mount, err := MountWithOptions(backingDir, mountDir, MountOptions{IOMode: IOModeDirect})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mount.Close(); err != nil {
			t.Error(err)
		}
	})

	partRel := filepath.Join("bucket", "obj", "part.1")
	metaRel := filepath.Join("bucket", "obj", "xl.meta")
	if err := os.MkdirAll(filepath.Join(mountDir, "bucket", "obj"), 0o700); err != nil {
		t.Fatal(err)
	}
	partOrig := []byte("part-bytes-1234")
	metaOrig := []byte("meta-bytes-5678")
	writeSync := func(rel string, data []byte) {
		t.Helper()
		f, err := os.OpenFile(filepath.Join(mountDir, rel), os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	writeSync(partRel, partOrig)
	writeSync(metaRel, metaOrig)

	mount.CorruptReads().Activate(1, 9, CorruptReadConfig{Glob: "**/part.*", Bits: 2, Probability: 1, Mode: "flip"})

	partGot, err := os.ReadFile(filepath.Join(mountDir, partRel))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(partGot, partOrig) {
		t.Fatal("glob **/part.* did not corrupt bucket/obj/part.1")
	}
	metaGot, err := os.ReadFile(filepath.Join(mountDir, metaRel))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(metaGot, metaOrig) {
		t.Fatalf("xl.meta was corrupted: %q", metaGot)
	}
	hits, _ := mount.CorruptReads().Clear()
	if hits < 1 {
		t.Fatalf("hits=%d, want >= 1", hits)
	}
}
