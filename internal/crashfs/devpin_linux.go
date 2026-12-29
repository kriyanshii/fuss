//go:build linux

package crashfs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

const maxDevPinAttempts = 8

// remountMu serializes FUSE minor allocation across power_cut remounts so a
// pin can occupy the freed st_dev before the replacement crashfs is mounted.
var remountMu sync.Mutex

type pinRoot struct {
	fs.Inode
}

func (n *pinRoot) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	out.Mode = fuse.S_IFDIR | 0o755
	return 0
}

type devPin struct {
	dir    string
	server *fuse.Server
	served chan struct{}
}

func mountDevPin() (*devPin, error) {
	dir, err := os.MkdirTemp("", "fuss-devpin-*")
	if err != nil {
		return nil, err
	}
	zero := time.Duration(0)
	opts := &fs.Options{
		EntryTimeout: &zero, AttrTimeout: &zero, NegativeTimeout: &zero,
		MountOptions: fuse.MountOptions{
			Name: "fuss-devpin", FsName: "fuss-devpin",
			DisableReadDirPlus: true,
			DisableSplice:      true,
		},
	}
	server, err := fuse.NewServer(fs.NewNodeFS(&pinRoot{}, opts), dir, &opts.MountOptions)
	if err != nil {
		_ = os.RemoveAll(dir)
		if mounted, checkErr := isMounted(dir); mounted || checkErr != nil {
			err = errors.Join(err, checkErr, detach(dir))
		}
		return nil, fmt.Errorf("mount fuss-devpin at %s: %w", dir, err)
	}
	pin := &devPin{dir: dir, server: server, served: make(chan struct{})}
	go func() { defer close(pin.served); server.Serve() }()
	if err := server.WaitMount(); err != nil {
		_ = pin.close()
		return nil, fmt.Errorf("initialize fuss-devpin at %s: %w", dir, err)
	}
	return pin, nil
}

func (p *devPin) close() error {
	if p == nil {
		return nil
	}
	var errs []error
	if p.dir != "" {
		if err := unmountPath(p.dir); err != nil {
			if mounted, checkErr := isMounted(p.dir); mounted || checkErr != nil {
				errs = append(errs, err, checkErr, detach(p.dir))
			}
		}
	}
	if p.served != nil {
		timer := time.NewTimer(1500 * time.Millisecond)
		select {
		case <-p.served:
		case <-timer.C:
			errs = append(errs, fmt.Errorf("drain fuss-devpin %s: %w", p.dir, context.DeadlineExceeded))
		}
		timer.Stop()
	}
	if p.dir != "" {
		if err := os.RemoveAll(p.dir); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func unmountPath(path string) error {
	helpers := mountHelpers()
	if len(helpers) == 0 {
		return fmt.Errorf("unmount %s: no fusermount helper", path)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	for {
		cmd := exec.CommandContext(ctx, helpers[0], "-u", "--", path)
		cmd.Env = append(os.Environ(), "LC_ALL=C")
		output, err := cmd.CombinedOutput()
		if err == nil {
			return nil
		}
		if mounted, checkErr := isMounted(path); checkErr == nil && !mounted {
			return nil
		}
		if !strings.Contains(strings.ToLower(string(output)), "busy") || ctx.Err() != nil {
			return fmt.Errorf("unmount %s: %w: %s", path, err, strings.TrimSpace(string(output)))
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("unmount %s: %w after retry: %w", path, unix.EBUSY, ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func releaseDevPins(pins []*devPin) error {
	var errs []error
	for i := len(pins) - 1; i >= 0; i-- {
		if err := pins[i].close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func mountDev(path string) (uint64, error) {
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Dev), nil
}

// MountFrozenRotated remounts crashfs at mountDir while occupying the previous
// FUSE minor with temporary fuss-devpin mounts so st_dev changes across power_cut.
func MountFrozenRotated(backingDir, mountDir string, opts MountOptions, oldDev uint64) (*FS, error) {
	remountMu.Lock()
	defer remountMu.Unlock()

	var pins []*devPin
	defer func() { _ = releaseDevPins(pins) }()

	addPin := func() error {
		pin, err := mountDevPin()
		if err != nil {
			return err
		}
		pins = append(pins, pin)
		return nil
	}

	if oldDev != 0 {
		if err := addPin(); err != nil {
			return nil, err
		}
	}

	for attempt := 0; attempt < maxDevPinAttempts; attempt++ {
		next, err := MountFrozenWithOptions(backingDir, mountDir, opts)
		if err != nil {
			return nil, err
		}
		newDev, statErr := mountDev(mountDir)
		if statErr != nil {
			_ = next.Close()
			return nil, statErr
		}
		next.lastDev = newDev
		if oldDev == 0 || newDev != oldDev {
			return next, nil
		}
		if err := next.Close(); err != nil {
			return nil, err
		}
		if err := addPin(); err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("crashfs remount at %s reused st_dev %d after %d pin attempts", mountDir, oldDev, maxDevPinAttempts)
}
