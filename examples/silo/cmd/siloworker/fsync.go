package main

import (
	"fmt"
	"os"
	"path/filepath"
)

func fsyncTree(root string) error {
	return filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		syncErr := f.Sync()
		closeErr := f.Close()
		if syncErr != nil {
			return fmt.Errorf("fsync %s: %w", path, syncErr)
		}
		return closeErr
	})
}
