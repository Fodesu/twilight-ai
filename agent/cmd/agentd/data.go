package main

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/felinics/twilight/agent/config"
)

func defaultDataDir() string {
	dir, err := config.DefaultDir()
	if err != nil {
		return filepath.Join(".", ".twilight-agent")
	}
	return filepath.Join(dir, "session")
}

// A link preserves the existing ledger, content, settings and titles together.
// It also lets an already-running daemon finish writing to the same store.
func preserveDefaultSessions(path string) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	root, err := os.UserConfigDir()
	if err != nil {
		return err
	}
	legacy := filepath.Join(root, "twilight", "agent")
	info, err := os.Stat(filepath.Join(legacy, "sessions"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return errors.New("legacy session path must be a directory")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	if err := os.Symlink(legacy, path); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}
