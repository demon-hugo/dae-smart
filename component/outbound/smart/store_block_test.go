//go:build !windows

// SPDX-License-Identifier: AGPL-3.0-only

package smart

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestOpenRejectsSpecialStateFilesWithoutBlocking(t *testing.T) {
	for _, kind := range []string{"key", "snapshot"} {
		t.Run(kind, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "state")
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			var path string
			if kind == "key" {
				path = filepath.Join(dir, "key")
			} else {
				e := New()
				if err := e.Open(dir, "group"); err != nil {
					t.Fatal(err)
				}
				path = e.StatePath()
				if err := e.Close(); err != nil {
					t.Fatal(err)
				}
			}
			if err := syscall.Mkfifo(path, 0600); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				e := New()
				err := e.Open(dir, "group")
				_ = e.Close()
				done <- err
			}()
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("special state file accepted")
				}
			case <-time.After(time.Second):
				t.Fatal("Open blocked on special state file")
			}
		})
	}
}
