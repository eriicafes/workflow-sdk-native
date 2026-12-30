package core

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// A cache directory Load can't write to is used only when it holds a
// compiled module, which Load then reads from it.
func TestCacheReadOnly(t *testing.T) {
	ctx := context.Background()
	module, err := Module()
	if err != nil {
		t.Skip(err)
	}
	filled := t.TempDir()
	started := time.Now()
	core, err := Load(ctx, module, WithCacheDir(filled))
	if err != nil {
		t.Fatal(err)
	}
	cold := time.Since(started)
	core.Close(ctx)
	platforms, err := filepath.Glob(filepath.Join(filled, "wazero-*"))
	if err != nil || len(platforms) != 1 {
		t.Fatalf("platform directories %v: %v", platforms, err)
	}
	empty := t.TempDir()
	if err := os.Mkdir(filepath.Join(empty, filepath.Base(platforms[0])), 0o700); err != nil {
		t.Fatal(err)
	}
	readOnly(t, filled)
	readOnly(t, empty)

	if !cacheUsable(t.TempDir()) {
		t.Error("a writable directory isn't used")
	}
	if cacheUsable(empty) {
		t.Error("a read-only directory holding no module is used")
	}
	if !cacheUsable(filled) {
		t.Error("a read-only directory holding the module isn't used")
	}

	// The fastest of a few, since a busy machine can stall any one of them.
	warm := cold
	for i := 0; i < 5 && warm >= cold/2; i++ {
		started = time.Now()
		core, err = Load(ctx, module, WithCacheDir(filled))
		if err != nil {
			t.Fatal(err)
		}
		warm = min(warm, time.Since(started))
		core.Close(ctx)
	}
	t.Logf("load: %v compiling into the cache, %v from a read-only one", cold, warm)
	if warm >= cold/2 {
		t.Errorf("a read-only cache took %v, compiling %v", warm, cold)
	}
	core, err = Load(ctx, module, WithCacheDir(empty))
	if err != nil {
		t.Fatal(err)
	}
	core.Close(ctx)
}

// readOnly makes dir read-only for the test: through a read-only bind
// mount for root, which file modes don't stop, and its mode otherwise.
func readOnly(t *testing.T, dir string) {
	t.Helper()
	if os.Geteuid() != 0 {
		if err := os.Chmod(dir, 0o555); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(dir, 0o755) })
		return
	}
	if err := syscall.Mount(dir, dir, "", syscall.MS_BIND, ""); err != nil {
		t.Skipf("bind mount: %v", err)
	}
	t.Cleanup(func() { syscall.Unmount(dir, 0) })
	if err := syscall.Mount("", dir, "", syscall.MS_REMOUNT|syscall.MS_BIND|syscall.MS_RDONLY, ""); err != nil {
		t.Skipf("read-only remount: %v", err)
	}
}
