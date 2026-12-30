package core_test

import (
	"os"
	"testing"
	"time"

	"github.com/eriicafes/workflow-sdk-native/go/core"
)

// firstDelivery compiles the core, instantiates it and decides a run's
// first two writes, as a process does on its first delivery.
func firstDelivery(tb testing.TB, opts ...core.Option) time.Duration {
	tb.Helper()
	started := time.Now()
	newMemoryStore(tb, opts...).startRun()
	return time.Since(started)
}

// The compiled module is cached in its directory, and a process that finds
// it there doesn't compile the module again.
func TestCompilationCache(t *testing.T) {
	dir := t.TempDir()
	cold := firstDelivery(t, core.WithCacheDir(dir))
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("nothing was cached")
	}
	// The fastest of a few, since a busy machine can stall any one of them.
	warm := firstDelivery(t, core.WithCacheDir(dir))
	for i := 0; i < 5 && warm >= cold/2; i++ {
		warm = min(warm, firstDelivery(t, core.WithCacheDir(dir)))
	}
	off := firstDelivery(t, core.WithoutCache())
	t.Logf("first delivery: %v with a cold cache, %v with a warm one, %v without one", cold, warm, off)
	if warm >= cold/2 {
		t.Errorf("a warm cache took %v, a cold one %v", warm, cold)
	}
}

// A cache directory that can't be used leaves the module compiled without
// one.
func TestCompilationCacheUnusable(t *testing.T) {
	file := t.TempDir() + "/file"
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	firstDelivery(t, core.WithCacheDir(file+"/cache"))
}

// BenchmarkFirstDelivery times a process's first delivery with a cold
// cache, a warm one and none.
func BenchmarkFirstDelivery(b *testing.B) {
	b.Run("cold", func(b *testing.B) {
		for b.Loop() {
			firstDelivery(b, core.WithCacheDir(b.TempDir()))
		}
	})
	b.Run("warm", func(b *testing.B) {
		dir := b.TempDir()
		firstDelivery(b, core.WithCacheDir(dir))
		for b.Loop() {
			firstDelivery(b, core.WithCacheDir(dir))
		}
	})
	b.Run("none", func(b *testing.B) {
		for b.Loop() {
			firstDelivery(b, core.WithoutCache())
		}
	})
}
