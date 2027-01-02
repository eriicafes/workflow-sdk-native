package core_test

import (
	"context"
	"errors"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The embedded module speaks the protocol version of the types beside it.
func TestEmbeddedModule(t *testing.T) {
	ctx := context.Background()
	c, err := core.New(ctx)
	if errors.Is(err, core.ErrNotEmbedded) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	instance, err := c.Instantiate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close(ctx)
	version, err := instance.ProtocolVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if version != protocol.Version {
		t.Fatalf("the module speaks protocol %d, the types %d", version, protocol.Version)
	}
}

// An instance's memory grows to hold a large input and keeps its size
// after.
func TestInstanceMemorySize(t *testing.T) {
	ctx := context.Background()
	c, err := core.New(ctx)
	if errors.Is(err, core.ErrNotEmbedded) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	instance, err := c.Instantiate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close(ctx)
	initial := instance.MemorySize()
	if initial == 0 {
		t.Fatal("the instance has no memory")
	}
	const large = 8 << 20
	if _, _, err := instance.StartCall(ctx, make([]byte, large)); err == nil {
		t.Fatal("the core decoded zeros as a CallStart")
	}
	grown := instance.MemorySize()
	if grown < large {
		t.Fatalf("memory of %d bytes after an input of %d, from %d", grown, large, initial)
	}
	if _, err := instance.ProtocolVersion(ctx); err != nil {
		t.Fatal(err)
	}
	if size := instance.MemorySize(); size != grown {
		t.Fatalf("memory of %d bytes, want it kept at %d", size, grown)
	}
	t.Logf("memory: %d bytes at first, %d after an input of %d", initial, grown, large)
}

// A World answers a call session's reads for a run_created, then a
// run_started, from a map and commits what it asks to commit.
func TestCallSession(t *testing.T) {
	s := newMemoryStore(t)
	s.startRun()
	got := s.runs[benchRunID]
	if got.Run.Status != protocol.StatusRunning || got.EventCount != 2 || got.SeqInBand != 2 {
		t.Fatalf("after run_started: %+v", got)
	}
	if len(s.log) != 2 || s.log[1].EventType != "run_started" || s.log[1].EventID != "evnt_00000000000000000000000002" {
		t.Fatalf("log: %+v", s.log)
	}
}

// rawData encodes an event's data as the core takes it.
func rawData(tb testing.TB, data any) protocol.RawValue {
	tb.Helper()
	encoded, err := protocol.Marshal(data)
	if err != nil {
		tb.Fatal(err)
	}
	return encoded
}
