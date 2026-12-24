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
	if _, _, err := instance.StartRules(ctx, make([]byte, large)); err == nil {
		t.Fatal("the core decoded zeros as a RulesStart")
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

// A World drives the rules for a run_created, then a run_started, answering
// their reads from a map and committing what they decide.
func TestRulesSession(t *testing.T) {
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

	const runID protocol.RunID = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX"
	runs := map[protocol.RunID]protocol.RunRecord{}
	var log []protocol.Event
	decide := func(event protocol.NewEvent, options *protocol.EventsCreateOptions) protocol.RulesDecision {
		t.Helper()
		start, err := protocol.Marshal(protocol.RulesStart{
			Call: protocol.RulesCall{EventsCreate: &protocol.RulesCallEventsCreate{
				Input: protocol.EventsCreateInput{RunID: runID, Event: event, Options: options},
			}},
			Now:    1742984105076,
			Limits: protocol.RulesLimits{MaxEvents: 25000, HookRetentionDays: 30},
		})
		if err != nil {
			t.Fatal(err)
		}
		session, output, err := instance.StartRules(ctx, start)
		if err != nil {
			t.Fatal(err)
		}
		defer session.Free(ctx)
		for {
			var next protocol.RulesNext
			if err := protocol.Unmarshal(output, &next); err != nil {
				t.Fatal(err)
			}
			if next.Done != nil {
				return next.Done.Decision
			}
			var answer protocol.RulesAnswer
			for _, read := range next.Read.Reads {
				record := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
				switch {
				case read.Run != nil:
					if run, ok := runs[read.Run.RunID]; ok {
						record = protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: run}}
					}
				case read.LastSlot != nil && len(log) > 0:
					record = protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: uint64(len(log))}}
				}
				answer.Answers = append(answer.Answers, record)
			}
			message, err := protocol.Marshal(answer)
			if err != nil {
				t.Fatal(err)
			}
			if output, err = session.Send(ctx, message); err != nil {
				t.Fatal(err)
			}
		}
	}
	commit := func(decision protocol.RulesDecision) {
		t.Helper()
		if decision.Error != nil {
			t.Fatalf("refused: %s", decision.Error.Message)
		}
		log = append(log, decision.Events...)
		for _, write := range decision.Writes {
			if write.PutRun == nil {
				t.Fatalf("unexpected write %+v", write)
			}
			runs[write.PutRun.Record.Run.RunID] = write.PutRun.Record
		}
	}

	commit(decide(protocol.NewEvent{
		EventType:   "run_created",
		SpecVersion: 9,
		Data: rawData(t, protocol.RunCreatedData{
			WorkflowName: "order",
			DeploymentID: "dpl_1",
			Input:        protocol.Payload("devl[1]"),
		}),
	}, nil))
	if got := runs[runID]; got.Run.Status != protocol.StatusPending || got.EventCount != 1 || got.SeqInBand != 1 {
		t.Fatalf("after run_created: %+v", got)
	}

	expected := uint64(1)
	commit(decide(protocol.NewEvent{EventType: "run_started", SpecVersion: 9},
		&protocol.EventsCreateOptions{InBand: true, ExpectedSeqInBand: &expected}))
	got := runs[runID]
	if got.Run.Status != protocol.StatusRunning || got.EventCount != 2 || got.SeqInBand != 2 {
		t.Fatalf("after run_started: %+v", got)
	}
	if len(log) != 2 || log[1].EventType != "run_started" || log[1].EventID != "evnt_00000000000000000000000002" {
		t.Fatalf("log: %+v", log)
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
