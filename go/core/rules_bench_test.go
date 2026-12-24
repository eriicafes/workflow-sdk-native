package core_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// memoryWorld is a World that keeps its records in memory and decides its
// writes with a rules session, counting the rounds and reads they take.
type memoryWorld struct {
	tb       testing.TB
	instance *core.Instance
	runs     map[protocol.RunID]protocol.RunRecord
	steps    map[protocol.StepID]protocol.Step
	log      []protocol.Event
	now      protocol.Timestamp
	rounds   int
	reads    int
	// references sends the rules references in place of payloads, and
	// referenced counts the payloads it sent so.
	references bool
	referenced int
}

const benchRunID protocol.RunID = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX"

func newMemoryWorld(tb testing.TB, opts ...core.Option) *memoryWorld {
	tb.Helper()
	ctx := context.Background()
	c, err := core.New(ctx, opts...)
	if errors.Is(err, core.ErrNotEmbedded) {
		tb.Skip(err)
	}
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { c.Close(ctx) })
	instance, err := c.Instantiate(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	return &memoryWorld{
		tb: tb, instance: instance, now: 1742984105076,
		runs: map[protocol.RunID]protocol.RunRecord{}, steps: map[protocol.StepID]protocol.Step{},
	}
}

// create decides one events.create and commits it.
func (w *memoryWorld) create(event protocol.NewEvent, options *protocol.EventsCreateOptions) {
	w.tb.Helper()
	ctx := context.Background()
	call := protocol.RulesCall{EventsCreate: &protocol.RulesCallEventsCreate{
		Input: protocol.EventsCreateInput{RunID: benchRunID, Event: event, Options: options},
	}}
	var payloads *protocol.RulesPayloads
	if w.references {
		payloads = protocol.ReferencePayloads(&call)
		w.referenced += payloads.Len()
	}
	start, err := protocol.Marshal(protocol.RulesStart{
		Call:   call,
		Now:    w.now,
		Limits: protocol.RulesLimits{MaxEvents: 25000, HookRetentionDays: 30},
	})
	if err != nil {
		w.tb.Fatal(err)
	}
	session, output, err := w.instance.StartRules(ctx, start)
	if err != nil {
		w.tb.Fatal(err)
	}
	defer session.Free(ctx)
	for {
		var next protocol.RulesNext
		if err := protocol.Unmarshal(output, &next); err != nil {
			w.tb.Fatal(err)
		}
		if next.Done != nil {
			if payloads != nil {
				if err := payloads.Resolve(&next.Done.Decision); err != nil {
					w.tb.Fatal(err)
				}
			}
			w.commit(next.Done.Decision)
			return
		}
		w.rounds++
		w.reads += len(next.Read.Reads)
		var answer protocol.RulesAnswer
		for _, read := range next.Read.Reads {
			answer.Answers = append(answer.Answers, w.read(read))
		}
		message, err := protocol.Marshal(answer)
		if err != nil {
			w.tb.Fatal(err)
		}
		if output, err = session.Send(ctx, message); err != nil {
			w.tb.Fatal(err)
		}
	}
}

func (w *memoryWorld) read(read protocol.RulesRead) protocol.RulesRecord {
	none := protocol.RulesRecord{None: &protocol.RulesRecordNone{}}
	switch {
	case read.Run != nil:
		if run, ok := w.runs[read.Run.RunID]; ok {
			return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: run}}
		}
	case read.RunAnyTag != nil:
		if run, ok := w.runs[read.RunAnyTag.RunID]; ok {
			return protocol.RulesRecord{Run: &protocol.RulesRecordRun{Record: run}}
		}
	case read.LastSlot != nil:
		if len(w.log) > 0 {
			return protocol.RulesRecord{Slot: &protocol.RulesRecordSlot{Slot: uint64(len(w.log))}}
		}
	case read.Step != nil:
		if step, ok := w.steps[read.Step.StepID]; ok {
			return protocol.RulesRecord{Step: &protocol.RulesRecordStep{Step: step}}
		}
	case read.Events != nil:
		return protocol.RulesRecord{Events: &protocol.RulesRecordEvents{}}
	}
	return none
}

func (w *memoryWorld) commit(decision protocol.RulesDecision) {
	w.tb.Helper()
	if decision.Error != nil {
		w.tb.Fatalf("refused: %s", decision.Error.Message)
	}
	w.log = append(w.log, decision.Events...)
	for _, write := range decision.Writes {
		switch {
		case write.PutRun != nil:
			w.runs[write.PutRun.Record.Run.RunID] = write.PutRun.Record
		case write.PutStep != nil:
			// Like go-workflow's Worlds, the record keeps its payloads in
			// the events.
			step := write.PutStep.Step
			step.Input, step.Output, step.Error = nil, nil, nil
			w.steps[step.StepID] = step
		default:
			w.tb.Fatalf("unexpected write %+v", write)
		}
	}
}

// startRun creates and starts the run, and returns its in-band count.
func (w *memoryWorld) startRun() uint64 {
	w.create(protocol.NewEvent{
		EventType: "run_created", SpecVersion: 9,
		Data: rawData(w.tb, protocol.RunCreatedData{WorkflowName: "order", DeploymentID: "dpl_1", Input: protocol.Payload("devl[1]")}),
	}, nil)
	expected := uint64(1)
	w.create(protocol.NewEvent{EventType: "run_started", SpecVersion: 9}, w.inBand(expected))
	return expected + 1
}

func (w *memoryWorld) inBand(expected uint64) *protocol.EventsCreateOptions {
	count := uint64(len(w.log))
	return &protocol.EventsCreateOptions{InBand: true, ExpectedSeqInBand: &expected, EventCount: &count}
}

// step runs one inline step in-band: its first step_started, with its
// input, and its step_completed. It returns the next in-band count.
func (w *memoryWorld) step(expected uint64, id string, payload protocol.Payload) uint64 {
	w.create(protocol.NewEvent{
		EventType: "step_started", SpecVersion: 9, CorrelationID: id, OccurredAt: &w.now,
		Data: rawData(w.tb, protocol.StepStartedData{StepName: "add", Input: payload, Inline: true, WorkflowName: "order", Attempt: 1}),
	}, w.inBand(expected))
	expected++
	w.create(protocol.NewEvent{
		EventType: "step_completed", SpecVersion: 9, CorrelationID: id, OccurredAt: &w.now,
		Data: rawData(w.tb, protocol.StepResultData{StepName: "add", Result: payload, Attempt: 1}),
	}, w.inBand(expected))
	return expected + 1
}

// The rules take one round of reads for each of an inline step's writes.
func TestRulesStepRounds(t *testing.T) {
	w := newMemoryWorld(t)
	expected := w.startRun()
	w.rounds, w.reads = 0, 0
	w.step(expected, "step_1", protocol.Payload("devl[1]"))
	if w.rounds != 2 {
		t.Fatalf("an inline step took %d rounds, want 2", w.rounds)
	}
	t.Logf("an inline step read %d records in %d rounds", w.reads, w.rounds)
}

// A World that sends the rules references in place of payloads stores the
// events they decide with its payloads.
func TestRulesPayloadReferences(t *testing.T) {
	w := newMemoryWorld(t)
	w.references = true
	expected := w.startRun()
	input := protocol.Payload("devl[\"" + strings.Repeat("a", protocol.ReferencedPayloadSize) + "\"]")
	result := protocol.Payload("devl[2]")
	w.create(protocol.NewEvent{
		EventType: "step_started", SpecVersion: 9, CorrelationID: "step_1",
		Data: rawData(w.tb, protocol.StepStartedData{StepName: "add", Input: input, Inline: true, WorkflowName: "order", Attempt: 1}),
	}, w.inBand(expected))
	w.create(protocol.NewEvent{
		EventType: "step_completed", SpecVersion: 9, CorrelationID: "step_1",
		Data: rawData(w.tb, protocol.StepResultData{StepName: "add", Result: result, Attempt: 1}),
	}, w.inBand(expected+1))
	if got := eventField(t, w.log[0], "input"); string(got.([]byte)) != "devl[1]" {
		t.Fatalf("run_created input %q", got)
	}
	if got := eventField(t, w.log[2], "input"); string(got.([]byte)) != string(input) {
		t.Fatalf("step_started input %q", got)
	}
	if w.referenced != 1 {
		t.Fatalf("%d payloads were sent as references, want the step's input", w.referenced)
	}
	if got := eventField(t, w.log[3], "result"); string(got.([]byte)) != "devl[2]" {
		t.Fatalf("step_completed result %q", got)
	}
}

// BenchmarkRulesStep decides an inline step's step_started and
// step_completed through a rules session, with payloads of each size, sent
// whole and as references.
func BenchmarkRulesStep(b *testing.B) {
	for _, size := range []int{100, 100 << 10} {
		for _, references := range []bool{false, true} {
			name := fmt.Sprintf("payload=%d", size)
			if references {
				name += "/references"
			}
			b.Run(name, func(b *testing.B) { benchmarkRulesStep(b, size, references) })
		}
	}
}

func benchmarkRulesStep(b *testing.B, size int, references bool) {
	{
		{
			w := newMemoryWorld(b)
			w.references = references
			expected := w.startRun()
			payload := make(protocol.Payload, size)
			for i := range payload {
				payload[i] = byte('a' + i%26)
			}
			w.rounds, w.reads = 0, 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				expected = w.step(expected, fmt.Sprintf("step_%d", i), payload)
			}
			b.ReportMetric(float64(w.reads)/float64(b.N), "reads/step")
			b.ReportMetric(float64(w.rounds)/float64(b.N), "rounds/step")
		}
	}
}

// eventField returns a field of an event's data.
func eventField(tb testing.TB, event protocol.Event, field string) any {
	tb.Helper()
	var data map[string]any
	if err := protocol.Unmarshal(event.Data, &data); err != nil {
		tb.Fatal(err)
	}
	return data[field]
}
