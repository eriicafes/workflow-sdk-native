package core_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// memoryStore is a World that keeps its records in memory, whose writes
// call sessions decide, counting the rounds of reads and the reads they
// take.
type memoryStore struct {
	tb       testing.TB
	instance *core.Instance
	runs     map[protocol.RunID]protocol.RunRecord
	steps    map[protocol.StepID]protocol.Step
	log      []protocol.Event
	now      protocol.Timestamp
	rounds   int
	reads    int
}

const benchRunID protocol.RunID = "wrun_01JQ8Z5K3M4N5P6Q7R8S9T0VWX"

func newMemoryStore(tb testing.TB, opts ...core.Option) *memoryStore {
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
	return &memoryStore{
		tb: tb, instance: instance, now: 1742984105076,
		runs: map[protocol.RunID]protocol.RunRecord{}, steps: map[protocol.StepID]protocol.Step{},
	}
}

// create decides one events.create in a call session, committing what it
// asks to commit, and returns its answer.
func (s *memoryStore) create(event protocol.CreateEventRequest, options *protocol.EventsCreateOptions) protocol.CallNextDone {
	s.tb.Helper()
	ctx := context.Background()
	version, err := s.instance.ProtocolVersion(ctx)
	if err != nil {
		s.tb.Fatal(err)
	}
	start, err := protocol.Marshal(protocol.CallStart{
		ProtocolVersion: version,
		Call: protocol.RulesCall{EventsCreate: &protocol.RulesCallEventsCreate{
			Input: protocol.EventsCreateInput{RunID: benchRunID, Event: event, Options: options},
		}},
		Now:          s.now,
		Transactions: protocol.TransactionsOptions{Limits: protocol.TransactionsLimits{MaxEvents: 25000, HookRetentionDays: 30}},
	})
	if err != nil {
		s.tb.Fatal(err)
	}
	session, output, err := s.instance.StartCall(ctx, start)
	if err != nil {
		s.tb.Fatal(err)
	}
	defer session.Free(ctx)
	for {
		var next protocol.CallNext
		if err := protocol.Unmarshal(output, &next); err != nil {
			s.tb.Fatal(err)
		}
		var answer protocol.TransactionAnswer
		switch {
		case next.Done != nil:
			if next.Done.Result.Err != nil {
				s.tb.Fatalf("refused: %s", next.Done.Result.Err.Message)
			}
			return *next.Done
		case next.Read != nil:
			s.rounds++
			s.reads += len(next.Read.Lookups)
			matches := &protocol.TransactionAnswerMatches{}
			for _, read := range next.Read.Lookups {
				matches.Matches = append(matches.Matches, s.read(read))
			}
			answer.Matches = matches
		default:
			s.commit(next.Commit.Changes)
			answer.Committed = &protocol.TransactionAnswerCommitted{}
		}
		message, err := protocol.Marshal(answer)
		if err != nil {
			s.tb.Fatal(err)
		}
		if output, err = session.Send(ctx, message); err != nil {
			s.tb.Fatal(err)
		}
	}
}

func (s *memoryStore) read(read protocol.Lookup) protocol.Match {
	none := protocol.Match{None: &protocol.MatchNone{}}
	run := func(id protocol.RunID) protocol.Match {
		if run, ok := s.runs[id]; ok {
			return protocol.Match{Run: &protocol.MatchRun{Record: run}}
		}
		return none
	}
	step := func(id protocol.StepID) protocol.Match {
		if step, ok := s.steps[id]; ok {
			return protocol.Match{Step: &protocol.MatchStep{Step: step}}
		}
		return none
	}
	switch {
	case read.Run != nil:
		return run(read.Run.RunID)
	case read.RunAnyTag != nil:
		return run(read.RunAnyTag.RunID)
	case read.RunPayloads != nil:
		return run(read.RunPayloads.RunID)
	case read.LastSlot != nil:
		if len(s.log) > 0 {
			return protocol.Match{Slot: &protocol.MatchSlot{Slot: uint64(len(s.log))}}
		}
	case read.Step != nil:
		return step(read.Step.StepID)
	case read.StepPayloads != nil:
		return step(read.StepPayloads.StepID)
	case read.Events != nil:
		return protocol.Match{Events: &protocol.MatchEvents{}}
	}
	return none
}

func (s *memoryStore) commit(commit protocol.Changes) {
	s.tb.Helper()
	s.log = append(s.log, commit.Events...)
	for _, write := range commit.Writes {
		switch {
		case write.PutRun != nil:
			s.runs[write.PutRun.Record.Run.RunID] = write.PutRun.Record
		case write.PutStep != nil:
			s.steps[write.PutStep.Step.StepID] = write.PutStep.Step
		default:
			s.tb.Fatalf("unexpected write %+v", write)
		}
	}
}

// startRun creates and starts the run, and returns its in-band count.
func (s *memoryStore) startRun() uint64 {
	s.create(protocol.CreateEventRequest{
		EventType: "run_created", SpecVersion: 9,
		Data: rawData(s.tb, protocol.RunCreatedData{WorkflowName: "order", DeploymentID: "dpl_1", Input: protocol.Payload("devl[1]")}),
	}, nil)
	expected := uint64(1)
	s.create(protocol.CreateEventRequest{EventType: "run_started", SpecVersion: 9}, s.inBand(expected))
	return expected + 1
}

func (s *memoryStore) inBand(expected uint64) *protocol.EventsCreateOptions {
	count := uint64(len(s.log))
	return &protocol.EventsCreateOptions{InBand: true, ExpectedSeqInBand: &expected, EventCount: &count}
}

// step runs one inline step in-band: its first step_started, with its
// input, and its step_completed. It returns the next in-band count.
func (s *memoryStore) step(expected uint64, id string, payload protocol.Payload) uint64 {
	s.create(protocol.CreateEventRequest{
		EventType: "step_started", SpecVersion: 9, CorrelationID: id, OccurredAt: &s.now,
		Data: rawData(s.tb, protocol.StepStartedData{StepName: "add", Input: payload, Inline: true, WorkflowName: "order", Attempt: 1}),
	}, s.inBand(expected))
	expected++
	s.create(protocol.CreateEventRequest{
		EventType: "step_completed", SpecVersion: 9, CorrelationID: id, OccurredAt: &s.now,
		Data: rawData(s.tb, protocol.StepResultData{StepName: "add", Result: payload, Attempt: 1}),
	}, s.inBand(expected))
	return expected + 1
}

// A call session takes one round of reads for each of an inline step's
// writes, and answers with the step's payloads without reading them.
func TestCallStepRounds(t *testing.T) {
	s := newMemoryStore(t)
	expected := s.startRun()
	s.rounds, s.reads = 0, 0
	s.step(expected, "step_1", protocol.Payload("devl[1]"))
	if s.rounds != 2 {
		t.Fatalf("an inline step took %d rounds, want 2", s.rounds)
	}
	t.Logf("an inline step read %d records in %d rounds", s.reads, s.rounds)
}

// BenchmarkCallStep decides an inline step's step_started and
// step_completed through call sessions, with payloads of each size.
func BenchmarkCallStep(b *testing.B) {
	for _, size := range []int{100, 100 << 10} {
		b.Run(fmt.Sprintf("payload=%d", size), func(b *testing.B) {
			s := newMemoryStore(b)
			expected := s.startRun()
			payload := make(protocol.Payload, size)
			for i := range payload {
				payload[i] = byte('a' + i%26)
			}
			s.rounds, s.reads = 0, 0
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				expected = s.step(expected, fmt.Sprintf("step_%d", i), payload)
			}
			b.ReportMetric(float64(s.reads)/float64(b.N), "reads/step")
			b.ReportMetric(float64(s.rounds)/float64(b.N), "rounds/step")
		})
	}
}
