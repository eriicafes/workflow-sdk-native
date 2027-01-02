package core_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/klauspost/compress/zstd"
)

// The core's CBOR decoder reads 256 levels, counting a value of no fixed
// shape, such as an execution context's, twice per level; its devalue
// reader reads 512.
const (
	maxCBORDepth    = 256
	maxDevalueDepth = 512
)

// instantiate returns an instance of the embedded module.
func instantiate(t *testing.T) *core.Instance {
	t.Helper()
	ctx := context.Background()
	c, err := core.New(ctx)
	if errors.Is(err, core.ErrNotEmbedded) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(ctx) })
	instance, err := c.Instantiate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { instance.Close(ctx) })
	return instance
}

// nestedArrays returns depth arrays, each holding the next, around a zero.
func nestedArrays(depth int) any {
	var value any = uint64(0)
	for range depth {
		value = []any{value}
	}
	return value
}

// nestedDevalue returns devalue text whose arrays nest depth deep.
func nestedDevalue(depth int) string {
	return strings.Repeat("[", depth) + "1" + strings.Repeat("]", depth)
}

// decideRunCreated decides a run_created whose execution context holds
// value in a call session, answering its reads with no record, and returns
// the encoding of the commit it asks for.
func decideRunCreated(ctx context.Context, instance *core.Instance, value any) ([]byte, error) {
	data, err := protocol.Marshal(protocol.RunCreatedData{
		WorkflowName:     "order",
		DeploymentID:     "dpl_1",
		Input:            protocol.Payload("devl[1]"),
		ExecutionContext: map[string]protocol.Value{"nested": value},
	})
	if err != nil {
		return nil, err
	}
	start, err := protocol.Marshal(protocol.CallStart{
		Call: protocol.RulesCall{EventsCreate: &protocol.RulesCallEventsCreate{
			Input: protocol.EventsCreateInput{RunID: benchRunID, Event: protocol.CreateEventRequest{
				EventType:   "run_created",
				SpecVersion: 9,
				Data:        data,
			}},
		}},
		Now:          1742984105076,
		Transactions: protocol.TransactionsOptions{Limits: protocol.TransactionsLimits{MaxEvents: 25000, HookRetentionDays: 30}},
	})
	if err != nil {
		return nil, err
	}
	session, output, err := instance.StartCall(ctx, start)
	if err != nil {
		return nil, err
	}
	defer session.Free(ctx)
	for {
		var next protocol.CallNext
		if err := protocol.Unmarshal(output, &next); err != nil {
			return nil, err
		}
		if next.Read == nil {
			return output, nil
		}
		matches := make([]protocol.Match, len(next.Read.Lookups))
		for i := range matches {
			matches[i] = protocol.Match{None: &protocol.MatchNone{}}
		}
		message, err := protocol.Marshal(protocol.TransactionAnswer{Matches: &protocol.TransactionAnswerMatches{Matches: matches}})
		if err != nil {
			return nil, err
		}
		if output, err = session.Send(ctx, message); err != nil {
			return nil, err
		}
	}
}

// The rules decide an event whose data nests as deep as the core's decoder
// reads, and refuse deeper data with an error rather than a trap: the
// instance stays usable.
func TestRulesNestedEventData(t *testing.T) {
	ctx := context.Background()
	instance := instantiate(t)
	deepest := 0
	var refusal error
	for depth := 1; depth <= maxCBORDepth+1; depth++ {
		if _, err := decideRunCreated(ctx, instance, nestedArrays(depth)); err != nil {
			refusal = err
			break
		}
		deepest = depth
	}
	// The value sits inside the start's call, input, event, data and
	// execution context, which count against the decoder's limit too.
	if deepest < maxCBORDepth-16 || deepest >= maxCBORDepth {
		t.Fatalf("deepest accepted nesting %d, want just under %d", deepest, maxCBORDepth)
	}
	var status *core.StatusError
	if !errors.As(refusal, &status) || !strings.Contains(status.Message, "nests too deep") {
		t.Fatalf("data nested %d deep: %v, want a depth refusal", deepest+1, refusal)
	}
	decision, err := decideRunCreated(ctx, instance, nestedArrays(deepest))
	if err != nil {
		t.Fatalf("after the refusal: %v", err)
	}
	var next protocol.CallNext
	if err := protocol.Unmarshal(decision, &next); err != nil {
		t.Fatal(err)
	}
	if next.Commit == nil {
		t.Fatalf("no commit: %+v", next)
	}
	events := next.Commit.Changes.Events
	if len(events) != 1 || events[0].EventType != "run_created" {
		t.Fatalf("commit: %+v", next.Commit.Changes)
	}
	t.Logf("event data nested %d deep is decided, %d deep refused: %s", deepest, deepest+1, status.Message)
}

// stepFailure runs a step delivery whose input is devalue text nested
// inputDepth deep, fails the step's only attempt with an error nested
// errorDepth deep, and returns the error its step_failed records.
func stepFailure(ctx context.Context, instance *core.Instance, inputDepth, errorDepth int) ([]byte, error) {
	outcome := map[string]any{"type": "failed", "error": []byte("devl" + nestedDevalue(errorDepth)), "message": "boom", "fatal": false}
	_, event, err := stepDelivery(ctx, instance, []byte("devl"+nestedDevalue(inputDepth)), outcome)
	if err != nil {
		return nil, err
	}
	if event.EventType != "step_failed" {
		return nil, errors.New("the step's failure did not write its step_failed")
	}
	var data protocol.StepResultData
	if err := protocol.Unmarshal(event.Data, &data); err != nil {
		return nil, err
	}
	return opened(data.Error)
}

// stepDelivery runs a step delivery whose step input is the payload input,
// ends the step's only attempt with outcome, and returns the input the core
// handed the step and the event it then writes.
func stepDelivery(ctx context.Context, instance *core.Instance, input []byte, outcome map[string]any) ([]byte, protocol.CreateEventRequest, error) {
	const (
		stepID = "step_01JQ8Z5K3MFYCPCM3H3DPQJ2AE"
		now    = 1742984115076
	)
	start, err := protocol.Marshal(map[string]any{
		"protocolVersion": protocol.Version,
		"message": map[string]any{
			"runId":              benchRunID,
			"stepId":             stepID,
			"stepName":           "charge",
			"stepCreatedEventId": "evnt_01JQ8Z5K3M0000000000000073",
			"stepCreatedAt":      1742984105176,
			"stepInput":          map[string]any{"input": input},
			"runContext": map[string]any{
				"deploymentId": "", "specVersion": 9, "startedAt": 1742984105126, "rootRunId": benchRunID,
			},
		},
		"meta": map[string]any{
			"queueName": "__wkf_workflow_order", "messageId": "msg_1", "attempt": 1, "deliveryCount": 1, "createdAt": 1742984105176,
		},
		"now":     now,
		"entropy": bytes.Repeat([]byte{7}, 32),
	})
	if err != nil {
		return nil, protocol.CreateEventRequest{}, err
	}
	host, err := protocol.Marshal(map[string]any{
		"registry": map[string]any{"workflows": []string{"order"}, "steps": []any{map[string]any{"name": "charge", "maxRetries": 0}}},
	})
	if err != nil {
		return nil, protocol.CreateEventRequest{}, err
	}
	session, output, err := instance.Start(ctx, core.NewHost(host), start)
	if err != nil {
		return nil, protocol.CreateEventRequest{}, err
	}
	defer session.Free(ctx)
	var stepInput []byte
	answers := []map[string]any{
		{"type": "worldResult", "id": 1, "result": map[string]any{"ok": map[string]any{"event": map[string]any{"event": map[string]any{
			"runId": benchRunID, "eventId": "evnt_01JQ8Z5K3M0000000000000074", "eventType": "step_started",
			"data":          map[string]any{"stepName": "charge", "attempt": 1},
			"correlationId": stepID, "createdAt": now + 5, "specVersion": 9,
		}}}}},
		{"type": "worldResult", "id": 2, "result": map[string]any{"ok": map[string]any{"encryptionKey": nil}}},
		{"type": "stepDone", "stepId": stepID, "outcome": outcome},
	}
	var turn protocol.Turn
	for _, answer := range answers {
		feed, err := protocol.Marshal(map[string]any{"now": now, "answers": []any{answer}})
		if err != nil {
			return nil, protocol.CreateEventRequest{}, err
		}
		if output, err = session.Feed(ctx, feed); err != nil {
			return nil, protocol.CreateEventRequest{}, err
		}
		turn = protocol.Turn{}
		if err := protocol.Unmarshal(output, &turn); err != nil {
			return nil, protocol.CreateEventRequest{}, err
		}
		for _, action := range turn.Actions {
			if action.StartStep != nil {
				stepInput = action.StartStep.Input
			}
		}
	}
	if len(turn.Actions) != 1 || turn.Actions[0].WorldCall == nil || turn.Actions[0].WorldCall.Call.EventsCreate == nil {
		return nil, protocol.CreateEventRequest{}, errors.New("the step's end did not write its event")
	}
	return stepInput, turn.Actions[0].WorldCall.Call.EventsCreate.Input.Event, nil
}

// opened returns a payload's devalue value, `devl` and the text,
// decompressing a zstd layer.
func opened(payload []byte) ([]byte, error) {
	if !bytes.HasPrefix(payload, []byte("zstd")) {
		return payload, nil
	}
	decoder, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer decoder.Close()
	return decoder.DecodeAll(payload[4:], nil)
}

// A step's devalue input and error nest as deep as the core's devalue
// reader reads. Deeper text is not read: the step still runs, and its
// error is recorded without the step's own as its cause.
func TestStepNestedDevalue(t *testing.T) {
	ctx := context.Background()
	instance := instantiate(t)
	recorded, err := stepFailure(ctx, instance, maxDevalueDepth, maxDevalueDepth)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(recorded, []byte(`"cause"`)) {
		t.Fatalf("the error nested %d deep is not the cause: %.200s", maxDevalueDepth, recorded)
	}
	recorded, err = stepFailure(ctx, instance, maxDevalueDepth+1, maxDevalueDepth+1)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(recorded, []byte(`"cause"`)) {
		t.Fatalf("the error nested %d deep is the cause: %.200s", maxDevalueDepth+1, recorded)
	}
	// Text far past the limit costs the reader nothing more.
	if _, err := stepFailure(ctx, instance, 1<<20, 1<<20); err != nil {
		t.Fatal(err)
	}
}
