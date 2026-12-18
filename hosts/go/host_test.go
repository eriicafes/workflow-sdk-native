package host

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/oklog/ulid/v2"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/go-workflow/worlds/testworld"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The core's module: the one scripts/build-wasm.sh embeds, or the one
// WFN_WASM names.
var (
	loadOnce   sync.Once
	loadedCore *core.Core
	loadErr    error
)

func testCore(t testing.TB) *core.Core {
	t.Helper()
	loadOnce.Do(func() {
		ctx := context.Background()
		path := os.Getenv("WFN_WASM")
		if path == "" {
			loadedCore, loadErr = core.New(ctx)
			return
		}
		module, err := os.ReadFile(path)
		if err != nil {
			loadErr = err
			return
		}
		loadedCore, loadErr = core.Load(ctx, module)
	})
	if loadErr != nil {
		t.Fatalf("load the core: %v", loadErr)
	}
	return loadedCore
}

// startStep creates a run of workflow order with a step charge of input
// [5], and returns the step's first delivery.
func startStep(t testing.TB, world worlds.World) worlds.QueueInput {
	t.Helper()
	ctx := context.Background()
	runID := worlds.RunID("wrun_" + ulid.Make().String())
	stepID := worlds.StepID("step_" + ulid.Make().String())
	runInput, err := worlds.EncodePayload([]any{}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "order", Input: runInput}); err != nil {
		t.Fatalf("create the run: %v", err)
	}
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateEvent{EventType: worlds.EventTypeRunStarted}}); err != nil {
		t.Fatalf("start the run: %v", err)
	}
	stepInput, err := worlds.EncodePayload(map[string]any{"args": []any{5}}, worlds.PayloadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(worlds.DataStepCreated{StepName: "charge", Input: stepInput})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateEvent{EventType: worlds.EventTypeStepCreated, CorrelationID: string(stepID), Data: data}}); err != nil {
		t.Fatalf("create the step: %v", err)
	}
	return worlds.QueueInput{RunID: runID, WorkflowName: "order", StepID: &stepID, StepName: "charge", MessageID: "msg_1", Attempt: 1, DeliveryCount: 1, CreatedAt: time.Now()}
}

// charge returns its argument doubled.
func charge(_ context.Context, invocation protocol.StepInvocation) protocol.StepOutcome {
	if !bytes.Equal(invocation.Input, []byte(`[{"args":1},[2],5]`)) {
		return protocol.StepOutcome{Failed: &protocol.StepOutcomeFailed{Error: protocol.EncodedValue(`[["Error",1],{"message":2,"stack":-1},"unexpected input"]`), Message: "unexpected input " + string(invocation.Input), Fatal: true}}
	}
	return protocol.StepOutcome{Completed: &protocol.StepOutcomeCompleted{Output: protocol.EncodedValue(`[10]`)}}
}

func newHost(t testing.TB, world worlds.World) *Host {
	return New(testCore(t), world, []string{"order"}, map[string]StepRegistration{"charge": {Func: charge}}, 4)
}

func TestStepDeliveryCompletes(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := map[bool]string{false: "plain", true: "encrypted"}[encrypted]
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			world := testworld.NewManual(nil)
			defer world.Close()
			if encrypted {
				if err := world.SetEncryptionKey(bytes.Repeat([]byte{7}, 32), "test"); err != nil {
					t.Fatal(err)
				}
			}
			input := startStep(t, world)
			host := newHost(t, world)

			outcome, err := host.Deliver(ctx, input)
			if err != nil {
				t.Fatalf("deliver: %v", err)
			}
			if outcome.Ack == nil {
				t.Fatalf("outcome %+v, want ack", outcome)
			}

			page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: input.RunID, Pagination: worlds.Pagination{Limit: -1}, ResolveData: worlds.EventsResolveDataAll})
			if err != nil {
				t.Fatal(err)
			}
			var types []string
			for _, event := range page.Data {
				types = append(types, string(event.EventType))
			}
			want := []string{"run_created", "run_started", "step_created", "step_started", "step_completed"}
			if !equal(types, want) {
				t.Fatalf("events %v, want %v", types, want)
			}
			var completed worlds.DataStepResult
			if err := json.Unmarshal(page.Data[4].Data, &completed); err != nil {
				t.Fatal(err)
			}
			keys, err := worlds.RunKeysFor(ctx, world, input.RunID, "")
			if err != nil {
				t.Fatal(err)
			}
			if encrypted != (keys != nil) || encrypted != bytes.HasPrefix(completed.Result, []byte("encr")) {
				t.Fatalf("result %q with keys %v", completed.Result[:4], keys != nil)
			}
			var result int
			if err := worlds.DecodePayload(completed.Result, keys, &result); err != nil || result != 10 {
				t.Fatalf("result %d, %v; want 10", result, err)
			}

			queued := world.QueuedMessages()
			if len(queued) != 1 || queued[0].Input.StepID != nil || queued[0].Input.RunID != input.RunID {
				t.Fatalf("queued %+v, want the run's orchestrator woken", queued)
			}
		})
	}
}

func TestRedeliveredStepIsAcknowledged(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	input := startStep(t, world)
	host := newHost(t, world)
	if _, err := host.Deliver(ctx, input); err != nil {
		t.Fatal(err)
	}
	input.DeliveryCount, input.Attempt = 2, 2
	if err := host.Execute(ctx, nil, input); err != nil {
		t.Fatalf("a finished step's redelivery: %v", err)
	}
}

func TestEventDataRoundTrips(t *testing.T) {
	data := []byte(`{"stepName":"charge","attempt":2,"error":"ZGV2bFsxXQ==","retryAfter":"2025-03-26T10:15:05.176Z","executionContext":{"input":"keep"}}`)
	converted, err := fromEventData("Event", "step_retrying", data)
	if err != nil {
		t.Fatal(err)
	}
	fields := converted.(map[string]any)
	if string(fields["error"].([]byte)) != "devl[1]" || fields["retryAfter"] != int64(1742984105176) || fields["attempt"] != int64(2) {
		t.Fatalf("converted %#v", fields)
	}
	encoded, err := protocol.Marshal(converted)
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := protocol.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	back, err := toEventData("NewEvent", "step_retrying", decoded)
	if err != nil {
		t.Fatal(err)
	}
	var want, got any
	json.Unmarshal(data, &want)
	json.Unmarshal(back, &got)
	wantJSON, _ := json.Marshal(want)
	gotJSON, _ := json.Marshal(got)
	if !bytes.Equal(wantJSON, gotJSON) {
		t.Fatalf("round trip\n got %s\nwant %s", gotJSON, wantJSON)
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestUnionTagReadAnywhere(t *testing.T) {
	encoded, err := protocol.Marshal(struct {
		Outcome map[string]string `cbor:"outcome"`
		Type    string            `cbor:"type"`
	}{map[string]string{"type": "ack"}, "done"})
	if err != nil {
		t.Fatal(err)
	}
	var next protocol.Next
	if err := protocol.Unmarshal(encoded, &next); err != nil {
		t.Fatal(err)
	}
	if next.Done == nil || next.Done.Outcome.Ack == nil {
		t.Fatalf("decoded %+v, want done with ack", next)
	}
}

func TestParentNoticeResumesTheParentsCompletionHook(t *testing.T) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	parent := startStep(t, world).RunID
	token := "wkf_child_run_completion:" + string(parent)
	hookID := "hook_" + ulid.Make().String()
	data, _ := json.Marshal(worlds.DataHookCreated{Token: token, IsSystem: true})
	if _, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: parent, Event: worlds.EventsCreateEvent{EventType: worlds.EventTypeHookCreated, CorrelationID: hookID, Data: data}}); err != nil {
		t.Fatalf("create the hook: %v", err)
	}
	host := newHost(t, world)
	payload := `[{"runId":1,"status":2},"wrun_child","completed"]`
	host.notifyParent(ctx, protocol.ParentNotice{ParentRunID: protocol.RunID(parent), Token: token, Payload: protocol.EncodedValue(payload)})
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: parent, ResolveData: worlds.EventsResolveDataAll})
	if err != nil {
		t.Fatal(err)
	}
	var received *worlds.DataHookReceived
	for _, event := range page.Data {
		if event.EventType == worlds.EventTypeHookReceived {
			received = new(worlds.DataHookReceived)
			if err := json.Unmarshal(event.Data, received); err != nil {
				t.Fatal(err)
			}
		}
	}
	if received == nil || received.Token != token {
		t.Fatalf("received %+v, want the parent's hook resumed", received)
	}
	var value map[string]string
	if err := worlds.DecodePayload(received.Payload, nil, &value); err != nil {
		t.Fatal(err)
	}
	if value["runId"] != "wrun_child" || value["status"] != "completed" {
		t.Fatalf("payload %v", value)
	}
}

func TestParentNoticeWithoutAHookEndsQuietly(t *testing.T) {
	world := testworld.NewManual(nil)
	defer world.Close()
	host := newHost(t, world)
	started := time.Now()
	host.notifyParent(context.Background(), protocol.ParentNotice{ParentRunID: "wrun_gone", Token: "wkf_child_run_completion:wrun_gone", Payload: protocol.EncodedValue(`[1]`)})
	if time.Since(started) > 200*time.Millisecond {
		t.Fatal("a missing hook was retried")
	}
}

func TestNearDueTimersAreSentOncePerProcess(t *testing.T) {
	for key, want := range map[string]bool{
		"wait:wait_1:1742984105076:s1742984105":   true,
		"wait:wait_1:1742984105076:1742984105076": false,
		"wait:wait_1:1742984105076:s":             false,
		"step-key":                                false,
	} {
		if nearDueKey(key) != want {
			t.Errorf("nearDueKey(%q) = %v", key, !want)
		}
	}
	var sent sentKeys
	if !sent.add("a") || sent.add("a") {
		t.Fatal("a key is sent once")
	}
	sent.remove("a")
	if !sent.add("a") {
		t.Fatal("a failed send is forgotten")
	}
	for i := range sentKeysLimit {
		sent.add(fmt.Sprint(i))
	}
	if !sent.add("a") {
		t.Fatal("the oldest keys are forgotten past the limit")
	}
}
