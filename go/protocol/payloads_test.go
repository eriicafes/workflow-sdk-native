package protocol_test

import (
	"bytes"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestPayloadReference(t *testing.T) {
	reference := protocol.PayloadReference(258)
	if !bytes.Equal(reference, []byte("wref\x00\x00\x01\x02")) {
		t.Fatalf("reference %q", reference)
	}
	if index, ok := reference.ReferenceIndex(); !ok || index != 258 {
		t.Fatalf("index %d, %v", index, ok)
	}
	if _, ok := protocol.Payload("devl[1]").ReferenceIndex(); ok {
		t.Fatal("a payload read as a reference")
	}
}

// A call's large payloads go out as references, and its decision gets them
// back wherever the rules put the references.
func TestReferencePayloads(t *testing.T) {
	large := protocol.Payload(bytes.Repeat([]byte("a"), protocol.ReferencedPayloadSize))
	small := protocol.Payload("devl[1]")
	data, err := protocol.Marshal(protocol.StepStartedData{StepName: "add", Input: large, Inline: true})
	if err != nil {
		t.Fatal(err)
	}
	call := protocol.RulesCall{EventsCreate: &protocol.RulesCallEventsCreate{Input: protocol.EventsCreateInput{
		RunID: "wrun_1",
		Event: protocol.NewEvent{EventType: "step_started", CorrelationID: "step_1", SpecVersion: 9, Data: data},
	}}}
	payloads := protocol.ReferencePayloads(&call)
	if payloads.Len() != 1 {
		t.Fatalf("%d payloads kept out", payloads.Len())
	}
	var started protocol.StepStartedData
	if err := protocol.Unmarshal(call.EventsCreate.Input.Event.Data, &started); err != nil {
		t.Fatal(err)
	}
	if started.StepName != "add" || !started.Inline {
		t.Fatalf("the call's event reads %+v", started)
	}
	sent := started.Input
	if index, ok := sent.ReferenceIndex(); !ok || index != 0 {
		t.Fatalf("the call sends %q", sent)
	}

	reference := []byte(protocol.PayloadReference(0))
	created, err := protocol.Marshal(map[string]any{"input": reference, "nested": []any{reference}})
	if err != nil {
		t.Fatal(err)
	}
	decision := protocol.RulesDecision{
		Events: []protocol.Event{{EventType: "step_created", Data: created}},
		Writes: []protocol.RulesWrite{{PutStep: &protocol.RulesWritePutStep{Step: protocol.Step{Input: protocol.PayloadReference(0), Output: small}}}},
	}
	if err := payloads.Resolve(&decision); err != nil {
		t.Fatal(err)
	}
	var resolved map[string]any
	if err := protocol.Unmarshal(decision.Events[0].Data, &resolved); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(resolved["input"].([]byte), large) || !bytes.Equal(resolved["nested"].([]any)[0].([]byte), large) {
		t.Fatal("the event's data keeps a reference")
	}
	step := decision.Writes[0].PutStep.Step
	if !bytes.Equal(step.Input, large) || !bytes.Equal(step.Output, small) {
		t.Fatalf("the step holds %q and %q", step.Input[:8], step.Output)
	}

	unknown := protocol.RulesDecision{Writes: []protocol.RulesWrite{{PutStep: &protocol.RulesWritePutStep{Step: protocol.Step{Input: protocol.PayloadReference(1)}}}}}
	if err := payloads.Resolve(&unknown); err == nil {
		t.Fatal("a reference to no payload resolved")
	}
}
