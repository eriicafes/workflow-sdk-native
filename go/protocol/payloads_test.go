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
	call := protocol.RulesCall{EventsCreate: &protocol.RulesCallEventsCreate{Input: protocol.EventsCreateInput{
		RunID: "wrun_1",
		Event: protocol.NewEvent{EventType: "step_started", CorrelationID: "step_1", SpecVersion: 9,
			Data: protocol.StepStartedData{StepName: "add", Input: large, Inline: true}},
	}}}
	payloads := protocol.ReferencePayloads(&call)
	if payloads.Len() != 1 {
		t.Fatalf("%d payloads kept out", payloads.Len())
	}
	sent := call.EventsCreate.Input.Event.Data.(protocol.StepStartedData).Input
	if index, ok := sent.ReferenceIndex(); !ok || index != 0 {
		t.Fatalf("the call sends %q", sent)
	}

	reference := []byte(protocol.PayloadReference(0))
	decision := protocol.RulesDecision{
		Events: []protocol.Event{{EventType: "step_created", Data: map[string]any{"input": reference, "nested": []any{reference}}}},
		Writes: []protocol.RulesWrite{{PutStep: &protocol.RulesWritePutStep{Step: protocol.Step{Input: protocol.PayloadReference(0), Output: small}}}},
	}
	if err := payloads.Resolve(&decision); err != nil {
		t.Fatal(err)
	}
	data := decision.Events[0].Data.(map[string]any)
	if !bytes.Equal(data["input"].([]byte), large) || !bytes.Equal(data["nested"].([]any)[0].([]byte), large) {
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
