package host

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/fxamacker/cbor/v2"

	"github.com/eriicafes/go-workflow/worlds"
)

// call makes one World call the core asked for and returns its reply.
func call(ctx context.Context, world worlds.World, request WorldCall) WorldReply {
	result, err := dispatch(ctx, world, request)
	if err != nil {
		return WorldReply{Err: worldError(err)}
	}
	return WorldReply{Ok: result}
}

func dispatch(ctx context.Context, world worlds.World, request WorldCall) (any, error) {
	switch request.Method {
	case "runs.get":
		input, err := decode[RunIDInput](request.Input)
		if err != nil {
			return nil, err
		}
		run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: worlds.RunID(input.RunID), ResolveData: worlds.ResolveDataAll})
		if err != nil {
			return nil, err
		}
		return map[string]any{"run": fromRun(run)}, nil
	case "events.list":
		input, err := decode[EventsListInput](request.Input)
		if err != nil {
			return nil, err
		}
		page, err := world.EventsList(ctx, worlds.EventsListInput{
			RunID:       worlds.RunID(input.RunID),
			Pagination:  worlds.Pagination{Cursor: input.Cursor, Limit: int(input.Limit)},
			ResolveData: worlds.EventsResolveDataAll,
		})
		if err != nil {
			return nil, err
		}
		result := EventPage{Data: make([]Event, 0, len(page.Data))}
		for _, event := range page.Data {
			converted, err := fromEvent(event)
			if err != nil {
				return nil, err
			}
			result.Data = append(result.Data, converted)
		}
		if page.HasMore {
			result.Cursor = page.Cursor
		}
		return map[string]any{"events": result}, nil
	case "events.create":
		input, err := decode[EventsCreateInput](request.Input)
		if err != nil {
			return nil, err
		}
		return createEvent(ctx, world, input)
	case "queue.queue":
		input, err := decode[QueueMessage](request.Input)
		if err != nil {
			return nil, err
		}
		queued, err := world.Queue(ctx, toQueueInput(input))
		if err != nil {
			return nil, err
		}
		return map[string]any{"queued": map[string]any{"messageId": queued.MessageID}}, nil
	case "runs.encryptionKey":
		input, err := decode[RunIDInput](request.Input)
		if err != nil {
			return nil, err
		}
		var key []byte
		if keys, ok := world.(worlds.EncryptionKeys); ok {
			if key, err = keys.EncryptionKeyForRun(ctx, worlds.RunID(input.RunID), input.DeploymentID); err != nil {
				return nil, err
			}
		}
		if len(key) == 0 {
			return map[string]any{"encryptionKey": nil}, nil
		}
		return map[string]any{"encryptionKey": key}, nil
	}
	return nil, fmt.Errorf("%w: the host does not make %s", errors.ErrUnsupported, request.Method)
}

func createEvent(ctx context.Context, world worlds.World, input EventsCreateInput) (any, error) {
	data, err := toEventData(input.Event.Data)
	if err != nil {
		return nil, err
	}
	event := worlds.EventsCreateEvent{
		EventType:     worlds.EventType(input.Event.EventType),
		CorrelationID: input.Event.CorrelationID,
		Data:          data,
		SpecVersion:   input.Event.SpecVersion,
	}
	if input.Event.OccurredAt != nil {
		event.OccurredAt = time.UnixMilli(*input.Event.OccurredAt).UTC()
	}
	options := worlds.EventsCreateOptions{
		EventCount:          input.Options.EventCount,
		InBandCount:         input.Options.InBandCount,
		ResumeID:            input.Options.ResumeID,
		ResumePayloadDigest: input.Options.ResumePayloadDigest,
		AfterStepBody:       input.Options.AfterStepBody,
		ResolveData:         worlds.EventsResolveDataAll,
	}
	if input.Options.StepCreatedAt != nil {
		options.StepCreatedAt = time.UnixMilli(*input.Options.StepCreatedAt).UTC()
	}
	runID := worlds.RunID(input.RunID)
	created, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event, Options: options})
	if err != nil {
		return nil, err
	}
	written := worlds.Event{RunID: runID, EventID: created.EventID, EventType: created.EventType, CorrelationID: input.Event.CorrelationID, Data: created.Data, CreatedAt: created.CreatedAt, SpecVersion: worlds.EventSpecVersion(input.Event.SpecVersion)}
	if created.Event != nil {
		written = *created.Event
	}
	result := EventResult{MoreEvents: created.MoreEvents, StepCreated: created.StepCreated, InBandCount: created.InBandCount}
	if result.Event, err = fromEvent(written); err != nil {
		return nil, err
	}
	for _, event := range created.Events {
		converted, err := fromEvent(event)
		if err != nil {
			return nil, err
		}
		result.Events = append(result.Events, converted)
	}
	if created.Run != nil {
		run := fromRun(*created.Run)
		result.Run = &run
	}
	if created.Step != nil {
		step := fromStep(*created.Step)
		result.Step = &step
	}
	return map[string]any{"event": result}, nil
}

// worldError returns the protocol's form of a World error.
func worldError(err error) *WorldError {
	failure := &WorldError{Code: "internal", Message: err.Error()}
	var throttle *worlds.ThrottleError
	var early *worlds.TooEarlyError
	var expired *worlds.RunExpiredError
	switch {
	case errors.As(err, &throttle):
		failure.Code, failure.Sentinel, failure.RetryAfter = "resource_exhausted", "throttled", millis(throttle.After)
	case errors.As(err, &early):
		failure.Code, failure.Sentinel, failure.RetryAfter = "too_early", "too_early", millis(early.RetryAfter)
	case errors.As(err, &expired):
		failure.Code, failure.Sentinel = "conflict", "run_expired"
	case errors.Is(err, worlds.ErrRunNotFound):
		failure.Code, failure.Sentinel = "not_found", "run_not_found"
	case errors.Is(err, worlds.ErrStepNotFound):
		failure.Code, failure.Sentinel = "not_found", "step_not_found"
	case errors.Is(err, worlds.ErrEventInvalid):
		failure.Code, failure.Sentinel = "invalid_argument", "event_invalid"
	case errors.Is(err, worlds.ErrEntityConflict):
		failure.Code, failure.Sentinel = "conflict", "entity_conflict"
	case errors.Is(err, worlds.ErrStepNotStartable):
		failure.Code, failure.Sentinel = "conflict", "step_not_startable"
	case errors.Is(err, worlds.ErrRunCancelled):
		failure.Code, failure.Sentinel = "conflict", "run_cancelled"
	case errors.Is(err, errors.ErrUnsupported):
		failure.Code, failure.Sentinel = "unimplemented", "unsupported"
	case errors.Is(err, context.Canceled):
		failure.Code, failure.Sentinel = "cancelled", "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		failure.Code, failure.Sentinel = "deadline_exceeded", "deadline_exceeded"
	}
	return failure
}

func fromRun(run worlds.Run) Run {
	return Run{
		RunID: string(run.RunID), WorkflowName: run.WorkflowName, Status: string(run.Status),
		Input: run.Input, Output: run.Output, Error: run.Error, ErrorCode: run.ErrorCode,
		Attributes: run.Attributes, DeploymentID: run.DeploymentID, EncryptionPublicKey: run.EncryptionPublicKey,
		InBandCount: run.InBandCount, SpecVersion: run.SpecVersion,
		CreatedAt: run.CreatedAt.UnixMilli(), UpdatedAt: run.UpdatedAt.UnixMilli(),
		StartedAt: optionalMillis(run.StartedAt), CompletedAt: optionalMillis(run.CompletedAt),
		ExecutionContext: run.ExecutionContext, ExpiredAt: optionalMillis(run.ExpiredAt),
	}
}

func fromStep(step worlds.Step) Step {
	return Step{
		RunID: string(step.RunID), StepID: string(step.StepID), StepName: step.StepName, Status: string(step.Status),
		Input: step.Input, Output: step.Output, Error: step.Error, Attempt: step.Attempt, SpecVersion: step.SpecVersion,
		CreatedAt: step.CreatedAt.UnixMilli(), UpdatedAt: step.UpdatedAt.UnixMilli(),
		StartedAt: optionalMillis(step.StartedAt), CompletedAt: optionalMillis(step.CompletedAt), RetryAfter: optionalMillis(step.RetryAfter),
	}
}

func fromEvent(event worlds.Event) (Event, error) {
	data, err := fromEventData(event.Data)
	if err != nil {
		return Event{}, fmt.Errorf("event %s: %w", event.EventID, err)
	}
	return Event{
		RunID: string(event.RunID), EventID: string(event.EventID), EventType: string(event.EventType),
		Data: data, CorrelationID: event.CorrelationID, CreatedAt: event.CreatedAt.UnixMilli(),
		OccurredAt: optionalMillis(event.OccurredAt), ResumeID: event.ResumeID, SpecVersion: event.SpecVersion,
	}, nil
}

func toQueueInput(message QueueMessage) worlds.QueueInput {
	input := worlds.QueueInput{
		RunID: worlds.RunID(message.RunID), QueueName: message.QueueName, WorkflowName: message.WorkflowName,
		IdempotencyKey: message.IdempotencyKey, DeploymentID: message.DeploymentID,
		DeploymentMismatchRetryCount: int(message.DeploymentMismatchRetryCount), ReplayDivergenceCount: int(message.ReplayDivergenceCount),
		StepName: message.StepName, StepAttempt: int(message.StepAttempt), StepResent: message.StepResent,
		RunSpecVersion: int(message.RunSpecVersion), CompleteWaits: message.CompleteWaits, Recovery: message.Recovery,
		TraceCarrier: message.TraceCarrier,
	}
	if message.StepID != "" {
		stepID := worlds.StepID(message.StepID)
		input.StepID = &stepID
	}
	if message.StepCreatedAt != nil {
		input.StepCreatedAt = time.UnixMilli(*message.StepCreatedAt).UTC()
	}
	if message.NotBefore != nil {
		notBefore := time.UnixMilli(*message.NotBefore).UTC()
		input.NotBefore = &notBefore
	}
	if message.Retention != nil {
		input.Retention = time.Duration(*message.Retention) * time.Millisecond
	}
	if wait := message.WaitContinuation; wait != nil {
		input.WaitContinuation = &worlds.WaitContinuation{CorrelationID: wait.CorrelationID, Attempt: int(wait.Attempt), ResumeAt: optionalTime(wait.ResumeAt), HopAt: optionalTime(wait.HopAt)}
	}
	return input
}

// fromQueueInput returns the protocol's form of a delivered message.
func fromQueueInput(input worlds.QueueInput) QueueMessage {
	message := QueueMessage{
		RunID: string(input.RunID), WorkflowName: input.WorkflowName, QueueName: input.QueueName,
		StepName: input.StepName, StepAttempt: uint32(input.StepAttempt), StepResent: input.StepResent,
		NotBefore: optionalMillis(input.NotBefore), IdempotencyKey: input.IdempotencyKey, DeploymentID: input.DeploymentID,
		DeploymentMismatchRetryCount: uint32(input.DeploymentMismatchRetryCount), ReplayDivergenceCount: uint32(input.ReplayDivergenceCount),
		RunSpecVersion: uint32(input.RunSpecVersion), CompleteWaits: input.CompleteWaits, Recovery: input.Recovery,
		TraceCarrier: input.TraceCarrier,
		Delivery:     &DeliveryInfo{MessageID: input.MessageID, Attempt: uint32(input.Attempt), DeliveryCount: uint32(input.DeliveryCount)},
	}
	if input.StepID != nil {
		message.StepID = string(*input.StepID)
	}
	if !input.StepCreatedAt.IsZero() {
		message.StepCreatedAt = optionalMillis(&input.StepCreatedAt)
	}
	if !input.CreatedAt.IsZero() {
		message.Delivery.CreatedAt = optionalMillis(&input.CreatedAt)
	}
	if input.Retention > 0 {
		retention := input.Retention.Milliseconds()
		message.Retention = &retention
	}
	if wait := input.WaitContinuation; wait != nil {
		message.WaitContinuation = &WaitContinuation{CorrelationID: wait.CorrelationID, Attempt: uint32(wait.Attempt), ResumeAt: optionalMillis(wait.ResumeAt), HopAt: optionalMillis(wait.HopAt)}
	}
	return message
}

// Event data crosses as the World stores it in JSON, with payloads in
// base64 and times in RFC 3339, and as the protocol has it in CBOR, with
// payloads as byte strings and times in Unix milliseconds. These keys name
// payloads and times wherever they appear, except inside execution context,
// which is the caller's JSON.
var (
	payloadKeys = map[string]bool{"input": true, "output": true, "result": true, "error": true, "payload": true, "metadata": true}
	timeKeys    = map[string]bool{"retryAfter": true, "resumeAt": true, "tokenRetentionUntil": true}
	opaqueKeys  = map[string]bool{"executionContext": true}
)

// fromEventData returns an event's JSON Data in the protocol's form.
func fromEventData(data []byte) (any, error) {
	if len(data) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return fromJSON(value, "")
}

func fromJSON(value any, key string) (any, error) {
	switch value := value.(type) {
	case json.Number:
		if integer, err := value.Int64(); err == nil {
			return integer, nil
		}
		return value.Float64()
	case string:
		switch {
		case payloadKeys[key]:
			return base64.StdEncoding.DecodeString(value)
		case timeKeys[key]:
			parsed, err := time.Parse(time.RFC3339Nano, value)
			if err != nil {
				return nil, err
			}
			return parsed.UnixMilli(), nil
		}
		return value, nil
	case []any:
		for index, item := range value {
			converted, err := fromJSON(item, "")
			if err != nil {
				return nil, err
			}
			value[index] = converted
		}
		return value, nil
	case map[string]any:
		for name, item := range value {
			if opaqueKeys[name] {
				continue
			}
			converted, err := fromJSON(item, name)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			value[name] = converted
		}
		return value, nil
	}
	return value, nil
}

// toEventData returns the protocol's event data as the JSON Data a World
// stores.
func toEventData(data cbor.RawMessage) ([]byte, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var value any
	if err := decoding.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	if value == nil {
		return nil, nil
	}
	return json.Marshal(toJSON(value, ""))
}

func toJSON(value any, key string) any {
	switch value := value.(type) {
	case uint64, int64:
		if timeKeys[key] {
			return time.UnixMilli(reflect.ValueOf(value).Convert(reflect.TypeOf(int64(0))).Int()).UTC().Format(time.RFC3339Nano)
		}
	case []any:
		for index, item := range value {
			value[index] = toJSON(item, "")
		}
	case map[string]any:
		for name, item := range value {
			if !opaqueKeys[name] {
				value[name] = toJSON(item, name)
			}
		}
	}
	return value
}

var mapType = reflect.TypeOf(map[string]any(nil))

func decode[T any](raw cbor.RawMessage) (T, error) {
	var value T
	if err := decoding.Unmarshal(raw, &value); err != nil {
		return value, fmt.Errorf("decode %T: %w", value, err)
	}
	return value, nil
}

func millis(duration time.Duration) *int64 {
	value := duration.Milliseconds()
	return &value
}

func optionalMillis(t *time.Time) *int64 {
	if t == nil {
		return nil
	}
	value := t.UnixMilli()
	return &value
}

func optionalTime(ms *int64) *time.Time {
	if ms == nil {
		return nil
	}
	value := time.UnixMilli(*ms).UTC()
	return &value
}
