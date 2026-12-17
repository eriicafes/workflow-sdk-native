package host

import "github.com/fxamacker/cbor/v2"

// The worker protocol's messages as they cross the core's boundary in CBOR.
// Field names and shapes follow crates/protocol; times are Unix
// milliseconds and payloads are byte strings.

// ProtocolVersion is the worker protocol version this host speaks.
const ProtocolVersion = 0

// DeliveryStart starts a delivery's machine.
type DeliveryStart struct {
	ProtocolVersion uint32       `cbor:"protocolVersion"`
	Message         QueueMessage `cbor:"message"`
	Now             int64        `cbor:"now"`
	Entropy         []byte       `cbor:"entropy"`
	DeploymentID    string       `cbor:"deploymentId"`
	Capabilities    Capabilities `cbor:"capabilities"`
	Registry        Registry     `cbor:"registry"`
	Limits          Limits       `cbor:"limits"`
}

// Capabilities is what the World supports.
type Capabilities struct {
	SetAttributes      bool  `cbor:"setAttributes"`
	DeploymentAffinity bool  `cbor:"deploymentAffinity"`
	StartHook          bool  `cbor:"startHook"`
	RegionalRunIDs     bool  `cbor:"regionalRunIds"`
	MaxQueueDelay      int64 `cbor:"maxQueueDelay,omitempty"`
	HookResumeDedup    bool  `cbor:"hookResumeDedup"`
}

// Registry is what the SDK has registered.
type Registry struct {
	Workflows []string         `cbor:"workflows"`
	Steps     []RegisteredStep `cbor:"steps"`
}

// RegisteredStep is a registered step function.
type RegisteredStep struct {
	Name       string  `cbor:"name"`
	MaxRetries *uint32 `cbor:"maxRetries,omitempty"`
}

// Limits are execution limits; zero fields take the core's defaults.
type Limits struct {
	MaxDeliveries uint32 `cbor:"maxDeliveries,omitempty"`
}

// QueueMessage is a queued message.
type QueueMessage struct {
	RunID                        string            `cbor:"runId"`
	WorkflowName                 string            `cbor:"workflowName"`
	QueueName                    string            `cbor:"queueName,omitempty"`
	StepID                       string            `cbor:"stepId,omitempty"`
	StepName                     string            `cbor:"stepName,omitempty"`
	StepAttempt                  uint32            `cbor:"stepAttempt,omitempty"`
	StepResent                   bool              `cbor:"stepResent,omitempty"`
	StepCreatedAt                *int64            `cbor:"stepCreatedAt,omitempty"`
	NotBefore                    *int64            `cbor:"notBefore,omitempty"`
	IdempotencyKey               string            `cbor:"idempotencyKey,omitempty"`
	DeploymentID                 string            `cbor:"deploymentId,omitempty"`
	DeploymentMismatchRetryCount uint32            `cbor:"deploymentMismatchRetryCount,omitempty"`
	ReplayDivergenceCount        uint32            `cbor:"replayDivergenceCount,omitempty"`
	RunSpecVersion               uint32            `cbor:"runSpecVersion,omitempty"`
	CompleteWaits                []string          `cbor:"completeWaits,omitempty"`
	Recovery                     bool              `cbor:"recovery,omitempty"`
	WaitContinuation             *WaitContinuation `cbor:"waitContinuation,omitempty"`
	Retention                    *int64            `cbor:"retention,omitempty"`
	TraceCarrier                 map[string]string `cbor:"traceCarrier,omitempty"`
	Delivery                     *DeliveryInfo     `cbor:"delivery,omitempty"`
}

// WaitContinuation continues a wait across queue hops.
type WaitContinuation struct {
	CorrelationID string `cbor:"correlationId"`
	Attempt       uint32 `cbor:"attempt"`
	ResumeAt      *int64 `cbor:"resumeAt,omitempty"`
	HopAt         *int64 `cbor:"hopAt,omitempty"`
}

// DeliveryInfo describes one delivery of a message.
type DeliveryInfo struct {
	MessageID     string `cbor:"messageId"`
	Attempt       uint32 `cbor:"attempt"`
	DeliveryCount uint32 `cbor:"deliveryCount"`
	CreatedAt     *int64 `cbor:"createdAt,omitempty"`
}

// Next is what the machine asks for: its Type is effects, activate, runStep
// or done.
type Next struct {
	Type    string           `cbor:"type"`
	Effects []Effect         `cbor:"effects,omitempty"`
	Outcome *DeliveryOutcome `cbor:"outcome,omitempty"`
	StepInvocation
}

// Effect is one World call the machine asks for.
type Effect struct {
	ID   uint32    `cbor:"id"`
	Call WorldCall `cbor:"call"`
}

// WorldCall names a World RPC method and its input.
type WorldCall struct {
	Method string          `cbor:"method"`
	Input  cbor.RawMessage `cbor:"input"`
}

// StepInvocation is a step function to call, in a runStep Next.
type StepInvocation struct {
	Run         RunInfo `cbor:"run"`
	StepID      string  `cbor:"stepId"`
	StepName    string  `cbor:"stepName"`
	Input       []byte  `cbor:"input"`
	Attempt     uint32  `cbor:"attempt"`
	MaxAttempts uint32  `cbor:"maxAttempts"`
	StartedAt   int64   `cbor:"startedAt"`
	Inline      bool    `cbor:"inline"`
}

// RunInfo is what workflow and step code may know about its run.
type RunInfo struct {
	RunID        string `cbor:"runId"`
	WorkflowName string `cbor:"workflowName"`
	DeploymentID string `cbor:"deploymentId"`
	CreatedAt    int64  `cbor:"createdAt"`
}

// DeliveryOutcome is what to do with the delivered message: Type is ack,
// redeliver or retry.
type DeliveryOutcome struct {
	Type    string `cbor:"type"`
	After   int64  `cbor:"after,omitempty"`
	Message string `cbor:"message,omitempty"`
}

// HostMessage answers the machine.
type HostMessage struct {
	Now   int64     `cbor:"now"`
	Input HostInput `cbor:"input"`
}

// HostInput is an effectCompleted or stepCompleted answer.
type HostInput struct {
	Type    string       `cbor:"type"`
	ID      uint32       `cbor:"id,omitempty"`
	Result  *WorldReply  `cbor:"result,omitempty"`
	Outcome *StepOutcome `cbor:"outcome,omitempty"`
}

// WorldReply is a World call's result: ok or err.
type WorldReply struct {
	Ok  any         `cbor:"ok,omitempty"`
	Err *WorldError `cbor:"err,omitempty"`
}

// WorldError is a failed World call.
type WorldError struct {
	Code             string `cbor:"code"`
	Message          string `cbor:"message"`
	Sentinel         string `cbor:"sentinel,omitempty"`
	ConflictingRunID string `cbor:"conflictingRunId,omitempty"`
	RetryAfter       *int64 `cbor:"retryAfter,omitempty"`
	StepID           string `cbor:"stepId,omitempty"`
}

// StepOutcome is how a step attempt ended: Type is completed or failed.
type StepOutcome struct {
	Type       string `cbor:"type"`
	Output     []byte `cbor:"output,omitempty"`
	Error      []byte `cbor:"error,omitempty"`
	Message    string `cbor:"message,omitempty"`
	Fatal      bool   `cbor:"fatal,omitempty"`
	RetryAfter *int64 `cbor:"retryAfter,omitempty"`
}

// Event is an event of a run's log, its data inline as the protocol has it.
type Event struct {
	RunID         string `cbor:"runId"`
	EventID       string `cbor:"eventId"`
	EventType     string `cbor:"eventType"`
	Data          any    `cbor:"data,omitempty"`
	CorrelationID string `cbor:"correlationId,omitempty"`
	CreatedAt     int64  `cbor:"createdAt"`
	OccurredAt    *int64 `cbor:"occurredAt,omitempty"`
	ResumeID      string `cbor:"resumeId,omitempty"`
	SpecVersion   int    `cbor:"specVersion"`
}

// NewEvent is an event the core asks to write.
type NewEvent struct {
	EventType     string          `cbor:"eventType"`
	Data          cbor.RawMessage `cbor:"data,omitempty"`
	CorrelationID string          `cbor:"correlationId,omitempty"`
	OccurredAt    *int64          `cbor:"occurredAt,omitempty"`
	SpecVersion   int             `cbor:"specVersion"`
}

// Run is a run.
type Run struct {
	RunID               string            `cbor:"runId"`
	WorkflowName        string            `cbor:"workflowName"`
	Status              string            `cbor:"status"`
	Input               []byte            `cbor:"input,omitempty"`
	Output              []byte            `cbor:"output,omitempty"`
	Error               []byte            `cbor:"error,omitempty"`
	ErrorCode           string            `cbor:"errorCode,omitempty"`
	Attributes          map[string]string `cbor:"attributes,omitempty"`
	DeploymentID        string            `cbor:"deploymentId,omitempty"`
	EncryptionPublicKey string            `cbor:"encryptionPublicKey,omitempty"`
	InBandCount         int               `cbor:"inBandCount"`
	SpecVersion         int               `cbor:"specVersion"`
	CreatedAt           int64             `cbor:"createdAt"`
	UpdatedAt           int64             `cbor:"updatedAt"`
	StartedAt           *int64            `cbor:"startedAt,omitempty"`
	CompletedAt         *int64            `cbor:"completedAt,omitempty"`
	ExecutionContext    map[string]any    `cbor:"executionContext,omitempty"`
	ExpiredAt           *int64            `cbor:"expiredAt,omitempty"`
}

// Step is a step.
type Step struct {
	RunID       string `cbor:"runId"`
	StepID      string `cbor:"stepId"`
	StepName    string `cbor:"stepName"`
	Status      string `cbor:"status"`
	Input       []byte `cbor:"input,omitempty"`
	Output      []byte `cbor:"output,omitempty"`
	Error       []byte `cbor:"error,omitempty"`
	Attempt     int    `cbor:"attempt"`
	SpecVersion int    `cbor:"specVersion"`
	CreatedAt   int64  `cbor:"createdAt"`
	UpdatedAt   int64  `cbor:"updatedAt"`
	StartedAt   *int64 `cbor:"startedAt,omitempty"`
	CompletedAt *int64 `cbor:"completedAt,omitempty"`
	RetryAfter  *int64 `cbor:"retryAfter,omitempty"`
}

// EventPage is a page of a run's log.
type EventPage struct {
	Data   []Event `cbor:"data"`
	Cursor string  `cbor:"cursor,omitempty"`
}

// EventResult is the result of writing an event.
type EventResult struct {
	Event       Event   `cbor:"event"`
	Events      []Event `cbor:"events,omitempty"`
	MoreEvents  bool    `cbor:"moreEvents,omitempty"`
	Run         *Run    `cbor:"run,omitempty"`
	Step        *Step   `cbor:"step,omitempty"`
	StepCreated bool    `cbor:"stepCreated,omitempty"`
	InBandCount int     `cbor:"inBandCount"`
}

// EventsListInput is the input of events.list.
type EventsListInput struct {
	RunID  string `cbor:"runId"`
	Cursor string `cbor:"cursor,omitempty"`
	Limit  uint32 `cbor:"limit,omitempty"`
}

// EventsCreateInput is the input of events.create.
type EventsCreateInput struct {
	RunID   string              `cbor:"runId"`
	Event   NewEvent            `cbor:"event"`
	Options EventsCreateOptions `cbor:"options"`
}

// EventsCreateOptions are the options of events.create.
type EventsCreateOptions struct {
	EventCount          *int   `cbor:"eventCount,omitempty"`
	InBandCount         *int   `cbor:"inBandCount,omitempty"`
	ResumeID            string `cbor:"resumeId,omitempty"`
	ResumePayloadDigest string `cbor:"resumePayloadDigest,omitempty"`
	AfterStepBody       bool   `cbor:"afterStepBody,omitempty"`
	StepCreatedAt       *int64 `cbor:"stepCreatedAt,omitempty"`
}

// RunIDInput is the input of runs.get and runs.encryptionKey.
type RunIDInput struct {
	RunID        string `cbor:"runId"`
	DeploymentID string `cbor:"deploymentId,omitempty"`
}
