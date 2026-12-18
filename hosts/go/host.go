// Package host runs Workflow SDK deliveries through the native core
// (go/core), making the World calls it asks for on a go-workflow World.
//
// It is the Go host of the worker protocol (spec/worker-protocol.md): the
// core decides, this package carries out its effects and calls step
// functions.
package host

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/eriicafes/go-workflow/worlds"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// StepFunc runs one attempt of a step. Its input and output are devalue
// text; the core wraps and opens payloads.
type StepFunc func(ctx context.Context, invocation protocol.StepInvocation) protocol.StepOutcome

// StepRegistration is a registered step function.
type StepRegistration struct {
	Func StepFunc
	// MaxRetries overrides the core's default retries when set.
	MaxRetries *uint32
}

// Host executes a World's deliveries through the core. It is a
// worlds.Executor.
type Host struct {
	core      *core.Core
	world     worlds.World
	steps     map[string]StepRegistration
	workflows []string
	instances chan *core.Instance
	// Now is the host's clock.
	Now func() time.Time
	// trace, when set, sees each message sent to the core.
	trace func(message []byte)
	// sentTimers holds the keys of the near-due timers this process sent.
	sentTimers sentKeys
}

// New returns a Host that runs steps on world through core, with up to
// concurrency instances of the core at once.
func New(c *core.Core, world worlds.World, workflows []string, steps map[string]StepRegistration, concurrency int) *Host {
	return &Host{core: c, world: world, steps: steps, workflows: workflows, instances: make(chan *core.Instance, max(concurrency, 1)), Now: time.Now}
}

// Execute executes a delivery: nil acknowledges it, a *worlds.Redelivery
// asks for it again, and any other error retries it.
func (h *Host) Execute(ctx context.Context, _ worlds.Runtime, input worlds.QueueInput) error {
	outcome, err := h.Deliver(ctx, input)
	if err != nil {
		return err
	}
	switch {
	case outcome.Ack != nil:
		return nil
	case outcome.Redeliver != nil:
		return worlds.Redeliver(time.Duration(outcome.Redeliver.After) * time.Millisecond)
	case outcome.Retry != nil:
		return errors.New(outcome.Retry.Message)
	}
	return errNoVariant("DeliveryOutcome")
}

// Deliver runs one delivery through the core and returns its outcome,
// after resuming the parent's completion hook when the core asks for it and
// logging a message the core refused.
func (h *Host) Deliver(ctx context.Context, input worlds.QueueInput) (protocol.DeliveryOutcome, error) {
	done, err := h.deliver(ctx, input)
	if err != nil {
		return protocol.DeliveryOutcome{}, err
	}
	if done.NotifyParent != nil {
		h.notifyParent(ctx, *done.NotifyParent)
	}
	if done.Refusal != nil {
		slog.ErrorContext(ctx, *done.Refusal, "runId", input.RunID)
	}
	return done.Outcome, nil
}

// deliver runs one delivery through the core and returns how it ended.
func (h *Host) deliver(ctx context.Context, input worlds.QueueInput) (_ protocol.NextDone, err error) {
	instance, err := h.instance(ctx)
	if err != nil {
		return protocol.NextDone{}, err
	}
	// An instance whose delivery failed may hold a trapped module.
	defer func() {
		if err != nil {
			instance.Close(ctx)
		} else {
			h.release(ctx, instance)
		}
	}()

	capabilities := h.world.Capabilities()
	message := fromQueueInput(input)
	start := protocol.DeliveryStart{
		ProtocolVersion: protocol.Version,
		Message:         &message,
		Now:             h.now(),
		Entropy:         make(protocol.Payload, 32),
		DeploymentID:    h.world.DeploymentID(),
		Capabilities: &protocol.Capabilities{
			DeploymentAffinity: capabilities.DeploymentAffinity,
			// Every go-workflow World fences in-band writes, keeps retained
			// tokens and takes forced claims. The host serves no
			// events.createBatch, so the core writes one event at a time.
			InBandFence:    true,
			HookRetention:  true,
			HookForceClaim: true,
		},
		Registry: protocol.Registry{Workflows: h.workflows},
	}
	rand.Read(start.Entropy)
	for name, step := range h.steps {
		start.Registry.Steps = append(start.Registry.Steps, protocol.RegisteredStep{Name: name, MaxRetries: step.MaxRetries})
	}
	encoded, err := protocol.Marshal(start)
	if err != nil {
		return protocol.NextDone{}, err
	}
	if h.trace != nil {
		h.trace(encoded)
	}
	session, output, err := instance.Start(ctx, encoded)
	if err != nil {
		return protocol.NextDone{}, err
	}
	defer session.Free(ctx)
	for {
		var next protocol.Next
		if err := protocol.Unmarshal(output, &next); err != nil {
			return protocol.NextDone{}, fmt.Errorf("decode the core's request: %w", err)
		}
		var answers []protocol.HostInput
		switch {
		case next.Done != nil:
			return *next.Done, nil
		case next.Effects != nil:
			for _, effect := range next.Effects.Effects {
				answers = append(answers, protocol.HostInput{EffectCompleted: &protocol.HostInputEffectCompleted{ID: effect.ID, Result: h.call(ctx, effect.Call)}})
			}
		case next.AwaitSteps != nil:
			// Step deliveries start one step at a time, so the host runs each
			// step to its end before it answers.
			completed := []protocol.StepCompletion{}
			for _, invocation := range next.AwaitSteps.Start {
				step, ok := h.steps[invocation.StepName]
				if !ok {
					return protocol.NextDone{}, fmt.Errorf("the core ran an unregistered step %q", invocation.StepName)
				}
				completed = append(completed, protocol.StepCompletion{StepID: invocation.StepID, Outcome: step.Func(ctx, invocation)})
			}
			if len(completed) == 0 {
				return protocol.NextDone{}, errors.New("the core awaits steps the host is not running")
			}
			answers = append(answers, protocol.HostInput{StepsCompleted: &protocol.HostInputStepsCompleted{Completed: completed}})
		case next.Wait != nil:
			wait := time.UnixMilli(int64(next.Wait.Until)).Sub(h.Now())
			select {
			case <-ctx.Done():
				return protocol.NextDone{}, ctx.Err()
			case <-time.After(wait):
			}
			answers = append(answers, protocol.HostInput{Woke: &protocol.HostInputWoke{}})
		default:
			return protocol.NextDone{}, errors.New("the host cannot run workflow code yet")
		}
		for _, answer := range answers {
			message, err := protocol.Marshal(protocol.HostMessage{Now: h.now(), Input: answer})
			if err != nil {
				return protocol.NextDone{}, err
			}
			if h.trace != nil {
				h.trace(message)
			}
			if output, err = session.Send(ctx, message); err != nil {
				return protocol.NextDone{}, err
			}
		}
	}
}

func (h *Host) now() protocol.Timestamp {
	return protocol.Timestamp(h.Now().UnixMilli())
}

func (h *Host) instance(ctx context.Context) (*core.Instance, error) {
	select {
	case instance := <-h.instances:
		return instance, nil
	default:
		return h.core.Instantiate(ctx)
	}
}

func (h *Host) release(ctx context.Context, instance *core.Instance) {
	select {
	case h.instances <- instance:
	default:
		instance.Close(ctx)
	}
}

// notifyRetryDelays are the waits before each retry of a parent notice, as
// the Workflow SDK's notifyParentOfRunCompletion spaces them.
var notifyRetryDelays = []time.Duration{250 * time.Millisecond, time.Second, 3 * time.Second, 6 * time.Second}

// notifyParent resumes the child-run completion hook of the run that started
// the run this delivery ended. A hook or run that is gone ends it, a
// conflict or retryable failure is tried again, and a failure is logged:
// the delivery never fails for it.
func (h *Host) notifyParent(ctx context.Context, notice protocol.ParentNotice) {
	resumeID := worlds.NewResumeID()
	for attempt := 0; ; attempt++ {
		err := h.resumeParent(ctx, notice, resumeID)
		var notFound *worlds.HookNotFoundError
		var expired *worlds.RunExpiredError
		if err == nil || errors.As(err, &notFound) || errors.As(err, &expired) {
			return
		}
		retryable := errors.Is(err, worlds.ErrEntityConflict) || worlds.IsRetryableWorldError(err)
		if attempt >= len(notifyRetryDelays) || !retryable {
			slog.ErrorContext(ctx, "Failed to resume the parent workflow's child-run completion hook",
				"parentRunId", notice.ParentRunID, "error", err)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(notifyRetryDelays[attempt]):
		}
	}
}

// resumeParent resumes the parent's hook with the notice's payload, wrapped
// for the parent's run as a client's resume wraps it.
func (h *Host) resumeParent(ctx context.Context, notice protocol.ParentNotice, resumeID string) error {
	hook, err := h.world.HooksGetByToken(ctx, worlds.HooksGetByTokenInput{Token: notice.Token})
	if err != nil {
		return err
	}
	options, err := worlds.HookPayloadOptions(ctx, worlds.NewClient(h.world), hook)
	if err != nil {
		return err
	}
	payload, err := worlds.EncodeDevaluePayload(notice.Payload, options)
	if err != nil {
		return err
	}
	_, err = worlds.ResumeHook(ctx, h.world, hook, payload, resumeID)
	return err
}

// call makes a World call, skipping a near-due timer this process already
// sent, as the Workflow SDK's sendNearDueTimerOnce does: the queue would
// drop the repeat by its key anyway.
func (h *Host) call(ctx context.Context, request protocol.WorldCall) protocol.ResultWorldResultOrWorldError {
	if request.QueueQueue == nil || !nearDueKey(request.QueueQueue.Input.IdempotencyKey) {
		return call(ctx, h.world, request)
	}
	key := request.QueueQueue.Input.IdempotencyKey
	if !h.sentTimers.add(key) {
		return protocol.ResultWorldResultOrWorldError{Ok: &protocol.WorldResult{Queued: &protocol.QueueResult{}}}
	}
	result := call(ctx, h.world, request)
	if result.Err != nil {
		h.sentTimers.remove(key)
	}
	return result
}

// nearDueKey reports whether key is a timer's key by the second it was
// sent, wait:<id>:<resumeAtMs>:s<second>.
func nearDueKey(key string) bool {
	rest, ok := strings.CutPrefix(key, "wait:")
	if !ok {
		return false
	}
	i := strings.LastIndex(rest, ":s")
	if i < 0 || i+2 == len(rest) {
		return false
	}
	for _, c := range rest[i+2:] {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// sentKeysLimit is how many keys sentKeys remembers, as the Workflow SDK's
// SENT_NEAR_DUE_TIMER_KEYS_LIMIT.
const sentKeysLimit = 10_000

// sentKeys is a set of the newest keys, safe for concurrent use.
type sentKeys struct {
	mu    sync.Mutex
	keys  map[string]struct{}
	order []string
}

// add adds key and reports whether it was new.
func (s *sentKeys) add(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[key]; ok {
		return false
	}
	if s.keys == nil {
		s.keys = make(map[string]struct{})
	}
	s.keys[key] = struct{}{}
	s.order = append(s.order, key)
	for len(s.keys) > sentKeysLimit {
		delete(s.keys, s.order[0])
		s.order = s.order[1:]
	}
	return true
}

// remove forgets key, so a later delivery sends it again.
func (s *sentKeys) remove(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.keys, key)
}

func errNoVariant(union string) error {
	return fmt.Errorf("%s: no variant is set", union)
}
