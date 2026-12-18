package host

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
)

// StepFunc runs one attempt of a step. Its input and output are devalue
// text; the core wraps and opens payloads.
type StepFunc func(ctx context.Context, invocation StepInvocation) StepOutcome

// StepRegistration is a registered step function.
type StepRegistration struct {
	Func StepFunc
	// MaxRetries overrides the core's default retries when set.
	MaxRetries *uint32
}

// Host executes a World's deliveries through the core. It is a
// worlds.Executor.
type Host struct {
	core      *Core
	world     worlds.World
	steps     map[string]StepRegistration
	workflows []string
	instances chan *Instance
	// Now is the host's clock.
	Now func() time.Time
	// trace, when set, sees each message sent to the core.
	trace func(message []byte)
}

// New returns a Host that runs steps on world through core, with up to
// concurrency instances of the core at once.
func New(core *Core, world worlds.World, workflows []string, steps map[string]StepRegistration, concurrency int) *Host {
	return &Host{core: core, world: world, steps: steps, workflows: workflows, instances: make(chan *Instance, max(concurrency, 1)), Now: time.Now}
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

// Deliver runs one delivery through the core and returns its outcome.
func (h *Host) Deliver(ctx context.Context, input worlds.QueueInput) (_ DeliveryOutcome, err error) {
	instance, err := h.instance(ctx)
	if err != nil {
		return DeliveryOutcome{}, err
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
	start := DeliveryStart{
		ProtocolVersion: ProtocolVersion,
		Message:         fromQueueInput(input),
		Now:             h.now(),
		Entropy:         make(Payload, 32),
		DeploymentID:    h.world.DeploymentID(),
		Capabilities: &Capabilities{
			SetAttributes:      capabilities.SetAttributes,
			DeploymentAffinity: capabilities.DeploymentAffinity,
			StartHook:          capabilities.StartHook,
			HookResumeDedup:    capabilities.HookResumeDedup,
			// Every go-workflow World keeps retained tokens and takes forced
			// claims.
			HookRetention:  true,
			HookForceClaim: true,
		},
		Registry: Registry{Workflows: h.workflows},
	}
	rand.Read(start.Entropy)
	for name, step := range h.steps {
		start.Registry.Steps = append(start.Registry.Steps, RegisteredStep{Name: name, MaxRetries: step.MaxRetries})
	}
	encoded, err := encoding.Marshal(start)
	if err != nil {
		return DeliveryOutcome{}, err
	}
	if h.trace != nil {
		h.trace(encoded)
	}
	session, output, err := instance.Start(ctx, encoded)
	if err != nil {
		return DeliveryOutcome{}, err
	}
	defer session.Free(ctx)
	for {
		var next Next
		if err := decoding.Unmarshal(output, &next); err != nil {
			return DeliveryOutcome{}, fmt.Errorf("decode the core's request: %w", err)
		}
		var answers []HostInput
		switch {
		case next.Done != nil:
			return next.Done.Outcome, nil
		case next.Effects != nil:
			for _, effect := range next.Effects.Effects {
				answers = append(answers, HostInput{EffectCompleted: &HostInputEffectCompleted{ID: effect.ID, Result: call(ctx, h.world, effect.Call)}})
			}
		case next.RunStep != nil:
			step, ok := h.steps[next.RunStep.StepName]
			if !ok {
				return DeliveryOutcome{}, fmt.Errorf("the core ran an unregistered step %q", next.RunStep.StepName)
			}
			answers = append(answers, HostInput{StepCompleted: &HostInputStepCompleted{Outcome: step.Func(ctx, *next.RunStep)}})
		default:
			return DeliveryOutcome{}, errors.New("the host cannot run workflow code yet")
		}
		for _, answer := range answers {
			message, err := encoding.Marshal(HostMessage{Now: h.now(), Input: answer})
			if err != nil {
				return DeliveryOutcome{}, err
			}
			if h.trace != nil {
				h.trace(message)
			}
			if output, err = session.Send(ctx, message); err != nil {
				return DeliveryOutcome{}, err
			}
		}
	}
}

func (h *Host) now() Timestamp {
	return Timestamp(h.Now().UnixMilli())
}

func (h *Host) instance(ctx context.Context) (*Instance, error) {
	select {
	case instance := <-h.instances:
		return instance, nil
	default:
		return h.core.Instantiate(ctx)
	}
}

func (h *Host) release(ctx context.Context, instance *Instance) {
	select {
	case h.instances <- instance:
	default:
		instance.Close(ctx)
	}
}
