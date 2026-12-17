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
	switch outcome.Type {
	case "ack":
		return nil
	case "redeliver":
		return worlds.Redeliver(time.Duration(outcome.After) * time.Millisecond)
	default:
		return errors.New(outcome.Message)
	}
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

	start := DeliveryStart{
		ProtocolVersion: ProtocolVersion,
		Message:         fromQueueInput(input),
		Now:             h.Now().UnixMilli(),
		Entropy:         make([]byte, 32),
		DeploymentID:    h.world.DeploymentID(),
		Capabilities:    capabilities(h.world.Capabilities()),
		Registry:        Registry{Workflows: h.workflows},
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
		switch next.Type {
		case "done":
			return *next.Outcome, nil
		case "effects":
			for _, effect := range next.Effects {
				reply := call(ctx, h.world, effect.Call)
				answers = append(answers, HostInput{Type: "effectCompleted", ID: effect.ID, Result: &reply})
			}
		case "runStep":
			step, ok := h.steps[next.StepName]
			if !ok {
				return DeliveryOutcome{}, fmt.Errorf("the core ran an unregistered step %q", next.StepName)
			}
			outcome := step.Func(ctx, next.StepInvocation)
			answers = append(answers, HostInput{Type: "stepCompleted", Outcome: &outcome})
		default:
			return DeliveryOutcome{}, fmt.Errorf("the host cannot do %q yet", next.Type)
		}
		for _, answer := range answers {
			message, err := encoding.Marshal(HostMessage{Now: h.Now().UnixMilli(), Input: answer})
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

func capabilities(c worlds.Capabilities) Capabilities {
	return Capabilities{SetAttributes: c.SetAttributes, DeploymentAffinity: c.DeploymentAffinity, StartHook: c.StartHook, HookResumeDedup: c.HookResumeDedup}
}
