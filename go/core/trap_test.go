package core

import (
	"context"
	"errors"
	"testing"

	"github.com/tetratelabs/wazero/api"
)

// trapping is a function of the module that traps, as one the core panics
// in does.
type trapping struct {
	api.Function
}

var errTrap = errors.New("trap")

func (trapping) CallWithStack(context.Context, []uint64) error { return errTrap }

// counted is a function of the module that counts its calls.
type counted struct {
	api.Function
	calls int
}

func (c *counted) CallWithStack(ctx context.Context, stack []uint64) error {
	c.calls++
	return c.Function.CallWithStack(ctx, stack)
}

// trapInstance returns an instance of the embedded module.
func trapInstance(t *testing.T) *Instance {
	t.Helper()
	ctx := context.Background()
	c, err := New(ctx)
	if errors.Is(err, ErrNotEmbedded) {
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
	return instance
}

// A trap leaves the module's memory as it was mid-call, so a session is not
// freed after one: the free could trap too, or corrupt the memory.
func TestSessionsAreNotFreedAfterATrap(t *testing.T) {
	ctx := context.Background()
	host := NewHost(nil)
	for name, run := range map[string]func(*Instance) error{
		"start": func(i *Instance) error {
			i.fns.start = trapping{i.fns.start}
			_, _, err := i.Start(ctx, host, []byte("start"))
			return err
		},
		"feed": func(i *Instance) error {
			i.fns.feed = trapping{i.fns.feed}
			session := &Session{instance: i, handle: 1}
			_, err := session.Feed(ctx, []byte("feed"))
			if freed := session.Free(ctx); freed == nil {
				t.Error("feed: Free reported success")
			}
			return err
		},
		"call start": func(i *Instance) error {
			i.fns.callStart = trapping{i.fns.callStart}
			_, _, err := i.StartCall(ctx, []byte("start"))
			return err
		},
		"call send": func(i *Instance) error {
			i.fns.callSend = trapping{i.fns.callSend}
			session := &CallSession{instance: i, handle: 1}
			_, err := session.Send(ctx, []byte("answer"))
			if freed := session.Free(ctx); freed == nil {
				t.Error("call send: Free reported success")
			}
			return err
		},
	} {
		instance := trapInstance(t)
		instance.hosts = []describedHost{{host: host, handle: 1}}
		free, callFree := &counted{Function: instance.fns.free}, &counted{Function: instance.fns.callFree}
		instance.fns.free, instance.fns.callFree = free, callFree
		if err := run(instance); !errors.Is(err, errTrap) {
			t.Errorf("%s: %v", name, err)
		}
		if free.calls+callFree.calls != 0 {
			t.Errorf("%s: the session was freed", name)
		}
	}
}

// A session whose start the core refuses is freed, and its instance runs
// the next one.
func TestSessionsAreFreedAfterARefusal(t *testing.T) {
	ctx := context.Background()
	instance := trapInstance(t)
	callFree := &counted{Function: instance.fns.callFree}
	instance.fns.callFree = callFree
	for range 2 {
		var status *StatusError
		if _, _, err := instance.StartCall(ctx, []byte("start")); !errors.As(err, &status) || status.Status == StatusPanic {
			t.Fatal(err)
		}
	}
	if callFree.calls != 2 {
		t.Fatalf("%d sessions were freed, want 2", callFree.calls)
	}
}
