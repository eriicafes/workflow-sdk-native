package host

import (
	"context"
	"testing"

	"github.com/eriicafes/go-workflow/worlds/testworld"
)

// BenchmarkStepDelivery runs a whole step delivery: the core, the World
// calls on the test World and the step.
func BenchmarkStepDelivery(b *testing.B) {
	ctx := context.Background()
	host := newHost(b, nil)
	for b.Loop() {
		b.StopTimer()
		world := testworld.NewManual(nil)
		host.world = world
		input := startStep(b, world)
		b.StartTimer()
		if _, err := host.Deliver(ctx, input); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		world.Close()
		b.StartTimer()
	}
}

// BenchmarkBoundary replays a step delivery's messages through the core
// alone, and reports the cost of each call across the boundary.
func BenchmarkBoundary(b *testing.B) {
	ctx := context.Background()
	world := testworld.NewManual(nil)
	defer world.Close()
	var messages [][]byte
	host := newHost(b, world)
	host.trace = func(message []byte) { messages = append(messages, message) }
	if _, err := host.Deliver(ctx, startStep(b, world)); err != nil {
		b.Fatal(err)
	}
	instance, err := testCore(b).Instantiate(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer instance.Close(ctx)
	bytesIn := 0
	for _, message := range messages {
		bytesIn += len(message)
	}
	for b.Loop() {
		session, _, err := instance.Start(ctx, messages[0])
		if err != nil {
			b.Fatal(err)
		}
		for _, message := range messages[1:] {
			if _, err := session.Send(ctx, message); err != nil {
				b.Fatal(err)
			}
		}
		session.Free(ctx)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(len(messages)), "ns/call")
	b.ReportMetric(float64(len(messages)), "calls/delivery")
	b.ReportMetric(float64(bytesIn)/float64(len(messages)), "bytes/call")
}

// BenchmarkEmptyCall is wazero's cost of calling an export that does
// nothing.
func BenchmarkEmptyCall(b *testing.B) {
	ctx := context.Background()
	instance, err := testCore(b).Instantiate(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer instance.Close(ctx)
	version := instance.module.ExportedFunction("wfn_protocol_version")
	stack := make([]uint64, 1)
	for b.Loop() {
		if err := version.CallWithStack(ctx, stack); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkInstantiate is the cost of a fresh instance of the core.
func BenchmarkInstantiate(b *testing.B) {
	ctx := context.Background()
	core := testCore(b)
	for b.Loop() {
		instance, err := core.Instantiate(ctx)
		if err != nil {
			b.Fatal(err)
		}
		instance.Close(ctx)
	}
}
