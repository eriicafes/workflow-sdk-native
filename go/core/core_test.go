package core_test

import (
	"context"
	"errors"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// The embedded module speaks the protocol version of the types beside it.
func TestEmbeddedModule(t *testing.T) {
	ctx := context.Background()
	c, err := core.New(ctx)
	if errors.Is(err, core.ErrNotEmbedded) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	instance, err := c.Instantiate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close(ctx)
	version, err := instance.ProtocolVersion(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if version != protocol.Version {
		t.Fatalf("the module speaks protocol %d, the types %d", version, protocol.Version)
	}
}
