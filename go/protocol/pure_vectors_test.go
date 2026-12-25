package protocol

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
)

// Each pure vector's call, made through the embedded core, answers with the
// vector's reply, as the Rust and JavaScript hosts' cores answer. A wrapped
// payload's compressed bytes are its codec's implementation's, so a payload
// is compared by its format and the value it opens to.
func TestPureVectors(t *testing.T) {
	ctx := context.Background()
	c, err := core.New(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	instance, err := c.Instantiate(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close(ctx)
	files, _ := filepath.Glob(filepath.Join(vectorsDir(), "pure", "*.json"))
	if len(files) == 0 {
		t.Fatal("no pure vectors")
	}
	for _, file := range files {
		var vector struct {
			Name  string          `json:"name"`
			Call  json.RawMessage `json:"call"`
			Reply json.RawMessage `json:"reply"`
		}
		readJSON(t, file, &vector)
		var call any
		decodeJSON(t, vector.Call, &call)
		typed := new(PureCall)
		if err := Unmarshal(jsonToCBOR(t, call), typed); err != nil {
			t.Fatalf("%s: %v", vector.Name, err)
		}
		encoded, err := Marshal(typed)
		if err != nil {
			t.Fatalf("%s: %v", vector.Name, err)
		}
		reply, err := instance.Pure(ctx, encoded)
		if err != nil {
			t.Fatalf("%s: %v", vector.Name, err)
		}
		if typed.Wrap != nil {
			var want struct {
				Bytes []byte `json:"bytes"`
			}
			decodeJSON(t, vector.Reply, &want)
			var got PureReply
			if err := Unmarshal(reply, &got); err != nil || got.Bytes == nil {
				t.Fatalf("%s: %v", vector.Name, err)
			}
			if string(got.Bytes.Bytes[:4]) != string(want.Bytes[:4]) {
				t.Errorf("%s: the payload's format is %q", vector.Name, got.Bytes.Bytes[:4])
			}
			if opened, wanted := openPure(t, instance, got.Bytes.Bytes), openPure(t, instance, want.Bytes); opened != wanted {
				t.Errorf("%s: the payload opens to %q, not %q", vector.Name, opened, wanted)
			}
			continue
		}
		var want any
		decodeJSON(t, vector.Reply, &want)
		got := plain(t, reply)
		if path, ok := covers(want, got, ""); !ok {
			t.Errorf("%s: the reply differs at %s", vector.Name, path)
		}
		if path, ok := covers(got, want, ""); !ok {
			t.Errorf("%s: the reply differs at %s", vector.Name, path)
		}
	}
}

// openPure returns the value an unprotected payload holds, as the core
// opens it.
func openPure(t *testing.T, instance *core.Instance, payload []byte) string {
	t.Helper()
	encoded, err := Marshal(&PureCall{Open: &PureCallOpen{Payload: payload}})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := instance.Pure(context.Background(), encoded)
	if err != nil {
		t.Fatal(err)
	}
	var opened PureReply
	if err := Unmarshal(reply, &opened); err != nil || opened.Value == nil {
		t.Fatalf("open: %v", err)
	}
	return string(opened.Value.Value)
}
