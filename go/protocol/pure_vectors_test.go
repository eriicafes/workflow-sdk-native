package protocol

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
)

// Each pure vector's call, made through the embedded core, answers with the
// vector's reply, as the Rust and JavaScript hosts' cores answer.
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
