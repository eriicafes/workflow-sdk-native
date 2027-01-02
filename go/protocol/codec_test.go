package protocol

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// vectorsDir is spec/vectors, or the directory WORKFLOW_VECTORS names.
func vectorsDir() string {
	if dir := os.Getenv("WORKFLOW_VECTORS"); dir != "" {
		return dir
	}
	return filepath.Join("..", "..", "spec", "vectors")
}

// wireMessage is a message of a wire vector: its JSON, and the CBOR the
// core writes for it.
type wireMessage struct {
	Type string
	JSON json.RawMessage
	CBOR []byte
}

// wireMessages reads the wire vectors' messages.
func wireMessages(tb testing.TB) []wireMessage {
	tb.Helper()
	files, err := filepath.Glob(filepath.Join(vectorsDir(), "wire", "*.json"))
	if err != nil || len(files) == 0 {
		tb.Fatalf("no wire vectors: %v", err)
	}
	var messages []wireMessage
	for _, file := range files {
		var vector struct {
			Type     string `json:"type"`
			Messages []struct {
				JSON json.RawMessage `json:"json"`
				CBOR string          `json:"cbor"`
			} `json:"messages"`
		}
		readJSON(tb, file, &vector)
		for _, message := range vector.Messages {
			encoded, err := hex.DecodeString(message.CBOR)
			if err != nil {
				tb.Fatal(err)
			}
			messages = append(messages, wireMessage{vector.Type, message.JSON, encoded})
		}
	}
	return messages
}

// Every wire vector decodes to its type and encodes back to the core's
// bytes, and what it decodes to is its JSON.
func TestWireVectors(t *testing.T) {
	messages := wireMessages(t)
	types := map[string]bool{}
	reordered := 0
	for i, message := range messages {
		at := fmt.Sprintf("%s #%d", message.Type, i)
		value := newValue(t, message.Type)
		if err := Unmarshal(message.CBOR, value); err != nil {
			t.Fatalf("%s: %v", at, err)
		}
		encoded, err := Marshal(value)
		if err != nil {
			t.Fatalf("%s: %v", at, err)
		}
		if !bytes.Equal(encoded, message.CBOR) {
			// A queue message is data of unknown shape to Go, whose maps
			// it writes with their keys in byte order, where the core
			// writes a struct's fields in their order.
			if len(encoded) != len(message.CBOR) || !reflect.DeepEqual(plain(t, encoded), plain(t, message.CBOR)) {
				t.Errorf("%s: encodes to other bytes from offset %d\ncore: %x\ngo:   %x", at, firstDifference(encoded, message.CBOR), message.CBOR, encoded)
				continue
			}
			reordered++
		}
		var want any
		decodeJSON(t, message.JSON, &want)
		if path, ok := covers(want, plain(t, encoded), ""); !ok {
			t.Errorf("%s: differs from its JSON at %s", at, path)
		}
		types[message.Type] = true
	}
	t.Logf("%d messages of %d types, %d of them with a queue message's keys in another order", len(messages), len(types), reordered)
}

// Every message of the delivery and World vectors decodes to its type from
// its JSON, read as CBOR, and encodes back to the same values.
func TestVectorMessages(t *testing.T) {
	count := 0
	check := func(typ string, raw json.RawMessage, at string) {
		if len(raw) == 0 || string(raw) == "null" {
			return
		}
		var want any
		decodeJSON(t, raw, &want)
		value := newValue(t, typ)
		if err := Unmarshal(jsonToCBOR(t, want), value); err != nil {
			t.Fatalf("%s: %s: %v", at, typ, err)
		}
		encoded, err := Marshal(value)
		if err != nil {
			t.Fatalf("%s: %s: %v", at, typ, err)
		}
		if path, ok := covers(want, plain(t, encoded), ""); !ok {
			t.Errorf("%s: %s differs at %s", at, typ, path)
		}
		count++
	}
	files, _ := filepath.Glob(filepath.Join(vectorsDir(), "delivery", "*.json"))
	for _, file := range files {
		var vector struct {
			Host   json.RawMessage              `json:"host"`
			Start  json.RawMessage              `json:"start"`
			Script []map[string]json.RawMessage `json:"script"`
		}
		readJSON(t, file, &vector)
		at := filepath.Base(file)
		check("Host", vector.Host, at)
		check("DeliveryStart", vector.Start, at)
		for i, entry := range vector.Script {
			at := fmt.Sprintf("%s [%d]", at, i)
			check("Turn", entry["turn"], at)
			check("Feed", entry["feed"], at)
			check("Command", entry["command"], at)
			check("StepCommand", entry["stepCommand"], at)
			check("CommandReply", entry["reply"], at)
		}
	}
	for _, dir := range []string{"world", "world-local", "world-client"} {
		files, _ := filepath.Glob(filepath.Join(vectorsDir(), dir, "*.json"))
		for _, file := range files {
			var vector struct {
				Script []struct {
					Call   json.RawMessage            `json:"call"`
					Client json.RawMessage            `json:"client"`
					Result map[string]json.RawMessage `json:"result"`
				} `json:"script"`
			}
			readJSON(t, file, &vector)
			for i, entry := range vector.Script {
				at := fmt.Sprintf("%s/%s [%d]", dir, filepath.Base(file), i)
				check("WorldCall", entry.Call, at)
				check("ClientCall", entry.Client, at)
				if len(entry.Client) > 0 {
					check("ClientResult", entry.Result["ok"], at)
				} else {
					check("WorldResult", entry.Result["ok"], at)
				}
				check("WorldError", entry.Result["err"], at)
			}
		}
	}
	if count == 0 {
		t.Fatal("no vector messages")
	}
	t.Logf("%d messages", count)
}

// Every struct type encodes its zero value to CBOR that decodes back to the
// same bytes.
func TestZeroValues(t *testing.T) {
	for name, make := range protocolTypes {
		value := make()
		encoded, err := Marshal(value)
		if err != nil {
			// A union without a variant set does not encode.
			if strings.Contains(err.Error(), "no variant is set") {
				continue
			}
			t.Fatalf("%s: %v", name, err)
		}
		again := make()
		if err := Unmarshal(encoded, again); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		reencoded, err := Marshal(again)
		if err != nil || !bytes.Equal(reencoded, encoded) {
			t.Fatalf("%s: %x encodes back to %x (%v)", name, encoded, reencoded, err)
		}
	}
}

// Data of unknown shape decodes and encodes as the core's does: maps with
// their keys in byte order, floats in eight bytes and integers in their
// shortest form.
func TestValues(t *testing.T) {
	value := map[string]any{"b": []any{uint64(1), int64(-2), 1.5, "x", []byte{1}, nil, true}, "a": map[string]any{}}
	encoded, err := Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	want := "a2" + "6161" + "a0" + "6162" + "87" + "01" + "21" + "fb3ff8000000000000" + "6178" + "4101" + "f6" + "f5"
	if hex.EncodeToString(encoded) != want {
		t.Fatalf("encoded %x, want %s", encoded, want)
	}
	var decoded any
	if err := Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	again, _ := Marshal(decoded)
	if !bytes.Equal(again, encoded) {
		t.Fatalf("decoded %#v encodes to %x", decoded, again)
	}
	// Times read from whole floats, as the core reads them.
	var event Event
	if err := Unmarshal(mustHex(t, "a2"+"696372656174656441"+"74"+"fb4049000000000000"), &event); err == nil {
		t.Fatal("a map shorter than its head decoded")
	}
	if err := Unmarshal(mustHex(t, "a1"+"696372656174656441"+"74"+"fb4049000000000000"), &event); err != nil || event.CreatedAt != 50 {
		t.Fatalf("a float time read %d, %v", event.CreatedAt, err)
	}
	if err := Unmarshal(mustHex(t, "a1"+"696372656174656441"+"74"+"fb4049100000000000"), &event); err == nil {
		t.Fatal("a fractional time decoded")
	}
}

// Decoding reads data nested up to maxNestedLevels deep, and refuses
// deeper data, wherever it sits.
func TestNestingLimit(t *testing.T) {
	nested := func(depth int) []byte {
		return append(bytes.Repeat([]byte{0x81}, depth-1), 0x80)
	}
	var value any
	if err := Unmarshal(nested(maxNestedLevels), &value); err != nil {
		t.Fatalf("%d levels: %v", maxNestedLevels, err)
	}
	if err := Unmarshal(nested(maxNestedLevels+1), &value); err == nil || !strings.Contains(err.Error(), "max nested level") {
		t.Fatalf("%d levels: %v", maxNestedLevels+1, err)
	}
	// An unknown field is skipped under the same limit, and event data is
	// kept under it.
	for _, key := range []string{"unknown", "data"} {
		head := append([]byte{0xa1, 0x60 | byte(len(key))}, key...)
		var event Event
		if err := Unmarshal(append(head, nested(maxNestedLevels-1)...), &event); err != nil {
			t.Fatalf("%s at %d levels: %v", key, maxNestedLevels, err)
		}
		if err := Unmarshal(append(head, nested(maxNestedLevels)...), &event); err == nil {
			t.Fatalf("%s past %d levels decoded", key, maxNestedLevels)
		}
	}
}

// The decoder never panics, and what it decodes encodes to CBOR that
// decodes to the same encoding.
func FuzzUnmarshal(f *testing.F) {
	for _, message := range wireMessages(f) {
		f.Add(slices.Index(fuzzTypes, message.Type), message.CBOR)
	}
	f.Add(0, []byte{0xbf, 0x61, 0x61, 0x9f, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, typ int, data []byte) {
		name := fuzzTypes[(typ%len(fuzzTypes)+len(fuzzTypes))%len(fuzzTypes)]
		value := protocolTypes[name]()
		if Unmarshal(data, value) != nil {
			return
		}
		encoded, err := Marshal(value)
		if err != nil {
			return
		}
		again := protocolTypes[name]()
		if err := Unmarshal(encoded, again); err != nil {
			t.Fatalf("%s: %x decoded, and its encoding %x does not: %v", name, data, encoded, err)
		}
		reencoded, err := Marshal(again)
		if err != nil || !bytes.Equal(reencoded, encoded) {
			t.Fatalf("%s: %x encodes to %x, then to %x (%v)", name, data, encoded, reencoded, err)
		}
	})
}

// FuzzValues decodes data of unknown shape: no panics, and decoded values
// encode and decode back.
func FuzzValues(f *testing.F) {
	f.Add([]byte{0xa1, 0x61, 0x61, 0x82, 0x01, 0x41, 0x00})
	f.Add([]byte{0x9f, 0xf9, 0x3c, 0x00, 0xfa, 0x3f, 0x80, 0x00, 0x00, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var value any
		if Unmarshal(data, &value) != nil {
			return
		}
		encoded, err := Marshal(value)
		if err != nil {
			t.Fatalf("%x decoded to %#v, which does not encode: %v", data, value, err)
		}
		var again any
		if err := Unmarshal(encoded, &again); err != nil {
			t.Fatalf("%x encodes to %x, which does not decode: %v", data, encoded, err)
		}
		var raw RawValue
		if err := Unmarshal(data, &raw); err != nil || !bytes.Equal(raw, data) {
			t.Fatalf("%x read raw as %x: %v", data, raw, err)
		}
	})
}

// fuzzTypes are the messages FuzzUnmarshal decodes.
var fuzzTypes = []string{"Host", "DeliveryStart", "Turn", "Feed", "Command", "CommandReply", "StepCommand", "CallStart", "CallNext", "TransactionAnswer", "WorldCall", "WorldResult", "WorldError", "ClientCall", "ClientResult", "Event"}

func newValue(tb testing.TB, typ string) any {
	make, ok := protocolTypes[typ]
	if !ok {
		tb.Fatalf("no type %s", typ)
	}
	return make()
}

func readJSON(tb testing.TB, file string, value any) {
	tb.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		tb.Fatal(err)
	}
	if err := json.Unmarshal(data, value); err != nil {
		tb.Fatalf("%s: %v", file, err)
	}
}

func decodeJSON(tb testing.TB, data []byte, value any) {
	tb.Helper()
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(value); err != nil {
		tb.Fatal(err)
	}
}

func mustHex(tb testing.TB, text string) []byte {
	tb.Helper()
	data, err := hex.DecodeString(text)
	if err != nil {
		tb.Fatal(err)
	}
	return data
}

// jsonToCBOR encodes a JSON value as CBOR, keeping its text as text.
func jsonToCBOR(tb testing.TB, value any) []byte {
	tb.Helper()
	var convert func(any) any
	convert = func(value any) any {
		switch value := value.(type) {
		case json.Number:
			if n, err := strconv.ParseInt(string(value), 10, 64); err == nil {
				return n
			}
			if n, err := strconv.ParseUint(string(value), 10, 64); err == nil {
				return n
			}
			f, _ := value.Float64()
			return f
		case map[string]any:
			for key, item := range value {
				value[key] = convert(item)
			}
		case []any:
			for i, item := range value {
				value[i] = convert(item)
			}
		}
		return value
	}
	var copied any
	data, _ := json.Marshal(value)
	decodeJSON(tb, data, &copied)
	encoded, err := Marshal(convert(copied))
	if err != nil {
		tb.Fatal(err)
	}
	return encoded
}

// plain decodes CBOR to the values JSON holds: byte strings as base64 and
// numbers as json.Number.
func plain(tb testing.TB, data []byte) any {
	tb.Helper()
	var value any
	if err := Unmarshal(data, &value); err != nil {
		tb.Fatal(err)
	}
	var convert func(any) any
	convert = func(value any) any {
		switch value := value.(type) {
		case []byte:
			return base64.StdEncoding.EncodeToString(value)
		case uint64:
			return json.Number(strconv.FormatUint(value, 10))
		case int64:
			return json.Number(strconv.FormatInt(value, 10))
		case Timestamp:
			return json.Number(strconv.FormatInt(int64(value), 10))
		case float64:
			return json.Number(strconv.FormatFloat(value, 'g', -1, 64))
		case map[string]any:
			for key, item := range value {
				value[key] = convert(item)
			}
		case []any:
			for i, item := range value {
				value[i] = convert(item)
			}
		}
		return value
	}
	return convert(value)
}

// covers reports where encoded differs from value, other than in fields
// one of them leaves out and the other holds at its default, as the core's
// vector tests compare them.
func covers(value, encoded any, path string) (string, bool) {
	switch value := value.(type) {
	case map[string]any:
		other, ok := encoded.(map[string]any)
		if !ok {
			return path, false
		}
		for key, item := range value {
			at := path + "." + key
			if found, ok := other[key]; ok {
				if where, ok := covers(item, found, at); !ok {
					return where, false
				}
			} else if !isDefault(item) {
				return at, false
			}
		}
		for key, item := range other {
			if _, ok := value[key]; !ok && !isDefault(item) {
				return path + "." + key, false
			}
		}
		return "", true
	case []any:
		other, ok := encoded.([]any)
		if !ok || len(other) != len(value) {
			return path, false
		}
		for i := range value {
			if where, ok := covers(value[i], other[i], fmt.Sprintf("%s[%d]", path, i)); !ok {
				return where, false
			}
		}
		return "", true
	case json.Number:
		other, ok := encoded.(json.Number)
		return path, ok && sameNumber(value, other)
	}
	return path, value == encoded
}

func sameNumber(a, b json.Number) bool {
	if a == b {
		return true
	}
	x, errA := a.Float64()
	y, errB := b.Float64()
	return errA == nil && errB == nil && (x == y || math.Abs(x-y) <= 1e-9*math.Abs(x))
}

func isDefault(value any) bool {
	switch value := value.(type) {
	case nil:
		return true
	case bool:
		return !value
	case string:
		return value == ""
	case map[string]any:
		return len(value) == 0
	case []any:
		return len(value) == 0
	case json.Number:
		return value == "0"
	}
	return false
}

func firstDifference(a, b []byte) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}

func TestDevalueValue(t *testing.T) {
	value := DevalueValue([]byte("[1]"))
	if string(value) != "devl[1]" {
		t.Fatalf("value = %q", value)
	}
	if text, ok := value.Devalue(); !ok || string(text) != "[1]" {
		t.Fatalf("text = %q, %v", text, ok)
	}
	if _, ok := EncodedValue("[1]").Devalue(); ok {
		t.Fatal("a value without its prefix has devalue text")
	}
}
