// Package protocol holds the Go types of the worker protocol between the
// core, its host and the SDK, and their CBOR encoding.
//
// The types cross the core's boundary in CBOR: times are tag 1 times of
// epoch seconds, held as Unix milliseconds, payloads byte strings, and a
// union sets one of its variant fields. Their codec is generated from the schema with them, and reads and
// writes the bytes the core does, without reflection.
package protocol

import (
	"fmt"
	"sync"
)

//go:generate go run ../internal/protogen ../../spec/schema/protocol.json protocol_gen.go

// Version is the worker protocol version these types describe.
const Version = 0

// maxNestedLevels is the deepest nesting of arrays, maps and tags that
// Unmarshal reads, twice what the core reads (256 levels), so a host reads
// whatever the core writes back.
const maxNestedLevels = 512

// DevaluePrefix is the prefix of an EncodedValue's devalue text.
const DevaluePrefix = "devl"

// FrozenTag is the devalue type an SDK wraps a value in to mark it frozen,
// as a JavaScript workflow freezes one with Object.freeze or immer:
// ["Frozen", index], in a step's input and a step's output. The core
// writes a frozen value, and everything it holds, as a state reference to
// the versions the run's log holds, as the Workflow SDK writes frozen
// values, and writes the payload without the type.
const FrozenTag = "Frozen"

// The built-in steps the core schedules for CommandAwaitChildRun, which
// every SDK registers under the IDs the Workflow SDK's builders give its
// Run class's steps. ReadFinishedRunsStep is Run.readFinishedRunIds: its
// input is {args: [runIds], closureVars, thisVal} with the Run class as
// thisVal, and it returns the IDs of the runs that are completed, failed,
// cancelled or not found, in their order. ReadReturnValueStep is
// Run#readReturnValue: its input is {args: [], closureVars, thisVal} with
// the run's Run instance, whose data holds its runId, as thisVal; it waits
// for the run to end and returns its output, or fails for good with its
// error. RunClassID is the Run class's serialization ID.
const (
	ReadFinishedRunsStep = "step//@workflow/core/runtime/run@" + WorkflowCoreVersion + "//Run.readFinishedRunIds"
	ReadReturnValueStep  = "step//@workflow/core/runtime/run@" + WorkflowCoreVersion + "//Run#readReturnValue"
	RunClassID           = "class//@workflow/core/runtime/run@" + WorkflowCoreVersion + "//Run"
)

// WorkflowCoreVersion is the @workflow/core release whose payload formats
// and capabilities the core follows: a health check answers with it, and a
// host records it as a run's executionContext workflowCoreVersion, which the
// Workflow SDK detects a run's formats by.
const WorkflowCoreVersion = "5.13.2"

// ChildRunCompletionTokenPrefix is the prefix of a workflow's child-run
// completion hook token, before its run ID.
const ChildRunCompletionTokenPrefix = "wkf_child_run_completion:"

// DevalueValue returns the value of devalue text: DevaluePrefix, then the
// text.
func DevalueValue(text []byte) EncodedValue {
	value := make(EncodedValue, 0, len(DevaluePrefix)+len(text))
	return append(append(value, DevaluePrefix...), text...)
}

// Devalue returns the value's devalue text, after its prefix, and false
// when it doesn't start with DevaluePrefix.
func (v EncodedValue) Devalue() ([]byte, bool) {
	if len(v) < len(DevaluePrefix) || string(v[:len(DevaluePrefix)]) != DevaluePrefix {
		return nil, false
	}
	return v[len(DevaluePrefix):], true
}

// On reports whether a is declared and active.
func (a *Active) On() bool { return a != nil && a.Active }

// Marshal encodes a protocol value in CBOR, as the core reads it. It takes
// a protocol type, a pointer to one, or a value data of unknown shape holds:
// nil, a boolean, a number, a string, a byte string, a RawValue, or a list
// or string-keyed map of them.
func Marshal(value any) ([]byte, error) {
	e := newEncoder()
	e.any(value)
	return e.finish()
}

// Unmarshal decodes a protocol value from CBOR, as the core writes it, into
// value: a pointer to a protocol type, to any, which reads data of unknown
// shape as maps, lists, strings, byte strings, uint64, int64, float64 and
// booleans, to a map of such values, or to a RawValue.
func Unmarshal(data []byte, value any) error {
	d := decoder{data: data}
	if !decodeGenerated(&d, value) {
		switch value := value.(type) {
		case *any:
			*value = d.any()
		case *map[string]any:
			*value = d.anyMap()
		case *map[string]string:
			*value = d.stringMap()
		case *RawValue:
			*value = d.raw()
		case *string:
			*value = d.text()
		case *[]byte:
			*value = d.bytes()
		default:
			return fmt.Errorf("protocol: cannot decode into a value of type %T", value)
		}
	}
	return finish(&d)
}

// MarshalCBOR writes the item as it is, null when it is empty.
func (v RawValue) MarshalCBOR() ([]byte, error) {
	if len(v) == 0 {
		return []byte{simpleNull}, nil
	}
	return v, nil
}

// UnmarshalCBOR keeps a copy of the item.
func (v *RawValue) UnmarshalCBOR(data []byte) error {
	d := decoder{data: data}
	*v = d.raw()
	return finish(&d)
}

// IsNull reports whether the value is absent or null.
func (v RawValue) IsNull() bool {
	return len(v) == 0 || (len(v) == 1 && (v[0] == simpleNull || v[0] == simpleUndefined))
}

// newEncoder returns an encoder writing into a pooled buffer.
func newEncoder() *encoder {
	return encoders.Get().(*encoder)
}

// finish returns a copy of what the encoder wrote, so an encoding costs one
// allocation of its own size, and puts the encoder back in the pool.
func (e *encoder) finish() ([]byte, error) {
	var out []byte
	err := e.err
	if err == nil {
		out = append(make([]byte, 0, len(e.buf)), e.buf...)
	}
	if cap(e.buf) <= maxPooledBuffer {
		e.buf, e.err = e.buf[:0], nil
		encoders.Put(e)
	}
	return out, err
}

// encoders holds encoders between encodings.
var encoders = sync.Pool{New: func() any {
	return &encoder{buf: make([]byte, 0, 1024)}
}}

// maxPooledBuffer is the largest buffer kept for later encodings, so one
// large message doesn't hold its memory.
const maxPooledBuffer = 64 << 10

// unmarshalWith decodes data with a generated decoder.
func unmarshalWith(data []byte, decode func(*decoder)) error {
	d := decoder{data: data}
	decode(&d)
	return finish(&d)
}

// finish returns a decoding's error, or an error for data left after the
// item.
func finish(d *decoder) error {
	if d.err != nil {
		return d.err
	}
	if d.pos != len(d.data) {
		return fmt.Errorf("protocol: %d bytes of extraneous data after the item", len(d.data)-d.pos)
	}
	return nil
}

// capacity returns the capacity to make for a list or map of n entries, -1
// for unknown, which the data's length bounds when it is large.
func capacity(n int) int {
	return min(max(n, 0), 1024)
}

func errNoVariant(union string) error {
	return fmt.Errorf("protocol: %s: no variant is set", union)
}

func errUnknownVariant(union, tag string) error {
	return fmt.Errorf("protocol: %s: unknown variant %q", union, tag)
}
