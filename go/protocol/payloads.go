package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// payloadReferencePrefix starts a payload reference. No payload envelope
// starts with it.
const payloadReferencePrefix = "wref"

// PayloadReference returns a reference to the index-th payload a World
// holds: the prefix "wref" and the index as four big-endian bytes.
//
// The World rules never read a payload's bytes, they only move them, so a
// World sends them references in place of its payloads (ReferencePayloads)
// and resolves the references in their decision (RulesPayloads.Resolve).
func PayloadReference(index uint32) Payload {
	reference := make(Payload, len(payloadReferencePrefix)+4)
	copy(reference, payloadReferencePrefix)
	binary.BigEndian.PutUint32(reference[len(payloadReferencePrefix):], index)
	return reference
}

// ReferenceIndex returns the index a payload reference names, and false for
// a payload that is not a reference.
func (p Payload) ReferenceIndex() (uint32, bool) {
	return referenceIndex(p)
}

func referenceIndex(payload []byte) (uint32, bool) {
	if len(payload) != len(payloadReferencePrefix)+4 || !bytes.HasPrefix(payload, []byte(payloadReferencePrefix)) {
		return 0, false
	}
	return binary.BigEndian.Uint32(payload[len(payloadReferencePrefix):]), true
}

// RulesPayloads are the payloads a World kept out of a World rules call,
// which the references in the call name.
type RulesPayloads struct {
	payloads [][]byte
}

// Len returns the number of payloads kept out of the call.
func (p *RulesPayloads) Len() int {
	return len(p.payloads)
}

// ReferencedPayloadSize is the size from which ReferencePayloads replaces a
// payload with a reference. Below it, sending the payload costs less than
// resolving a reference.
const ReferencedPayloadSize = 1024

// ReferencePayloads replaces each payload of call of ReferencedPayloadSize
// bytes or more with a reference to it, and returns the payloads it
// replaced. A payload is a Payload, or a byte string in an event's data.
func ReferencePayloads(call *RulesCall) *RulesPayloads {
	payloads := &RulesPayloads{}
	call.walkPayloads(func(payload []byte) ([]byte, bool, error) {
		if len(payload) < ReferencedPayloadSize {
			return nil, false, nil
		}
		payloads.payloads = append(payloads.payloads, payload)
		return PayloadReference(uint32(len(payloads.payloads) - 1)), true, nil
	})
	return payloads
}

// Resolve replaces each payload reference in decision with the payload it
// names. The rules put a reference wherever the payload it names belongs:
// in the events they append, the records they write and the result.
func (p *RulesPayloads) Resolve(decision *RulesDecision) error {
	if len(p.payloads) == 0 {
		return nil
	}
	_, err := decision.walkPayloads(func(payload []byte) ([]byte, bool, error) {
		index, ok := referenceIndex(payload)
		if !ok {
			return nil, false, nil
		}
		if int(index) >= len(p.payloads) {
			return nil, false, fmt.Errorf("protocol: the payload reference %d names no payload of the call", index)
		}
		return p.payloads[index], true, nil
	})
	return err
}

// payloadChange is called with each payload a walk finds, and returns its
// replacement and whether it replaces it.
type payloadChange func([]byte) ([]byte, bool, error)

// walkAny walks the payloads of a value held in an interface, such as data
// of unknown shape. It changes maps and lists in place and returns the
// value to put back when the value itself was replaced.
func walkAny(value any, change payloadChange) (any, bool, error) {
	switch value := value.(type) {
	case nil, string, bool, int64, uint64, float64:
		return nil, false, nil
	case []byte:
		return change(value)
	case Payload:
		replaced, ok, err := change(value)
		return Payload(replaced), ok, err
	case RawValue:
		return walkRaw(value, change)
	case map[string]any:
		for key, item := range value {
			replaced, ok, err := walkAny(item, change)
			if err != nil {
				return nil, false, err
			}
			if ok {
				value[key] = replaced
			}
		}
		return nil, false, nil
	case []any:
		for i, item := range value {
			replaced, ok, err := walkAny(item, change)
			if err != nil {
				return nil, false, err
			}
			if ok {
				value[i] = replaced
			}
		}
		return nil, false, nil
	}
	return walkGenerated(value, change)
}

// walkRaw walks the byte strings of an encoded item, and returns the item
// re-encoded with those change replaced. It copies the item only when it
// replaces one.
func walkRaw(value RawValue, change payloadChange) (RawValue, bool, error) {
	if len(value) == 0 {
		return value, false, nil
	}
	w := rawWalker{d: decoder{data: value}, change: change}
	w.item()
	if w.err != nil {
		return nil, false, w.err
	}
	if w.d.err != nil {
		return nil, false, w.d.err
	}
	if w.out == nil {
		return value, false, nil
	}
	return append(w.out, value[w.last:]...), true, nil
}

// rawWalker rewrites the byte strings of an encoded item that change
// replaces: out holds the rewritten item up to last in the original.
type rawWalker struct {
	d      decoder
	change payloadChange
	out    []byte
	last   int
	err    error
}

func (w *rawWalker) item() {
	d := &w.d
	start := d.pos
	major, n, indefinite := d.head()
	if d.err != nil || w.err != nil {
		return
	}
	switch major {
	case majorBytes:
		var content []byte
		if indefinite {
			content = d.chunks(majorBytes)
		} else {
			if n > uint64(len(d.data)-d.pos) {
				d.fail(errTruncated)
				return
			}
			content = d.data[d.pos : d.pos+int(n)]
			d.pos += int(n)
		}
		replaced, ok, err := w.change(content)
		if err != nil {
			w.err = err
			return
		}
		if ok {
			w.out = append(w.out, d.data[w.last:start]...)
			e := encoder{buf: w.out}
			e.bytes(replaced)
			w.out, w.last = e.buf, d.pos
		}
	case majorText:
		d.pos = start
		d.skip()
	case majorArray, majorMap:
		if !d.enter() {
			return
		}
		count := -1
		if !indefinite {
			count = int(min(n, uint64(len(d.data))))
		}
		for d.more(&count) {
			w.item()
			if major == majorMap {
				w.item()
			}
		}
	case majorTag:
		if !d.enter() {
			return
		}
		w.item()
		d.leave()
	}
}
