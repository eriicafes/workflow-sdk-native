package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"reflect"
	"sync"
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
	walkPayloads(reflect.ValueOf(call).Elem(), func(payload []byte) ([]byte, bool, error) {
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
	_, err := walkPayloads(reflect.ValueOf(decision).Elem(), func(payload []byte) ([]byte, bool, error) {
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

// walkPayloads calls change on each payload in value, which is settable, and
// sets each payload it replaces. It reports whether it replaced any.
func walkPayloads(value reflect.Value, change func([]byte) ([]byte, bool, error)) (bool, error) {
	t := value.Type()
	if !mayHoldPayloads(t) {
		return false, nil
	}
	switch t.Kind() {
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			replaced, ok, err := change(value.Bytes())
			if ok {
				value.SetBytes(replaced)
			}
			return ok, err
		}
		changed := false
		for i := range value.Len() {
			replaced, err := walkPayloads(value.Index(i), change)
			if err != nil {
				return false, err
			}
			changed = changed || replaced
		}
		return changed, nil
	case reflect.Pointer:
		if value.IsNil() {
			return false, nil
		}
		return walkPayloads(value.Elem(), change)
	case reflect.Struct:
		changed := false
		for _, i := range payloadFields(t) {
			replaced, err := walkPayloads(value.Field(i), change)
			if err != nil {
				return false, err
			}
			changed = changed || replaced
		}
		return changed, nil
	case reflect.Map:
		changed := false
		entries := value.MapRange()
		for entries.Next() {
			entry := reflect.New(t.Elem()).Elem()
			entry.Set(entries.Value())
			replaced, err := walkPayloads(entry, change)
			if err != nil {
				return false, err
			}
			if replaced {
				value.SetMapIndex(entries.Key(), entry)
				changed = true
			}
		}
		return changed, nil
	case reflect.Interface:
		if value.IsNil() {
			return false, nil
		}
		replaced, ok, err := walkAny(value.Interface(), change)
		if ok {
			value.Set(reflect.ValueOf(replaced))
		}
		return ok, err
	}
	return false, nil
}

// walkAny is walkPayloads for a value held in an interface, such as event
// data decoded into maps. It changes maps and slices in place and returns
// the value to put back when the value itself was replaced.
func walkAny(value any, change func([]byte) ([]byte, bool, error)) (any, bool, error) {
	switch value := value.(type) {
	case nil, string, bool, int64, uint64, float64:
		return nil, false, nil
	case []byte:
		return change(value)
	case Payload:
		replaced, ok, err := change(value)
		return Payload(replaced), ok, err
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
	held := reflect.ValueOf(value)
	copied := reflect.New(held.Type()).Elem()
	copied.Set(held)
	replaced, err := walkPayloads(copied, change)
	if !replaced || err != nil {
		return nil, false, err
	}
	return copied.Interface(), true, nil
}

// holdsPayloads caches, by type, whether a value of the type may hold a
// payload.
var holdsPayloads sync.Map

// structPayloadFields caches, by struct type, the indexes of its fields that
// may hold a payload.
var structPayloadFields sync.Map

// payloadFields returns the indexes of the fields of struct type t that may
// hold a payload.
func payloadFields(t reflect.Type) []int {
	if fields, ok := structPayloadFields.Load(t); ok {
		return fields.([]int)
	}
	var fields []int
	for i := range t.NumField() {
		if t.Field(i).IsExported() && mayHoldPayloads(t.Field(i).Type) {
			fields = append(fields, i)
		}
	}
	structPayloadFields.Store(t, fields)
	return fields
}

// mayHoldPayloads reports whether a value of type t may hold a payload: a
// byte string, or a value that holds one or holds an interface.
func mayHoldPayloads(t reflect.Type) bool {
	if known, ok := holdsPayloads.Load(t); ok {
		return known.(bool)
	}
	holds := typeHoldsPayloads(t, map[reflect.Type]bool{})
	holdsPayloads.Store(t, holds)
	return holds
}

// typeHoldsPayloads works out mayHoldPayloads for t, skipping the types in
// visiting: a type that holds itself holds a payload only beside itself.
func typeHoldsPayloads(t reflect.Type, visiting map[reflect.Type]bool) bool {
	if known, ok := holdsPayloads.Load(t); ok {
		return known.(bool)
	}
	if visiting[t] {
		return false
	}
	visiting[t] = true
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Slice:
		return t.Elem().Kind() == reflect.Uint8 || typeHoldsPayloads(t.Elem(), visiting)
	case reflect.Pointer, reflect.Map:
		return typeHoldsPayloads(t.Elem(), visiting)
	case reflect.Struct:
		for i := range t.NumField() {
			if t.Field(i).IsExported() && typeHoldsPayloads(t.Field(i).Type, visiting) {
				return true
			}
		}
	}
	return false
}
