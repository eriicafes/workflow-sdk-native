// Package protocol holds the Go types of the worker protocol between the
// core, its host and the SDK, and their CBOR encoding.
//
// The types cross the core's boundary in CBOR: times are Unix
// milliseconds, payloads byte strings, and a union sets one of its variant
// fields.
package protocol

import (
	"fmt"
	"reflect"

	"github.com/fxamacker/cbor/v2"
)

//go:generate go run ../internal/protogen ../../spec/schema/protocol.json protocol_gen.go

// Version is the worker protocol version these types describe.
const Version = 0

// maxNestedLevels is the deepest nesting of arrays, maps and tags that
// Unmarshal reads.
const maxNestedLevels = 512

// Wire encodings of the protocol's CBOR. Maps of unknown shape decode to
// map[string]any, as JSON's do. Decoding reads values nested up to
// maxNestedLevels deep, twice what the core reads (256 levels), so a host
// reads whatever the core writes back.
var (
	encoding = func() cbor.EncMode {
		mode, err := cbor.EncOptions{}.EncMode()
		if err != nil {
			panic(err)
		}
		return mode
	}()
	decoding = func() cbor.DecMode {
		mode, err := cbor.DecOptions{DefaultMapType: reflect.TypeFor[map[string]any](), MaxNestedLevels: maxNestedLevels}.DecMode()
		if err != nil {
			panic(err)
		}
		return mode
	}()
)

// Marshal encodes a protocol value in CBOR, as the core reads it.
func Marshal(value any) ([]byte, error) {
	return encoding.Marshal(value)
}

// Unmarshal decodes a protocol value from CBOR, as the core writes it.
func Unmarshal(data []byte, value any) error {
	return decoding.Unmarshal(data, value)
}

func errNoVariant(union string) error {
	return fmt.Errorf("%s: no variant is set", union)
}

func errUnknownVariant(union, tag string) error {
	return fmt.Errorf("%s: unknown variant %q", union, tag)
}

// unionTag returns the tag of a tagged union's encoding. The core writes
// the tag first, so it is read without decoding the rest; other encoders'
// unions are decoded to find it.
func unionTag(data []byte, field string) (string, error) {
	if tag, ok := firstTextField(data, field); ok {
		return tag, nil
	}
	var head map[string]cbor.RawMessage
	if err := decoding.Unmarshal(data, &head); err != nil {
		return "", err
	}
	var tag string
	if err := decoding.Unmarshal(head[field], &tag); err != nil {
		return "", fmt.Errorf("%s: %w", field, err)
	}
	return tag, nil
}

// firstTextField reads a map's first entry when its key is field and its
// value is a short definite-length text string.
func firstTextField(data []byte, field string) (string, bool) {
	if len(data) < 2 || data[0]>>5 != 5 {
		return "", false
	}
	rest := data[1:]
	if data[0]&0x1f >= 24 {
		if data[0]&0x1f != 24 || len(rest) < 1 {
			return "", false
		}
		rest = rest[1:]
	}
	key, rest, ok := shortText(rest)
	if !ok || key != field {
		return "", false
	}
	value, _, ok := shortText(rest)
	return value, ok
}

// shortText reads a text string of fewer than 256 bytes.
func shortText(data []byte) (string, []byte, bool) {
	if len(data) < 1 || data[0]>>5 != 3 {
		return "", nil, false
	}
	length, data := int(data[0]&0x1f), data[1:]
	switch {
	case length == 24 && len(data) >= 1:
		length, data = int(data[0]), data[1:]
	case length >= 24:
		return "", nil, false
	}
	if len(data) < length {
		return "", nil, false
	}
	return string(data[:length]), data[length:], true
}
