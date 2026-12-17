package host

import (
	"fmt"

	"github.com/fxamacker/cbor/v2"
)

// The worker protocol's types are generated from its JSON Schema into
// protocol_gen.go. They cross the core's boundary in CBOR: times are Unix
// milliseconds, payloads byte strings, and a union sets one of its variant
// fields.
//go:generate go run ./internal/protogen ../../spec/schema/protocol.json protocol_gen.go

// ProtocolVersion is the worker protocol version this host speaks.
const ProtocolVersion = 0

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
