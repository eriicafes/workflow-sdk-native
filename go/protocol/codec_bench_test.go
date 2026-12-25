package protocol

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkCodec decodes and encodes the largest wire vector of each
// message the host exchanges with the core most.
func BenchmarkCodec(b *testing.B) {
	for _, bench := range []struct {
		name, file, tag string
		make            func() any
	}{
		{"DeliveryStart", "delivery-start", "", func() any { return new(DeliveryStart) }},
		{"NextEffects", "next", "effects", func() any { return new(Next) }},
		{"HostMessage", "host-message", "", func() any { return new(HostMessage) }},
		{"CallStart", "call-start", "", func() any { return new(CallStart) }},
		{"CallRead", "call-next", "read", func() any { return new(CallNext) }},
		{"CallCommit", "call-next", "commit", func() any { return new(CallNext) }},
		{"StoreAnswer", "store-answer", "records", func() any { return new(StoreAnswer) }},
	} {
		data := largestMessage(b, bench.file, bench.tag)
		b.Run(bench.name+"/decode", func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				if err := Unmarshal(data, bench.make()); err != nil {
					b.Fatal(err)
				}
			}
		})
		value := bench.make()
		if err := Unmarshal(data, value); err != nil {
			b.Fatal(err)
		}
		b.Run(bench.name+"/encode", func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Marshal(value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// largestMessage returns the CBOR of a wire vector file's largest message,
// of those whose type is tag when tag is set.
func largestMessage(tb testing.TB, file, tag string) []byte {
	tb.Helper()
	dir := os.Getenv("WORKFLOW_VECTORS")
	if dir == "" {
		dir = filepath.Join("..", "..", "spec", "vectors")
	}
	text, err := os.ReadFile(filepath.Join(dir, "wire", file+".json"))
	if err != nil {
		tb.Fatal(err)
	}
	var vector struct {
		Messages []struct {
			JSON struct {
				Type string `json:"type"`
			} `json:"json"`
			CBOR string `json:"cbor"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(text, &vector); err != nil {
		tb.Fatal(err)
	}
	var largest string
	for _, message := range vector.Messages {
		if (tag == "" || message.JSON.Type == tag) && len(message.CBOR) > len(largest) {
			largest = message.CBOR
		}
	}
	data, err := hex.DecodeString(largest)
	if err != nil || len(data) == 0 {
		tb.Fatalf("no %s message in %s: %v", tag, file, err)
	}
	return data
}
