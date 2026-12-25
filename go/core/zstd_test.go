package core_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"math/rand/v2"
	"testing"

	"github.com/eriicafes/workflow-sdk-native/go/core"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
	"github.com/klauspost/compress/zstd"
)

// Payloads are compressed with the host's zstd: a step's result of base64
// text, which has no matches, is one frame with its content size whose
// literals are entropy coded, as libzstd at level 3 writes it.
func TestZstdCompress(t *testing.T) {
	ctx := context.Background()
	instance := instantiate(t)
	text := base64Text(100 << 10)
	result := stepResult(t, ctx, instance, []byte("devl[1]"), text)
	if !bytes.HasPrefix(result, []byte("zstd")) {
		t.Fatalf("the result is stored as %q, want zstd", result[:4])
	}
	var header zstd.Header
	if err := header.Decode(result[4:]); err != nil || !header.HasFCS || header.FrameContentSize != uint64(4+len(text)) || header.HasCheckSum {
		t.Fatalf("frame header %+v (%v), want the content size %d and no checksum", header, err, 4+len(text))
	}
	if ratio := float64(len(result)) / float64(4+len(text)); ratio > 0.76 {
		t.Fatalf("base64 text is stored at %.3f of its size, want libzstd's 0.752", ratio)
	}
	opened, err := opened(result)
	if err != nil || !bytes.Equal(opened, append([]byte("devl"), text...)) {
		t.Fatalf("the result opens to %.40q (%v)", opened, err)
	}
}

// zstd inputs open, whether their frames give their content size or not,
// and in more than one frame.
func TestZstdDecompress(t *testing.T) {
	ctx := context.Background()
	instance := instantiate(t)
	text := base64Text(100 << 10)
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	sized := encoder.EncodeAll(append([]byte("devl"), text...), nil)
	// A stream flushed before its end does not know its size.
	var streamed bytes.Buffer
	encoder.Reset(&streamed)
	encoder.Write([]byte("devl"))
	encoder.Flush()
	encoder.Write(text)
	encoder.Close()
	split := encoder.EncodeAll(append([]byte("devl"), text[:1000]...), nil)
	split = encoder.EncodeAll(text[1000:], split)
	for name, frame := range map[string][]byte{"sized": sized, "streamed": streamed.Bytes(), "split": split} {
		var header zstd.Header
		if err := header.Decode(frame); err != nil || header.HasFCS != (name != "streamed") {
			t.Fatalf("%s: frame header %+v (%v)", name, header, err)
		}
		input, _, err := stepDelivery(ctx, instance, append([]byte("zstd"), frame...), completed([]byte("1")))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !bytes.Equal(input, append([]byte("devl"), text...)) {
			t.Fatalf("%s: the step's input is %.40q", name, input)
		}
	}
}

// A zstd input that opens to more than the core's 100 MB is refused.
func TestZstdDecompressTooLarge(t *testing.T) {
	ctx := context.Background()
	instance := instantiate(t)
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	frame := encoder.EncodeAll(append([]byte("devl"), make([]byte, 100_000_000)...), nil)
	input, _, err := stepDelivery(ctx, instance, append([]byte("zstd"), frame...), completed([]byte("1")))
	if err == nil && input != nil {
		t.Fatalf("the step started with %d bytes of input", len(input))
	}
}

// stepResult runs a step delivery with input that completes with output,
// and returns the result its step_completed records.
func stepResult(t *testing.T, ctx context.Context, instance *core.Instance, input, output []byte) protocol.Payload {
	t.Helper()
	_, event, err := stepDelivery(ctx, instance, input, completed(output))
	if err != nil {
		t.Fatal(err)
	}
	var data protocol.StepResultData
	if err := protocol.Unmarshal(event.Data, &data); err != nil {
		t.Fatal(err)
	}
	return data.Result
}

// completed is a step outcome that returns the devalue text output.
func completed(output []byte) map[string]any {
	return map[string]any{"type": "completed", "output": append([]byte("devl"), output...)}
}

// base64Text returns n bytes of devalue text: a string of base64 of
// random bytes.
func base64Text(n int) []byte {
	random := make([]byte, n)
	rand.NewChaCha8([32]byte{}).Read(random)
	encoded := base64.StdEncoding.EncodeToString(random)
	return []byte(`"` + encoded[:n-2] + `"`)
}
