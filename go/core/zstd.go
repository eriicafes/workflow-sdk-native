package core

import (
	"context"
	"errors"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// The module imports zstd from its host (crates/ffi/src/host_zstd.rs):
// wfn.zstd_compress and wfn.zstd_decompress. This host's is
// klauspost/compress's, at level 3 with the literals of blocks without
// matches entropy coded and no checksum, so payloads are stored about the
// size the Workflow SDK stores them.
const (
	// zstdUnavailable answers that the host cannot compress, which it
	// always can.
	zstdUnavailable = -1
	// zstdInvalid answers that frames are not valid zstd.
	zstdInvalid = -2
	// zstdTooLarge answers that frames open to more than the core's
	// maximum.
	zstdTooLarge = -3
)

// decompressedMax is the most bytes the core lets a compressed layer open
// to (DECOMPRESSED_MAX_BYTES).
const decompressedMax = 100_000_000

// zstdWindow is the window of libzstd's level 3, whose matches the
// encoder looks for.
const zstdWindow = 2 << 20

var (
	// zstdEncoder compresses for every instance, one payload at a time.
	// It is made, and its encoder allocated, when the package loads, so a
	// testing/synctest bubble never owns its channel.
	zstdEncoder = newZstdEncoder()
	// zstdDecoder decompresses for every instance; it is made when the
	// package loads for the same reason.
	zstdDecoder, _ = zstd.NewReader(nil,
		zstd.WithDecoderConcurrency(0),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxMemory(decompressedMax),
	)
	// zstdScratch holds the encoder's output until it is copied into the
	// module, guarded by zstdMu.
	zstdScratch []byte
	zstdMu      sync.Mutex
)

func newZstdEncoder() *zstd.Encoder {
	encoder, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(3)),
		zstd.WithAllLitEntropyCompression(true),
		zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(1),
		zstd.WithLowerEncoderMem(true),
		zstd.WithWindowSize(zstdWindow),
	)
	if err != nil {
		panic(err)
	}
	encoder.EncodeAll(nil, nil)
	return encoder
}

// instantiateZstd instantiates the wfn host module in runtime.
func instantiateZstd(ctx context.Context, runtime wazero.Runtime) error {
	i32 := api.ValueTypeI32
	_, err := runtime.NewHostModuleBuilder("wfn").
		NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(zstdCompress), []api.ValueType{i32, i32, i32}, []api.ValueType{i32}).
		Export("zstd_compress").
		NewFunctionBuilder().
		WithGoModuleFunction(api.GoModuleFunc(zstdDecompress), []api.ValueType{i32, i32, i32, i32}, []api.ValueType{i32}).
		Export("zstd_decompress").
		Instantiate(ctx)
	return err
}

// zstdCompress compresses the data at stack[0], stack[1] bytes long, into
// memory it allocates in the module, storing its address at stack[2], and
// answers its length.
func zstdCompress(ctx context.Context, module api.Module, stack []uint64) {
	data, length, out := api.DecodeU32(stack[0]), api.DecodeU32(stack[1]), api.DecodeU32(stack[2])
	stack[0] = api.EncodeI32(zstdInvalid)
	view, ok := module.Memory().Read(data, length)
	if !ok {
		return
	}
	zstdMu.Lock()
	defer zstdMu.Unlock()
	zstdScratch = zstdEncoder.EncodeAll(view, zstdScratch[:0])
	if give(ctx, module, zstdScratch, out) {
		stack[0] = api.EncodeI32(int32(len(zstdScratch)))
	}
}

// zstdDecompress decompresses the frames at stack[0], stack[1] bytes long,
// of at most stack[2] bytes, into memory it allocates in the module,
// storing its address at stack[3], and answers their length.
func zstdDecompress(ctx context.Context, module api.Module, stack []uint64) {
	data, length, limit, out := api.DecodeU32(stack[0]), api.DecodeU32(stack[1]), api.DecodeU32(stack[2]), api.DecodeU32(stack[3])
	stack[0] = api.EncodeI32(zstdInvalid)
	view, ok := module.Memory().Read(data, length)
	if !ok {
		return
	}
	var header zstd.Header
	if header.Decode(view) == nil && header.HasFCS && header.FrameContentSize > uint64(limit) {
		stack[0] = api.EncodeI32(zstdTooLarge)
		return
	}
	// Frames that give their size are decompressed straight into the
	// module's memory. view stays readable when the allocation grows the
	// memory: wazero leaves the old bytes in place.
	var decoded []byte
	var err error
	if header.HasFCS && header.FrameContentSize > 0 {
		size := uint32(header.FrameContentSize)
		pointer, ok := alloc(ctx, module, size)
		if !ok {
			return
		}
		target, _ := module.Memory().Read(pointer, size)
		decoded, err = zstdDecoder.DecodeAll(view, target[:0])
		if err == nil && len(decoded) == int(size) && &decoded[0] == &target[0] {
			if module.Memory().WriteUint32Le(out, pointer) {
				stack[0] = api.EncodeI32(int32(size))
			}
			return
		}
		dealloc(ctx, module, pointer, size)
	} else {
		decoded, err = zstdDecoder.DecodeAll(view, nil)
	}
	switch {
	case errors.Is(err, zstd.ErrDecoderSizeExceeded) || len(decoded) > int(limit):
		stack[0] = api.EncodeI32(zstdTooLarge)
	case err != nil:
	case give(ctx, module, decoded, out):
		stack[0] = api.EncodeI32(int32(len(decoded)))
	}
}

// give copies data into memory it allocates in the module and stores its
// address at out. It reports whether it could.
func give(ctx context.Context, module api.Module, data []byte, out uint32) bool {
	if len(data) == 0 {
		return true
	}
	pointer, ok := alloc(ctx, module, uint32(len(data)))
	if !ok {
		return false
	}
	return module.Memory().Write(pointer, data) && module.Memory().WriteUint32Le(out, pointer)
}

// alloc allocates size bytes in the module with wfs_alloc.
func alloc(ctx context.Context, module api.Module, size uint32) (uint32, bool) {
	stack := []uint64{uint64(size)}
	if err := module.ExportedFunction("wfs_alloc").CallWithStack(ctx, stack); err != nil {
		return 0, false
	}
	return uint32(stack[0]), stack[0] != 0
}

// dealloc frees size bytes alloc allocated.
func dealloc(ctx context.Context, module api.Module, pointer, size uint32) {
	_, _ = module.ExportedFunction("wfs_free").Call(ctx, uint64(pointer), uint64(size))
}
