// Package core runs the Workflow SDK native core's WebAssembly module on
// wazero. A session is one delivery: the host starts it with a
// DeliveryStart and answers what it asks for next, in the CBOR of the
// protocol package. A rules session is one World rules decision: a World
// starts it with a RulesStart and answers the reads it asks for.
//
// New loads the embedded module, and Load loads another build. Both cache
// the compiled module on disk (Load). The module compresses payloads with
// the zstd it imports, which this package answers with
// klauspost/compress.
package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// Core is the core's module, compiled once. Each Instance of it runs one
// delivery at a time.
type Core struct {
	runtime  wazero.Runtime
	compiled wazero.CompiledModule
	cache    wazero.CompilationCache
}

// An Option configures how Load and New compile the module.
type Option func(*options)

type options struct {
	cacheDir string
	noCache  bool
}

// WithCacheDir caches the compiled module in dir, in place of the default
// directory.
func WithCacheDir(dir string) Option {
	return func(o *options) { o.cacheDir, o.noCache = dir, false }
}

// WithoutCache compiles the module on every Load, caching nothing.
func WithoutCache() Option {
	return func(o *options) { o.noCache = true }
}

// Load compiles the core's module.
//
// The compiled module is cached on disk, so a process compiles it only
// when no process has: by default in workflow-sdk-native/<module hash>
// under os.UserCacheDir, or in the directory WithCacheDir names.
// WithoutCache turns the cache off. Processes share a cache directory
// safely: each writes the compiled module to a temporary file and renames
// it into place. A directory Load can't write to is read from only when
// it holds compiled modules, so a read-only cache serves the module it
// holds and an empty one costs no failed write. When the directory can't
// be used, Load compiles without it.
func Load(ctx context.Context, module []byte, opts ...Option) (*Core, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if !o.noCache {
		if o.cacheDir == "" {
			o.cacheDir = defaultCacheDir(module)
		}
		if o.cacheDir != "" {
			if cache, err := wazero.NewCompilationCacheWithDir(o.cacheDir); err == nil {
				if cacheUsable(o.cacheDir) {
					if core, err := compile(ctx, module, cache); err == nil {
						return core, nil
					}
				}
				cache.Close(ctx)
			}
		}
	}
	return compile(ctx, module, nil)
}

// cacheUsable reports whether Load compiles with the cache in dir: when
// it can create a file in dir, or when dir holds a compiled module for
// this platform. wazero writes a module it compiles to the cache and
// fails the compile when the write fails, so a directory it can't write to
// is used only to read a module already there.
func cacheUsable(dir string) bool {
	if file, err := os.CreateTemp(dir, ".probe-*"); err == nil {
		file.Close()
		os.Remove(file.Name())
		return true
	}
	platforms, _ := filepath.Glob(filepath.Join(dir, "wazero-*-"+goruntime.GOARCH+"-"+goruntime.GOOS))
	for _, platform := range platforms {
		entries, _ := os.ReadDir(platform)
		for _, entry := range entries {
			if entry.Type().IsRegular() && filepath.Ext(entry.Name()) != ".tmp" {
				return true
			}
		}
	}
	return false
}

// compile compiles module in a new runtime, with cache when it isn't nil.
func compile(ctx context.Context, module []byte, cache wazero.CompilationCache) (*Core, error) {
	config := wazero.NewRuntimeConfig()
	if cache != nil {
		config = config.WithCompilationCache(cache)
	}
	runtime := wazero.NewRuntimeWithConfig(ctx, config)
	if err := instantiateZstd(ctx, runtime); err != nil {
		runtime.Close(ctx)
		return nil, fmt.Errorf("instantiate the core's zstd: %w", err)
	}
	compiled, err := runtime.CompileModule(ctx, module)
	if err != nil {
		runtime.Close(ctx)
		return nil, fmt.Errorf("compile the core: %w", err)
	}
	return &Core{runtime: runtime, compiled: compiled, cache: cache}, nil
}

// defaultCacheDir returns workflow-sdk-native/<module hash> under the
// user's cache directory, or "" when there is none.
func defaultCacheDir(module []byte) string {
	dir, err := os.UserCacheDir()
	if err != nil {
		return ""
	}
	hash := sha256.Sum256(module)
	return filepath.Join(dir, "workflow-sdk-native", hex.EncodeToString(hash[:8]))
}

// Close releases the core and every instance of it.
func (c *Core) Close(ctx context.Context) error {
	err := c.runtime.Close(ctx)
	if c.cache != nil {
		err = errors.Join(err, c.cache.Close(ctx))
	}
	return err
}

// Instance is an instance of the core's module. It is not safe for
// concurrent use.
type Instance struct {
	module api.Module
	memory api.Memory
	fns    struct {
		version, new, start, send, command, stepCommand, next, output, outputLen, free, alloc, dealloc api.Function
		rulesNew, rulesStart, rulesSend, rulesOutput, rulesOutputLen, rulesFree                        api.Function
	}
	// input is a buffer in the module's memory that inputs are written to,
	// grown as needed.
	input    uint32
	inputCap uint32
	stack    []uint64
}

// Instantiate returns a new instance of the core.
func (c *Core) Instantiate(ctx context.Context) (*Instance, error) {
	module, err := c.runtime.InstantiateModule(ctx, c.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, fmt.Errorf("instantiate the core: %w", err)
	}
	instance := &Instance{module: module, memory: module.Memory(), stack: make([]uint64, 3)}
	for name, fn := range map[string]*api.Function{
		"wfn_protocol_version":      &instance.fns.version,
		"wfn_delivery_new":          &instance.fns.new,
		"wfn_delivery_start":        &instance.fns.start,
		"wfn_delivery_send":         &instance.fns.send,
		"wfn_delivery_command":      &instance.fns.command,
		"wfn_delivery_step_command": &instance.fns.stepCommand,
		"wfn_delivery_next":         &instance.fns.next,
		"wfn_delivery_output":       &instance.fns.output,
		"wfn_delivery_output_len":   &instance.fns.outputLen,
		"wfn_delivery_free":         &instance.fns.free,
		"wfn_rules_new":             &instance.fns.rulesNew,
		"wfn_rules_start":           &instance.fns.rulesStart,
		"wfn_rules_send":            &instance.fns.rulesSend,
		"wfn_rules_output":          &instance.fns.rulesOutput,
		"wfn_rules_output_len":      &instance.fns.rulesOutputLen,
		"wfn_rules_free":            &instance.fns.rulesFree,
		"wfn_alloc":                 &instance.fns.alloc,
		"wfn_free":                  &instance.fns.dealloc,
	} {
		if *fn = module.ExportedFunction(name); *fn == nil {
			module.Close(ctx)
			return nil, fmt.Errorf("the core does not export %s", name)
		}
	}
	return instance, nil
}

// ProtocolVersion returns the worker protocol version the module speaks.
func (i *Instance) ProtocolVersion(ctx context.Context) (uint32, error) {
	if err := i.fns.version.CallWithStack(ctx, i.stack); err != nil {
		return 0, err
	}
	return uint32(i.stack[0]), nil
}

// Start starts a delivery from an encoded DeliveryStart and returns the
// encoded first Next. Free the session when the delivery is over.
func (i *Instance) Start(ctx context.Context, start []byte) (*Session, []byte, error) {
	i.stack[0] = 0
	if err := i.fns.new.CallWithStack(ctx, i.stack); err != nil {
		return nil, nil, err
	}
	session := &Session{instance: i, handle: uint32(i.stack[0])}
	if session.handle == 0 {
		return nil, nil, errors.New("the core refused the session's format")
	}
	next, err := session.call(ctx, i.fns.start, start)
	if err != nil {
		session.Free(ctx)
		return nil, nil, err
	}
	return session, next, nil
}

// StartRules starts a World rules decision from an encoded RulesStart and
// returns the encoded first RulesNext. Free the session when the decision
// is done.
func (i *Instance) StartRules(ctx context.Context, start []byte) (*RulesSession, []byte, error) {
	i.stack[0] = 0
	if err := i.fns.rulesNew.CallWithStack(ctx, i.stack); err != nil {
		return nil, nil, err
	}
	session := &RulesSession{instance: i, handle: uint32(i.stack[0])}
	if session.handle == 0 {
		return nil, nil, errors.New("the core refused the session's format")
	}
	next, err := session.call(ctx, i.fns.rulesStart, start)
	if err != nil {
		session.Free(ctx)
		return nil, nil, err
	}
	return session, next, nil
}

// MemorySize returns the size of the instance's memory in bytes. The
// memory grows to hold what the core holds at once and never shrinks: the
// core's allocator reuses memory freed in it, but WebAssembly memory can't
// be given back, so the size is the instance's high-water mark.
func (i *Instance) MemorySize() uint32 {
	return i.memory.Size()
}

// Close releases the instance.
func (i *Instance) Close(ctx context.Context) error {
	return i.module.Close(ctx)
}

// reserve grows the input buffer to hold size bytes.
func (i *Instance) reserve(ctx context.Context, size uint32) error {
	if size <= i.inputCap {
		return nil
	}
	if i.input != 0 {
		i.stack[0], i.stack[1] = uint64(i.input), uint64(i.inputCap)
		if err := i.fns.dealloc.CallWithStack(ctx, i.stack); err != nil {
			return err
		}
		i.input, i.inputCap = 0, 0
	}
	capacity := max(size, 4096)
	i.stack[0] = uint64(capacity)
	if err := i.fns.alloc.CallWithStack(ctx, i.stack); err != nil {
		return err
	}
	i.input, i.inputCap = uint32(i.stack[0]), capacity
	return nil
}

// Session is one delivery in an instance.
type Session struct {
	instance *Instance
	handle   uint32
}

// Send answers the machine with an encoded HostMessage and returns the
// encoded Next.
func (s *Session) Send(ctx context.Context, message []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.send, message)
}

// Command answers a Command the workflow sent while an Activate is
// outstanding, and returns the encoded CommandReply.
func (s *Session) Command(ctx context.Context, command []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.command, command)
}

// StepCommand answers a StepCommand a running step sent, and returns the
// encoded CommandReply.
func (s *Session) StepCommand(ctx context.Context, command []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.stepCommand, command)
}

// Free frees the session.
func (s *Session) Free(ctx context.Context) error {
	s.instance.stack[0] = uint64(s.handle)
	return s.instance.fns.free.CallWithStack(ctx, s.instance.stack)
}

// call writes input to the instance's input buffer, calls fn with the
// session, and returns a copy of the output.
func (s *Session) call(ctx context.Context, fn api.Function, input []byte) ([]byte, error) {
	i := s.instance
	return i.call(ctx, s.handle, fn, i.fns.output, i.fns.outputLen, input)
}

// RulesSession is one World rules decision in an instance.
type RulesSession struct {
	instance *Instance
	handle   uint32
}

// Send answers the machine's reads with an encoded RulesAnswer and returns
// the encoded RulesNext.
func (s *RulesSession) Send(ctx context.Context, answer []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.rulesSend, answer)
}

// Free frees the session.
func (s *RulesSession) Free(ctx context.Context) error {
	s.instance.stack[0] = uint64(s.handle)
	return s.instance.fns.rulesFree.CallWithStack(ctx, s.instance.stack)
}

func (s *RulesSession) call(ctx context.Context, fn api.Function, input []byte) ([]byte, error) {
	i := s.instance
	return i.call(ctx, s.handle, fn, i.fns.rulesOutput, i.fns.rulesOutputLen, input)
}

// call writes input to the instance's input buffer, calls fn with a
// session's handle, and returns a copy of the session's output.
func (i *Instance) call(ctx context.Context, handle uint32, fn, outputFn, outputLenFn api.Function, input []byte) ([]byte, error) {
	if err := i.reserve(ctx, uint32(len(input))); err != nil {
		return nil, err
	}
	if !i.memory.Write(i.input, input) {
		return nil, errors.New("write input out of range")
	}
	i.stack[0], i.stack[1], i.stack[2] = uint64(handle), uint64(i.input), uint64(len(input))
	if err := fn.CallWithStack(ctx, i.stack); err != nil {
		return nil, err
	}
	status := int32(uint32(i.stack[0]))
	output, err := i.output(ctx, handle, outputFn, outputLenFn)
	if err != nil {
		return nil, err
	}
	if status != 0 {
		return nil, &StatusError{Status: status, Message: string(output)}
	}
	return output, nil
}

// output returns a copy of a session's output.
func (i *Instance) output(ctx context.Context, handle uint32, outputFn, outputLenFn api.Function) ([]byte, error) {
	i.stack[0] = uint64(handle)
	if err := outputFn.CallWithStack(ctx, i.stack); err != nil {
		return nil, err
	}
	pointer := uint32(i.stack[0])
	i.stack[0] = uint64(handle)
	if err := outputLenFn.CallWithStack(ctx, i.stack); err != nil {
		return nil, err
	}
	length := uint32(i.stack[0])
	view, ok := i.memory.Read(pointer, length)
	if !ok {
		return nil, errors.New("read output out of range")
	}
	return append([]byte(nil), view...), nil
}

// StatusError is a call the core refused, with its status and message.
type StatusError struct {
	Status  int32
	Message string
}

// Error returns the status and message.
func (e *StatusError) Error() string {
	return fmt.Sprintf("core status %d: %s", e.Status, e.Message)
}
