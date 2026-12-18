package core

import (
	"context"
	"embed"
	"errors"
	"io/fs"
)

// ErrNotEmbedded is returned by Module and New in a checkout whose module
// has not been built: release versions embed it, and
// scripts/build-go-wasm.sh builds it into a checkout.
var ErrNotEmbedded = errors.New("core: no module is embedded; use a release version or run scripts/build-go-wasm.sh")

// New compiles the embedded module.
func New(ctx context.Context) (*Core, error) {
	module, err := Module()
	if err != nil {
		return nil, err
	}
	return Load(ctx, module)
}

// Module returns the embedded module.
func Module() ([]byte, error) {
	module, err := embedded.ReadFile("wasm/core.wasm")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotEmbedded
	}
	return module, err
}

// The module, in wasm/core.wasm. Git ignores it there outside release
// commits; wasm/.gitkeep keeps the directory, and the pattern, valid
// without it.
//
//go:embed all:wasm
var embedded embed.FS
