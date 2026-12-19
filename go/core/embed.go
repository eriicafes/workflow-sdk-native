package core

import (
	"context"
	"embed"
	"errors"
	"io/fs"
)

// The module, in wasm/core.wasm. wasm/.gitkeep keeps the directory, and
// the pattern, valid without it.
//
//go:embed all:wasm
var embedded embed.FS

// ErrNotEmbedded is returned by Module and New when no module is embedded.
var ErrNotEmbedded = errors.New("core: no module is embedded")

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
