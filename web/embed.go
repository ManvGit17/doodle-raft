// Package web holds the browser UI. The TypeScript source is in src/ and is
// bundled into dist/ by `make web`; dist/ is committed so `go build` works
// without Node installed.
package web

import "embed"

// Dist is the built UI.
//
//go:embed dist
var Dist embed.FS
