// Package charts ships the sandbox types' Helm charts with the worker that renders them.
package charts

import "embed"

//go:embed all:sandbox all:microvm all:sealed
var FS embed.FS
