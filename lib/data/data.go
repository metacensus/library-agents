// Package data is how what an Operant's grant reaches arrives in its run.
package data

// Asset is one file Place picks: from Ref, under its Set and Kind, to Path in the sandbox.
type Asset struct{ Set, Kind, Ref, Path string }
