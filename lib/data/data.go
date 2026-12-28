// Package data is how what an Operant's grant reaches arrives in its run.
// A run finds a kind's provider in its Operant's Data, by Name, the
// Access.Kind it serves; a provider holds its transport and key, so no
// definition names a bucket, host or key. Place, the Operant's pick of files,
// is unrelated to sandbox.v1.Resolvers' Place RPC, which names a deposit's key.
package data

import (
	"go.temporal.io/sdk/workflow"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/grant"
)

// Asset is one file Place picks: from Ref, under its Set and Kind, to Path,
// relative to the working directory a new sandbox starts in.
type Asset struct{ Set, Kind, Ref, Path string }

// Provider is one kind's delivery. Each method reads only its kind's part of
// the grant: Tools its OnRequest Access, Stage the Placed Access of the
// asset's own set, and Admit its Placed and OnRequest Access, never Custody.
type Provider interface {
	// Tools offers what the Agent may call at the granted level; nil is none.
	Tools(g []grant.Access) []agent.Toolset
	// Stage places one asset inside the granted scope, through the provider's transport.
	// The Agent reads its refusal: the message of the first ApplicationError
	// in its error's chain, where that is non-retryable, of type
	// CODE_PERMISSION_DENIED, CODE_NOT_FOUND, CODE_INVALID_ARGUMENT or
	// CODE_FAILED_PRECONDITION, and holds no recorded scope and no URL. A
	// refusal names the asset's own call, never a set, kind or scope. Any
	// other error stays with operators.
	Stage(ctx workflow.Context, sb *sandboxv1.Handle, g []grant.Access, a Asset) (Placed, error)
	// Admit tells the provider's authority (its worker or proxy) what this run
	// may reach. It runs at every run's start, so it must be idempotent.
	Admit(ctx workflow.Context, run string, g []grant.Access) error
}

// Container is a Provider that says when one scope of its kind lies within
// another, in its kind's own grammar. It is optional. Contains runs inside a
// recorded SideEffect, so it reads its two arguments alone, with no I/O, clock
// or randomness. It must be sound: never true where inner reaches anything
// outer does not. False is always safe.
type Container interface {
	Contains(outer, inner string) bool
}

// Checker is a Provider that refuses a scope its kind's grammar cannot parse.
// It is optional. Register runs Check over each Access of its kind in Grants,
// so a malformed scope fails where its definition registers.
type Checker interface {
	Check(scope string) error
}

// Placed is where Stage put an asset: Path, absolute, in the sandbox.
type Placed struct{ Path string }

// Kind is one kind's provider, as an Operant holds it.
type Kind struct {
	// Name is the Access.Kind it serves.
	Name string
	// Needs is the sandbox toolset its Stage reaches the store through; "" needs none.
	Needs string
	Provider
}
