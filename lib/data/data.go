// Package data is how what an Operant's grant reaches arrives in its run.
// A run finds a kind's provider in its Operant's Data, by Name, the
// Access.Kind it serves; a provider holds its transport and key, so no
// definition names a bucket, host or key. Stage and Admit are workflow code,
// held to its rules as Prepare is: what they emit is recorded in the run's
// history and replayed, so a provider versions any change to it with its own
// workflow.GetVersion. Place, the Operant's pick of files, is unrelated to
// sandbox.v1.Resolvers' Place RPC, which names a deposit's key.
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
// asset's own set, and Admit all of it, so no Custody Access becomes a tool.
type Provider interface {
	// Tools offers what the Agent may call at the granted level; nil is none.
	Tools(g []grant.Access) []agent.Toolset
	// Stage places one asset inside the granted scope, through the provider's transport.
	Stage(ctx workflow.Context, sb *sandboxv1.Handle, g []grant.Access, a Asset) (Placed, error)
	// Admit tells the provider's authority (its worker or proxy) what this run
	// may reach, at each run's start, so again after continue-as-new; it
	// returns nil, emitting nothing, where scope rides each call.
	Admit(ctx workflow.Context, run string, g []grant.Access) error
}

// Placed is where Stage put an asset: Path, absolute, in the sandbox.
type Placed struct{ Path string }

// Kind is one kind's provider, as an Operant holds it.
type Kind struct {
	// Name is the Access.Kind it serves.
	Name string
	// Needs is the sandbox toolset its Stage reaches the store through, which a
	// run that stages the kind asks its lease for, and which no Def beside the
	// kind may offer itself; "" needs none.
	Needs string
	Provider
}
