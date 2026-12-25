package agent

import (
	"fmt"
	"path"

	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Data fetches and deposits files by reference
// (spec/sandbox/v1/data-toolset.md): queue is where the application's worker
// serves sandboxv1.Resolvers, its resolver, and sandboxv1.Grants; empty is
// the Operant's own queue.
func Data(queue string) Toolset {
	d := data{queue: queue}
	return load(dataName, map[string]binding{
		"fetch":   bind(d.fetch, "ref", "path"),
		"deposit": bind(d.deposit, "path"),
	})
}

const dataName = "data"

type data struct{ queue string }

func (d data) fetch(ctx workflow.Context, s *Session, args *sandboxv1.FetchArgs) (*agentv1.ToolOutput, error) {
	p, err := inCwd(s, args.GetPath())
	if err != nil {
		return nil, err
	}
	object, err := sandboxv1.Resolve(ctx, &sandboxv1.ResolveInput{Ref: args.GetRef()}, sandboxv1.NewResolveActivityOptions().WithTaskQueue(d.queue))
	if err != nil {
		return nil, err
	}
	url, err := d.grant(ctx, object.GetKey(), sandboxv1.GrantAccess_GRANT_ACCESS_READ)
	if err != nil {
		return nil, err
	}
	in := &sandboxv1.FetchInput{Url: url, Path: p, Sha256: object.GetSha256(), Size: object.GetSize()}
	r, err := sandboxv1.Fetch(ctx, in, sandboxv1.NewFetchActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	if err != nil {
		return nil, err
	}
	return &agentv1.ToolOutput{Output: fmt.Sprintf("[fetched %s to %s, %d bytes]", args.GetRef(), r.GetPath(), object.GetSize())}, nil
}

func (d data) deposit(ctx workflow.Context, s *Session, args *sandboxv1.DepositArgs) (*agentv1.ToolOutput, error) {
	p, err := inCwd(s, args.GetPath())
	if err != nil {
		return nil, err
	}
	placed, err := sandboxv1.Place(ctx, &sandboxv1.PlaceInput{Path: p}, sandboxv1.NewPlaceActivityOptions().WithTaskQueue(d.queue))
	if err != nil {
		return nil, err
	}
	url, err := d.grant(ctx, placed.GetKey(), sandboxv1.GrantAccess_GRANT_ACCESS_WRITE)
	if err != nil {
		return nil, err
	}
	in := &sandboxv1.DepositInput{Path: p, Url: url, Key: placed.GetKey()}
	r, err := sandboxv1.Deposit(ctx, in, sandboxv1.NewDepositActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	if err != nil {
		return nil, err
	}
	return &agentv1.ToolOutput{Output: fmt.Sprintf("[deposited %s as %s, %d bytes, sha256 %s]", p, r.GetKey(), r.GetSize(), r.GetSha256())}, nil
}

func (d data) grant(ctx workflow.Context, key string, access sandboxv1.GrantAccess) (string, error) {
	r, err := sandboxv1.Grant(ctx, &sandboxv1.GrantInput{Key: key, Access: access}, sandboxv1.NewGrantActivityOptions().WithTaskQueue(d.queue))
	return r.GetUrl(), err
}

// inCwd is p against the persisted cwd, as Fetch and Deposit, which take no
// cwd, resolve it.
func inCwd(s *Session, p string) (string, error) {
	cwd, err := workingDirectory(s)
	if path.IsAbs(p) {
		return p, err
	}
	return path.Join(cwd, p), err
}
