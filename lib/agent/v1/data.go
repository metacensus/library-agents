package agent

import (
	"fmt"
	"path"
	"slices"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// Data offers fetch and deposit through the resolver served on queue; empty is the Operant's own queue.
// An Agent offers one data toolset: a second repeats fetch and deposit.
func Data(queue string) Toolset {
	return data{queue: queue}.toolset()
}

// DataWithin is Data, its Grant calls carrying the run's scopes: fetch where
// read holds one, deposit where write does, each refused outside them by the
// key-holder; neither scope reaches the Agent.
func DataWithin(queue string, read, write []string) Toolset {
	set := data{queue: queue, scoped: true, read: read, write: write}.toolset()
	var names []string
	if len(read) > 0 {
		names = append(names, "fetch")
	}
	if len(write) > 0 {
		names = append(names, "deposit")
	}
	set.Tools = pick(set, names...)
	return set
}

// data is a data toolset's calls; scoped is DataWithin's, and read and write
// the scopes each of its Grants carries.
type data struct {
	queue       string
	scoped      bool
	read, write []string
}

func (d data) toolset() Toolset {
	return load("data", map[string]binding{
		"fetch":   bind(d.fetch, "ref", "path"),
		"deposit": bind(d.deposit, "path"),
	})
}

func (d data) fetch(ctx workflow.Context, s *Session, args *sandboxv1.FetchArgs) (*agentv1.ToolOutput, error) {
	p, err := inCwd(s, args.GetPath())
	if err != nil {
		return nil, err
	}
	object, err := sandboxv1.Resolve(ctx, &sandboxv1.ResolveInput{Ref: args.GetRef()}, sandboxv1.NewResolveActivityOptions().WithTaskQueue(d.queue))
	if err != nil {
		return nil, d.refusal(ctx, "fetch", err)
	}
	r, err := transfer(ctx, d, object.GetKey(), sandboxv1.GrantAccess_GRANT_ACCESS_READ, d.read, func(url string) (*sandboxv1.FetchResult, error) {
		in := &sandboxv1.FetchInput{Url: url, Path: p, Sha256: object.GetSha256(), Size: object.GetSize()}
		return sandboxv1.Fetch(ctx, in, sandboxv1.NewFetchActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	})
	if err != nil {
		return nil, d.refusal(ctx, "fetch", err)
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
		return nil, d.refusal(ctx, "deposit", err)
	}
	r, err := transfer(ctx, d, placed.GetKey(), sandboxv1.GrantAccess_GRANT_ACCESS_WRITE, d.write, func(url string) (*sandboxv1.DepositResult, error) {
		in := &sandboxv1.DepositInput{Path: p, Url: url, Key: placed.GetKey()}
		return sandboxv1.Deposit(ctx, in, sandboxv1.NewDepositActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
	})
	if err != nil {
		return nil, d.refusal(ctx, "deposit", err)
	}
	return &agentv1.ToolOutput{Output: fmt.Sprintf("[deposited %s as %s, %d bytes, sha256 %s]", p, r.GetKey(), r.GetSize(), r.GetSha256())}, nil
}

// refusal is a failure of tool's Resolve, Place, Grant or transfer as the
// call's Refuse, a timeout included. The Agent reads the failure's message only
// where ProviderRefusal passes it, over the scopes d carries; any other failure
// refuses the call bare, and stays with operators in full, in the cause and in
// a Warn line. A cancellation passes as it is.
func (d data) refusal(ctx workflow.Context, tool string, err error) error {
	if temporal.IsCanceledError(err) || ctx.Err() != nil {
		return err
	}
	if why, ok := ProviderRefusal(err, slices.Concat(d.read, d.write)); ok {
		return temporal.NewNonRetryableApplicationError(why, "Refused", err)
	}
	workflow.GetLogger(ctx).Warn("a data tool's call was refused", "tool", tool, "error", err)
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf("the %s call was refused", tool), "Refused", err)
}

// transfer runs move with a URL for key at access, and once more with a URL
// granted anew where move was refused as its URL expired.
func transfer[R any](ctx workflow.Context, d data, key string, access sandboxv1.GrantAccess, scopes []string, move func(url string) (R, error)) (R, error) {
	for attempt := 0; ; attempt++ {
		url, err := d.grant(ctx, key, access, scopes)
		if err != nil {
			var zero R
			return zero, err
		}
		if r, err := move(url); err == nil || attempt > 0 || !handle.Expired(err) {
			return r, err
		}
	}
}

// grant is a URL for key at access: GrantWithin scopes where d is scoped, and
// unscoped where it is Data's.
func (d data) grant(ctx workflow.Context, key string, access sandboxv1.GrantAccess, scopes []string) (string, error) {
	if d.scoped {
		return GrantWithin(ctx, d.queue, key, access, scopes)
	}
	return grantURL(ctx, d.queue, key, access, nil)
}

// GrantWithin is a URL for key at access, granted by Grant on queue within
// scopes. It refuses an empty scope list before any Grant, so it never mints
// a key unchecked, and refuses a result the key-holder did not mark scoped, so a
// key-holder that ignores scopes fails closed.
func GrantWithin(ctx workflow.Context, queue, key string, access sandboxv1.GrantAccess, scopes []string) (string, error) {
	if len(scopes) == 0 {
		return "", temporal.NewNonRetryableApplicationError("a scoped grant carries no scope", "CODE_INVALID_ARGUMENT", nil)
	}
	return grantURL(ctx, queue, key, access, scopes)
}

// grantURL is GrantWithin where scopes may be none, as Data's are.
func grantURL(ctx workflow.Context, queue, key string, access sandboxv1.GrantAccess, scopes []string) (string, error) {
	r, err := sandboxv1.Grant(ctx, &sandboxv1.GrantInput{Key: key, Access: access, Scopes: scopes}, sandboxv1.NewGrantActivityOptions().WithTaskQueue(queue))
	if err != nil {
		return "", err
	}
	if len(scopes) > 0 && !r.GetScoped() {
		return "", temporal.NewNonRetryableApplicationError("the granting worker did not check the grant's scope", "CODE_FAILED_PRECONDITION", nil)
	}
	return r.GetUrl(), nil
}

// inCwd is p joined to the persisted cwd, as Fetch and Deposit, which take no
// cwd, resolve it; an error leaves it empty.
func inCwd(s *Session, p string) (string, error) {
	cwd, err := workingDirectory(s)
	if err != nil {
		return "", err
	}
	if path.IsAbs(p) {
		return p, nil
	}
	return path.Join(cwd, p), nil
}
