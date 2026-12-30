package agent

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Data offers fetch and deposit through the resolver served on queue; empty is the Operant's own queue.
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

const dataName = "data"

// data is a data toolset's calls; scoped is DataWithin's, and read and write
// the scopes each of its Grants carries.
type data struct {
	queue       string
	scoped      bool
	read, write []string
}

func (d data) toolset() Toolset {
	return load(dataName, map[string]binding{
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
		return nil, resolverRefusal(err)
	}
	var r *sandboxv1.FetchResult
	err = d.transfer(ctx, object.GetKey(), sandboxv1.GrantAccess_GRANT_ACCESS_READ, d.read, func(url string) (err error) {
		in := &sandboxv1.FetchInput{Url: url, Path: p, Sha256: object.GetSha256(), Size: object.GetSize()}
		r, err = sandboxv1.Fetch(ctx, in, sandboxv1.NewFetchActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
		return err
	})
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
		return nil, resolverRefusal(err)
	}
	var r *sandboxv1.DepositResult
	err = d.transfer(ctx, placed.GetKey(), sandboxv1.GrantAccess_GRANT_ACCESS_WRITE, d.write, func(url string) (err error) {
		in := &sandboxv1.DepositInput{Path: p, Url: url, Key: placed.GetKey()}
		r, err = sandboxv1.Deposit(ctx, in, sandboxv1.NewDepositActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
		return err
	})
	if err != nil {
		return nil, err
	}
	return &agentv1.ToolOutput{Output: fmt.Sprintf("[deposited %s as %s, %d bytes, sha256 %s]", p, r.GetKey(), r.GetSize(), r.GetSha256())}, nil
}

// resolverRefusal is a failure of Resolve or Place, a timeout included, as the call's Refuse; any other error, a cancellation among them, passes as it is.
func resolverRefusal(err error) error {
	var app *temporal.ApplicationError
	var timeout *temporal.TimeoutError
	switch {
	case errors.As(err, &app) && app.NonRetryable():
		return err
	case errors.As(err, &app):
		return Refuse("%s", app.Message())
	case errors.As(err, &timeout):
		return Refuse("%s", timeout.Error())
	}
	return err
}

// urlExpired is the advice with which Fetch and Deposit refuse a URL the store no longer honors.
const urlExpired = "grant a new URL"

// transfer runs move with a URL for key at access. A move refused as its URL
// expired runs once more with a URL granted anew, through the same grant.
func (d data) transfer(ctx workflow.Context, key string, access sandboxv1.GrantAccess, scopes []string, move func(url string) error) error {
	for attempt := 0; ; attempt++ {
		url, err := d.grant(ctx, key, access, scopes)
		if err != nil {
			return err
		}
		if err = move(url); err == nil || attempt > 0 || !expired(err) {
			return err
		}
	}
}

// expired is whether err is a transfer's refusal of an expired URL.
func expired(err error) bool {
	var app *temporal.ApplicationError
	return errors.As(err, &app) && app.NonRetryable() && app.Type() == "CODE_FAILED_PRECONDITION" && strings.HasSuffix(app.Message(), urlExpired)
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

// inCwd is p against the persisted cwd, as Fetch and Deposit, which take no
// cwd, resolve it.
func inCwd(s *Session, p string) (string, error) {
	cwd, err := workingDirectory(s)
	if path.IsAbs(p) {
		return p, err
	}
	return path.Join(cwd, p), err
}
