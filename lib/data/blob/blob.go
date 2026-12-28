// Package blob is the provider of objects in a store: the application's
// resolver maps a reference to a key, and its key-holder, grant.S3 under
// Grants, mints a URL for a key within the scopes each call carries
// (spec/sandbox/v1/data-toolset.md). A blob Scope is a pattern over keys.
package blob

import (
	"fmt"
	"slices"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
	s3grant "github.com/metacensus/library-agents/lib/sandbox/v1/grant"
)

// Name is the Access.Kind the blob provider serves.
const Name = "blob"

// Kind is the blob provider, its resolver and key-holder served on queue,
// beside Grants, as agent.Data(queue) names them; empty is the Operant's own
// queue. Its Stage reaches the store through the sandbox's data toolset.
func Kind(queue string) data.Kind {
	return data.Kind{Name: Name, Needs: "data", Provider: provider{queue: queue}}
}

type provider struct{ queue string }

// provider says when one key pattern lies within another, so a narrowing reshapes a blob Access.
var _ data.Container = provider{}

// provider refuses a malformed key pattern, so Register does.
var _ data.Checker = provider{}

// Tools is agent.DataWithin over g's Read and Write scopes.
func (p provider) Tools(g []grant.Access) []agent.Toolset {
	read, write := scopes(g, grant.Read), scopes(g, grant.Write)
	if len(read) == 0 && len(write) == 0 {
		return nil
	}
	return []agent.Toolset{agent.DataWithin(p.queue, read, write)}
}

// Stage fetches a's object to a.Path, its key checked against g's Read scopes first.
func (p provider) Stage(ctx workflow.Context, sb *sandboxv1.Handle, g []grant.Access, a data.Asset) (data.Placed, error) {
	object, err := sandboxv1.Resolve(ctx, &sandboxv1.ResolveInput{Ref: a.Ref}, sandboxv1.NewResolveActivityOptions().WithTaskQueue(p.queue))
	if err != nil {
		return data.Placed{}, err
	}
	read := scopes(g, grant.Read)
	if !slices.ContainsFunc(read, func(s string) bool { return s3grant.Match(s, object.GetKey()) }) {
		return data.Placed{}, temporal.NewNonRetryableApplicationError(fmt.Sprintf("key %q is outside its set's scope", object.GetKey()), "CODE_PERMISSION_DENIED", nil)
	}
	url, err := agent.GrantWithin(ctx, p.queue, object.GetKey(), sandboxv1.GrantAccess_GRANT_ACCESS_READ, read)
	if err != nil {
		return data.Placed{}, err
	}
	fetch := &sandboxv1.FetchInput{Url: url, Path: a.Path, Sha256: object.GetSha256(), Size: object.GetSize()}
	r, err := sandboxv1.Fetch(ctx, fetch, sandboxv1.NewFetchActivityOptions().WithTaskQueue(sb.GetTaskQueue()))
	if err != nil {
		return data.Placed{}, err
	}
	return data.Placed{Path: r.GetPath()}, nil
}

// Admit admits nothing: the scope rides each Grant call.
func (provider) Admit(workflow.Context, string, []grant.Access) error { return nil }

// Contains holds where every key inner matches, outer matches, as
// s3grant.Contains does.
func (provider) Contains(outer, inner string) bool { return s3grant.Contains(outer, inner) }

// Check refuses a scope s3grant cannot parse, which would match no key.
func (provider) Check(scope string) error {
	if !s3grant.Valid(scope) {
		return fmt.Errorf("scope %q is no key pattern", scope)
	}
	return nil
}

// scopes is the Scope of each of g's Access at level, in g's order.
func scopes(g []grant.Access, level grant.Level) []string {
	var of []string
	for _, a := range g {
		if a.Level == level {
			of = append(of, a.Scope)
		}
	}
	return of
}
