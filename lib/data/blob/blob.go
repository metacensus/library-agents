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

// Tools is the data toolset over g's Read and Write scopes, fetch and deposit
// each offered only where it holds one.
func (p provider) Tools(g []grant.Access) []agent.Toolset {
	read, write := scopes(g, grant.Read), scopes(g, grant.Write)
	if len(read) == 0 && len(write) == 0 {
		return nil
	}
	return []agent.Toolset{agent.DataWithin(p.queue, read, write)}
}

// Stage resolves a's reference to a key, refuses one outside g's scopes, and
// fetches it to a.Path through a URL the key-holder grants within them.
func (p provider) Stage(ctx workflow.Context, sb *sandboxv1.Handle, g []grant.Access, a data.Asset) (data.Placed, error) {
	object, err := sandboxv1.Resolve(ctx, &sandboxv1.ResolveInput{Ref: a.Ref}, sandboxv1.NewResolveActivityOptions().WithTaskQueue(p.queue))
	if err != nil {
		return data.Placed{}, err
	}
	read := scopes(g, grant.Read)
	if !slices.ContainsFunc(read, func(s string) bool { return s3grant.Match(s, object.GetKey()) }) {
		return data.Placed{}, temporal.NewNonRetryableApplicationError(fmt.Sprintf("key %q is outside its set's scope", object.GetKey()), "CODE_PERMISSION_DENIED", nil)
	}
	in := &sandboxv1.GrantInput{Key: object.GetKey(), Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ, Scopes: read}
	granted, err := sandboxv1.Grant(ctx, in, sandboxv1.NewGrantActivityOptions().WithTaskQueue(p.queue))
	if err != nil {
		return data.Placed{}, err
	}
	if !granted.GetScoped() {
		// A key-holder built before scopes rode the call grants any key.
		return data.Placed{}, temporal.NewNonRetryableApplicationError("the granting worker did not check the grant's scope", "CODE_FAILED_PRECONDITION", nil)
	}
	fetch := &sandboxv1.FetchInput{Url: granted.GetUrl(), Path: a.Path, Sha256: object.GetSha256(), Size: object.GetSize()}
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
