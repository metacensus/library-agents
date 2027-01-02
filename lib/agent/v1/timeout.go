package agent

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// maxCallTimeout is the longest a call may be bounded at, and the bound of each
// provider's client, so a route's timeout past callTimeout is never cut by it.
// A route's timeout above it is this.
const maxCallTimeout = time.Hour

// attemptBound is what bounds one attempt at req: the route's timeout where it sets
// one, at most maxCallTimeout, else def. A bound past callTimeout is served by
// a streaming request.
func attemptBound(req *pb.CallModelInput, def time.Duration) time.Duration {
	if t := req.GetTimeout(); t.IsValid() && t.AsDuration() > 0 {
		return min(t.AsDuration(), maxCallTimeout)
	}
	return def
}

// beatInActivity heartbeats the activity ctx belongs to, and does nothing
// beside one.
func beatInActivity(ctx context.Context) {
	if activity.IsActivity(ctx) {
		activity.RecordHeartbeat(ctx)
	}
}
