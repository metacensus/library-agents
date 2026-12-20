package agent

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// RegisterActivities registers activities, heartbeating for each call while
// its provider works, so no provider does.
func RegisterActivities(w worker.Worker, activities pb.AgentsActivities) {
	pb.RegisterAgentsActivities(w, heartbeating{activities})
}

type heartbeating struct{ pb.AgentsActivities }

func (h heartbeating) CallModel(ctx context.Context, in *pb.CallModelInput) (*pb.CallModelOutput, error) {
	// A call scheduled by a worker older than the timeout has none.
	if timeout := activity.GetInfo(ctx).HeartbeatTimeout; timeout > 0 {
		beating, stop := context.WithCancel(ctx)
		defer stop()
		go beat(beating, timeout/3)
	}
	return h.AgentsActivities.CallModel(ctx, in)
}

// beat heartbeats until ctx ends. A heartbeat the server answers with the
// activity's cancellation cancels the call's context, and so its request.
func beat(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			activity.RecordHeartbeat(ctx)
		}
	}
}
