package agent

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// RegisterActivities registers activities over t, heartbeating for each call
// while it reads, its provider works and it writes, so no provider does.
func RegisterActivities(w worker.Worker, activities pb.AgentsActivities, t *transcript.Transcript) {
	pb.RegisterAgentsActivities(w, heartbeating{Transcribed(activities, t)})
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
