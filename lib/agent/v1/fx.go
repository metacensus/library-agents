package agent

import (
	"context"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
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
	out, err := h.AgentsActivities.CallModel(ctx, in)
	record(activity.GetMetricsHandler(ctx), in, out, err)
	return out, err
}

// The metrics each CallModel adds, beside the activity's own tags, workflow_type
// among them, which names the calling Operant's role.
const (
	// ModelCallsMetric counts calls, tagged ModelTag, ProviderTag and OutcomeTag.
	ModelCallsMetric = "agent_model_calls_total"
	// ModelTokensMetric counts the tokens of the calls that answered, tagged ModelTag, ProviderTag and KindTag.
	ModelTokensMetric = "agent_model_tokens_total"

	ModelTag    = "model"
	ProviderTag = "provider"
	OutcomeTag  = "outcome"
	KindTag     = "kind"

	OutcomeSuccess = "success"
	OutcomeFailure = "failure"
)

func record(h client.MetricsHandler, in *pb.CallModelInput, out *pb.CallModelOutput, err error) {
	h = h.WithTags(map[string]string{ModelTag: in.GetModel(), ProviderTag: in.GetProvider()})
	outcome := OutcomeSuccess
	if err != nil {
		outcome = OutcomeFailure
	}
	h.WithTags(map[string]string{OutcomeTag: outcome}).Counter(ModelCallsMetric).Inc(1)
	if err != nil {
		return
	}
	u := out.GetUsage()
	for kind, n := range map[string]uint64{"input": u.GetInputTokens(), "cache_creation": u.GetCacheCreationInputTokens(), "cache_read": u.GetCacheReadInputTokens(), "output": u.GetOutputTokens()} {
		h.WithTags(map[string]string{KindTag: kind}).Counter(ModelTokensMetric).Inc(int64(n)) //nolint:gosec // a call's tokens stay far below MaxInt64
	}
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
