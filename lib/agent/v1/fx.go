package agent

import (
	"go.temporal.io/sdk/worker"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

func RegisterActivities(w worker.Worker, activities pb.AgentsActivities) {
	pb.RegisterAgentsActivities(w, activities)
}
