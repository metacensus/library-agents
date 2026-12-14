package operant

import (
	"go.uber.org/fx"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// Module is the operant worker: CallModel, on queue operant (twf/deploy),
// beside the Operants its application registers. It never shares a binary
// with sandbox orchestration; its only interface to sandboxes is the sandbox
// proto. anthropic is built in; an application adds a provider with
//
//	fx.Provide(fx.Annotate(newProvider, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`)))
var Module = fx.Module("operant-worker",
	fx.Provide(
		fx.Annotate(agent.NewAnthropic, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`)),
		fx.Annotate(agent.NewProviders, fx.As(new(agentv1.AgentsActivities))),
	),
	fx.Invoke(agent.RegisterActivities),
)
