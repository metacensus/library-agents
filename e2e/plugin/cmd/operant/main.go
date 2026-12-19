// The end-to-end tests run this worker in a process of its own: the library's
// go.mod cannot require this module without breaking the library's consumers.
package main

import (
	"context"
	"encoding/json"
	"strings"

	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"

	"example.com/plugin"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/workers"
	operantworker "github.com/metacensus/library-agents/lib/workers/operant"
)

const provider = "scripted"

func main() {
	fx.New(workers.Module, operantworker.Module,
		fx.Supply(fx.Annotate(scripted{}, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
		fx.Invoke(register),
	).Run()
}

// register offers one Def on a sandbox type that serves the toolset and on one
// that does not, each Operant named for its type.
func register(w worker.WorkflowRegistry) {
	for _, typ := range []string{"plugin", "container"} {
		operant.Register(w, operant.Operant[*agentv1.Task, *agentv1.Instructions]{
			Name: typ,
			Agent: agent.Def{
				Provider: provider,
				Model:    "claude-test",
				Sandbox:  typ,
				Tools:    []agent.Toolset{agent.Command, plugin.Count},
				Prompt:   agent.Prompt{Fixed: "Use the count tool.", Charter: "{{.Scope}}"},
			},
			OneShot: true,
		})
	}
}

// scripted is the model: it counts each line of the Charter in a call of its
// own, then finishes with what every call printed.
type scripted struct{}

func (scripted) Name() string { return provider }

func (scripted) CallModel(_ context.Context, _ string, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	var texts, printed []string
	for _, m := range in.GetContext().GetMessages() {
		if m.GetRole() == "user" && texts == nil {
			texts = strings.Split(m.GetContent(), "\n")
		}
		for _, out := range m.GetToolOutputs() {
			printed = append(printed, out.GetOutput())
		}
	}
	if len(printed) < len(texts) {
		return call(plugin.Count.Name, map[string]any{"text": texts[len(printed)]})
	}
	return call("finish", map[string]any{"output": map[string]any{"text": strings.Join(printed, "\n")}})
}

func call(tool string, input any) (*agentv1.CallModelOutput, error) {
	data, err := json.Marshal(input)
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{
		Role: "assistant", ToolCalls: []*agentv1.ToolCall{{Name: tool, Input: string(data)}},
	}}, err
}
