// The end-to-end tests run this worker in a process of its own: the library's
// go.mod cannot require this module without breaking the library's consumers.
// Run as `operant replay <workflow ID> <history.json>`, it replays the guarded
// Operant's history instead.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"

	"example.com/plugin"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/workers"
	"github.com/metacensus/library-agents/lib/workers/config"
	operantworker "github.com/metacensus/library-agents/lib/workers/operant"
)

const provider = "scripted"

func main() {
	if len(os.Args) == 4 && os.Args[1] == "replay" {
		if err := replay(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	fx.New(workers.Module, operantworker.Module,
		fx.Supply(fx.Annotate(scripted{}, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
		fx.Invoke(register),
	).Run()
}

// register offers one Def on a sandbox type that serves the toolset and on one
// that does not, each Operant named for its type, and the Def guarded by the
// toolset's Rules as Operant guarded.
func register(w worker.WorkflowRegistry, cfg *config.Config) {
	for _, typ := range []string{"plugin", "container"} {
		operant.Register(w, cfg, definition(typ, typ, nil))
	}
	operant.Register(w, cfg, definition("guarded", "plugin", plugin.Rules))
}

// definition is the Operant name on sandbox type typ, guarded by policy.
func definition(name, typ string, policy []agent.Rule) operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: name,
		Agent: agent.Def{
			Provider: provider,
			Model:    "claude-test",
			Sandbox:  typ,
			Tools:    []agent.Toolset{agent.Command, plugin.Count},
			Policy:   policy,
			Prompt:   agent.Prompt{Fixed: "Use the count tool.", Charter: "{{.Scope}}"},
		},
		OneShot: true,
	}
}

// replay replays the guarded Operant's history of workflow id, held in file,
// under the Policy it ran with, under a guard that always refuses, and under
// one that always allows: a recorded verdict is never derived again.
func replay(id, file string) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	history, err := client.HistoryFromJSON(bytes.NewReader(data), client.HistoryJSONOptions{})
	if err != nil {
		return err
	}
	refuses := agent.Guard(plugin.Count.Name, func(agent.Scope, *agentv1.Instructions) error { return agent.Refuse("always") })
	allows := agent.Guard(plugin.Count.Name, func(agent.Scope, *agentv1.Instructions) error { return nil })
	for _, guard := range []struct {
		that   string
		policy []agent.Rule
	}{{"ran", plugin.Rules}, {"always refuses", []agent.Rule{refuses}}, {"always allows", []agent.Rule{allows}}} {
		replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: codec.Converter()})
		if err != nil {
			return err
		}
		operant.Register(replayer, &config.Config{}, definition("guarded", "plugin", guard.policy))
		err = replayer.ReplayWorkflowHistoryWithOptions(nil, history, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: id}})
		if err != nil {
			return fmt.Errorf("replaying under the guard that %s: %w", guard.that, err)
		}
	}
	return nil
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
		return call(len(printed), plugin.Count.Name, map[string]any{"text": texts[len(printed)]})
	}
	return call(len(printed), "finish", map[string]any{"output": map[string]any{"text": strings.Join(printed, "\n")}})
}

// call is the model's nth call, its id call-<n>.
func call(n int, tool string, input any) (*agentv1.CallModelOutput, error) {
	data, err := json.Marshal(input)
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{
		Role: "assistant", ToolCalls: []*agentv1.ToolCall{{Id: fmt.Sprintf("call-%d", n), Name: tool, Input: string(data)}},
	}}, err
}
