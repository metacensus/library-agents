//go:build integration

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sync"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// recorder is a provider that records the model of each call, by workflow ID,
// and finishes the Operant.
type recorder struct {
	mu     sync.Mutex
	models map[string][]string
}

func (*recorder) Name() string { return "scripted" }

func (r *recorder) CallModel(ctx context.Context, _ string, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	id := activity.GetInfo(ctx).WorkflowExecution.ID
	r.mu.Lock()
	r.models[id] = append(r.models[id], in.GetModel())
	r.mu.Unlock()
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{
		Role: "assistant", ToolCalls: []*agentv1.ToolCall{{Name: "finish", Input: `{"output": {"text": "done"}}`}},
	}}, nil
}

func (r *recorder) called(id string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.models[id]...)
}

// choosing names a job and pins no model.
func choosing() operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: "choosing",
		Agent: agent.Def{
			Job:     agent.Job{Type: "author"},
			Sandbox: "container",
			Tools:   []agent.Toolset{agent.Command},
			Prompt:  agent.Prompt{Fixed: "Finish.", Charter: "{{.Scope}}"},
		},
		OneShot: true,
	}
}

func modelConfig(first, second string) string {
	return "jobs:\n  author:\n    flex: same-tier\n    order:\n" +
		"      - {provider: scripted, model: " + first + ", tier: t}\n" +
		"      - {provider: scripted, model: " + second + ", tier: t}\n"
}

func revisionOf(config string) string {
	sum := sha256.Sum256([]byte(config))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// stateOf is the State a run recorded with its choice, read from its history.
func stateOf(t *testing.T, h *historypb.History) *agentv1.State {
	t.Helper()
	for _, e := range h.GetEvents() {
		if e.GetEventType() != enumspb.EVENT_TYPE_MARKER_RECORDED || e.GetMarkerRecordedEventAttributes().GetMarkerName() != "SideEffect" {
			continue
		}
		state := &agentv1.State{}
		if err := codec.Converter().FromPayloads(e.GetMarkerRecordedEventAttributes().GetDetails()["data"], state); err == nil && state.GetModelChoice() != nil {
			return state
		}
	}
	t.Fatal("the history holds no State with a model choice")
	return nil
}

func TestModelChoice_AJobsRoutePicksTheModelAndReplaysWithoutTheConfig(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	queue, path := t.Name(), filepath.Join(t.TempDir(), "models.yaml")
	first := modelConfig("model-a", "model-b")
	if err := os.WriteFile(path, []byte(first), 0o600); err != nil {
		t.Fatal(err)
	}
	provider := &recorder{models: map[string][]string{}}
	s.ModelConfigWorker(queue, provider, path, func(w worker.WorkflowRegistry, cfg *config.Config) { operant.Register(w, cfg, choosing()) })

	run := func(id string) {
		t.Helper()
		started, err := s.Temporal().ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: queue}, "choosing", &agentv1.Task{Scope: "finish"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Temporal().TerminateWorkflow(context.Background(), id, "", "the test ended") }) //nolint:errcheck // the workflow may have ended already; the dev server ends with the test
		ctx, cancel := context.WithTimeout(t.Context(), harness.WaitLimit)
		defer cancel()
		if err := started.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	firstID, secondID := t.Name()+"/first", t.Name()+"/second"
	run(firstID)

	if got := provider.called(firstID); len(got) != 1 || got[0] != "model-a" {
		t.Errorf("the run's calls named %v, want [model-a], the file's first route", got)
	}
	want := &agentv1.ModelChoice{
		Job: "author", Flex: agentv1.Flex_FLEX_SAME_TIER, Config: "file", Revision: revisionOf(first),
		Order: []*agentv1.Route{{Provider: "scripted", Model: "model-a", Tier: "t"}, {Provider: "scripted", Model: "model-b", Tier: "t"}},
	}
	firstHistory := history(t, s.Temporal(), firstID)
	if got := stateOf(t, firstHistory).GetModelChoice(); !proto.Equal(got, want) {
		t.Errorf("State.model_choice is %v, want %v", got, want)
	}

	// An edit reaches the next run with no restart.
	edited := modelConfig("model-c", "model-a")
	if err := os.WriteFile(path, []byte(edited), 0o600); err != nil {
		t.Fatal(err)
	}
	run(secondID)
	if got := provider.called(secondID); len(got) != 1 || got[0] != "model-c" {
		t.Errorf("the run after the edit called %v, want [model-c], the edited first route", got)
	}
	if got := stateOf(t, history(t, s.Temporal(), secondID)).GetModelChoice().GetRevision(); got != revisionOf(edited) {
		t.Errorf("the run after the edit recorded revision %s, want %s", got, revisionOf(edited))
	}

	// The recorded choice, not the file, decides a replay: with the edited file
	// in place, and with none.
	replay := func(when string) {
		t.Helper()
		replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: codec.Converter()})
		if err != nil {
			t.Fatal(err)
		}
		operant.Register(replayer, &config.Config{}, choosing())
		if err := replayer.ReplayWorkflowHistoryWithOptions(nil, firstHistory, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: firstID}}); err != nil {
			t.Errorf("the first run's history does not replay %s: %v", when, err)
		}
	}
	replay("with the edited file in place")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	replay("with no file and no config")
}
