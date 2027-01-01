//go:build integration

package e2e

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// held is a model whose call finishes the Operant once release closes. It
// ignores its context, so a worker stopped mid-call never reports the call, as
// one killed does not.
type held struct {
	calls   chan struct{}
	release chan struct{}
}

func newHeld() held {
	return held{calls: make(chan struct{}, 10), release: make(chan struct{})}
}

func (held) Name() string { return "scripted" }

func (h held) CallModel(context.Context, string, *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	h.calls <- struct{}{}
	<-h.release
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{
		Role: "assistant", ToolCalls: []*agentv1.ToolCall{{Name: "finish", Input: `{"output": {"text": "done"}}`}},
	}}, nil
}

func registerHeld(w worker.WorkflowRegistry, cfg *config.Config) {
	operant.Register(w, cfg, operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: "held",
		Agent: agent.Def{
			Provider: held{}.Name(),
			Model:    "claude-test",
			Sandbox:  "container",
			Tools:    []agent.Toolset{agent.Command},
			Prompt:   agent.Prompt{Fixed: "Finish.", Charter: "{{.Scope}}"},
		},
		OneShot: true,
	})
}

func TestCallModel_HeartbeatsWhileItsProviderWorks(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		stop bool // the worker stops mid-call, and a second one starts
	}{
		{name: "success - a call whose worker stopped is made again on a second worker", stop: true},
		{name: "success - a call past the heartbeat timeout on a live worker is made once"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := harness.New(t)
			queue := t.Name()
			first, second := newHeld(), newHeld()
			close(second.release)
			stop := s.ProviderWorker(queue, first, registerHeld)
			release := sync.OnceFunc(func() { close(first.release) })
			t.Cleanup(release)

			run, err := s.Temporal().ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: t.Name(), TaskQueue: queue},
				"held", &agentv1.Task{Scope: "finish"})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Temporal().TerminateWorkflow(context.Background(), run.GetID(), "", "the test ended") }) //nolint:errcheck // the workflow may have ended already; the dev server ends with the test
			called(t, first, harness.WaitLimit)

			if tt.stop {
				stop()
				s.ProviderWorker(queue, second, registerHeld)
				// The 30s timeout and a margin, far under the 10 minutes a call has.
				called(t, second, 90*time.Second)
			} else {
				time.Sleep(45 * time.Second)
				release()
			}
			ctx, cancel := context.WithTimeout(t.Context(), harness.WaitLimit)
			defer cancel()
			if err := run.Get(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if again := len(first.calls) + len(second.calls); again != 0 {
				t.Errorf("the call was made %d more times", again)
			}
		})
	}
}

func called(t *testing.T, model held, within time.Duration) {
	t.Helper()
	select {
	case <-model.calls:
	case <-time.After(within):
		t.Fatalf("the model was not called within %s", within)
	}
}
