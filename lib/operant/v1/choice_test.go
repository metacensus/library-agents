package operant

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
)

// chosen is a model config's answer for job, its routes in order.
func chosen(job string, order ...*agentv1.Route) *agentv1.ModelChoice {
	return &agentv1.ModelChoice{Job: job, Flex: agentv1.Flex_FLEX_SAME_TIER, Config: "file", Revision: "sha256:4b1d", Order: order}
}

func routeOf(provider, model string) *agentv1.Route {
	return &agentv1.Route{Provider: provider, Model: model}
}

// resumedWith is a run continued as new on provider test and claude-old, holding choice.
func resumedWith(t *testing.T, choice *agentv1.ModelChoice) *operantv1.Resume {
	t.Helper()
	resume := reviveRecord(t, 1, nil).GetResume()
	delete(resume.Agent.Session, GrantKey)
	resume.Held, resume.Entries, resume.Agent.ModelChoice = false, []*operantv1.Entry{message("again")}, choice
	return resume
}

func TestOperant_ModelChoice(t *testing.T) {
	quit := []*agentv1.CallModelOutput{quitReply("done")}
	author := chosen("author", routeOf("test", "claude-small"), routeOf("other", "open-large"))
	allowing := func(op *testOperant) {
		naming("author")(op)
		op.Agent.Job.Allow = []string{"test", "other"}
	}

	t.Run("success - a first run of a definition that names a job chooses once, asking for its job and Allow, starts on the first route and carries the choice", func(t *testing.T) {
		got := subsCase{edit: allowing, choices: []*agentv1.ModelChoice{author}, replies: quit}.run(t)
		if got.resume == nil {
			t.Fatalf("got %v, want a run that continues as new", got.err)
		}
		want := &agentv1.ChooseModelInput{Operant: "Test", Job: "author", Allow: []string{"test", "other"}}
		if len(got.chose) != 1 || !proto.Equal(got.chose[0], want) {
			t.Errorf("ChooseModel took %v, want %v once", got.chose, want)
		}
		if p, m := got.heard[0].GetProvider(), got.heard[0].GetModel(); p != "test" || m != "claude-small" {
			t.Errorf("the model call went to %s %s, want test claude-small", p, m)
		}
		next := got.resume.GetAgent()
		if next.GetProvider() != "test" || next.GetModel() != "claude-small" || !proto.Equal(next.GetModelChoice(), author) {
			t.Errorf("the next run's State holds %s %s and %v, want the first route and the choice", next.GetProvider(), next.GetModel(), next.GetModelChoice())
		}
		// The brief's SideEffect, then ChooseModel, then the State's.
		var effects []int
		for i, c := range got.commands {
			if c == "side effect" {
				effects = append(effects, i)
			}
		}
		if i := slices.Index(got.commands, "activity "+agentv1.ChooseModelActivityName); len(effects) < 2 || i < effects[0] || i > effects[1] {
			t.Errorf("commands %v, want ChooseModel between the brief's SideEffect and the State's", got.commands)
		}
	})

	t.Run("error - a first run whose choice fails fails with its error, before any sandbox", func(t *testing.T) {
		noRoute := temporal.NewNonRetryableApplicationError("no route", agent.NoRouteType, nil)
		got := subsCase{edit: naming("author"), chooseErr: noRoute}.run(t)
		var app *temporal.ApplicationError
		if !errors.As(got.err, &app) || app.Type() != agent.NoRouteType || len(got.toolsets) != 0 {
			t.Errorf("got %v after %d sandbox requests, want NoRoute and none", got.err, len(got.toolsets))
		}
	})

	t.Run("success - a pinned definition chooses nothing, records no choice, and asks for the commands of a run before model-choice-v1", func(t *testing.T) {
		got := subsCase{replies: quit}.run(t)
		before := subsCase{replies: quit, beforeModelChoice: true}.run(t)
		if got.resume.GetAgent().GetModelChoice() != nil || len(got.chose) != 0 {
			t.Errorf("chose %v and carried %v, want neither", got.chose, got.resume.GetAgent().GetModelChoice())
		}
		if !slices.Equal(got.commands, before.commands) || got.sideEffects != before.sideEffects {
			t.Errorf("commands %v, want %v", got.commands, before.commands)
		}
	})

	t.Run("success - a run continued as new chooses again for its recorded job, takes the new first route on its own provider and records the answer", func(t *testing.T) {
		answer := chosen("author", routeOf("test", "claude-new"))
		got := subsCase{edit: allowing, resume: resumedWith(t, author), choices: []*agentv1.ModelChoice{answer}, replies: quit}.run(t)
		if len(got.chose) != 1 || got.chose[0].GetJob() != "author" {
			t.Fatalf("ChooseModel took %v, want the recorded job once", got.chose)
		}
		if got.heard[0].GetModel() != "claude-new" || !proto.Equal(got.resume.GetAgent().GetModelChoice(), answer) {
			t.Errorf("called %s and carried %v, want claude-new and the new answer", got.heard[0].GetModel(), got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("success - a run continued as new whose new first route is another provider's keeps its route and records the answer", func(t *testing.T) {
		answer := chosen("author", routeOf("other", "open-large"), routeOf("test", "claude-new"))
		got := subsCase{edit: allowing, resume: resumedWith(t, author), choices: []*agentv1.ModelChoice{answer}, replies: quit}.run(t)
		if p, m := got.heard[0].GetProvider(), got.heard[0].GetModel(); p != "test" || m != "claude-old" {
			t.Errorf("the model call went to %s %s, want the recorded test claude-old", p, m)
		}
		if !proto.Equal(got.resume.GetAgent().GetModelChoice(), answer) {
			t.Errorf("carried %v, want the new answer", got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("success - a run continued as new whose choice fails keeps its recorded choice and route", func(t *testing.T) {
		got := subsCase{edit: allowing, resume: resumedWith(t, author), chooseErr: temporal.NewNonRetryableApplicationError("none", agent.NoModelConfigType, nil), replies: quit}.run(t)
		if got.heard[0].GetModel() != "claude-old" || !proto.Equal(got.resume.GetAgent().GetModelChoice(), author) {
			t.Errorf("called %s and carried %v, want claude-old and the recorded choice", got.heard[0].GetModel(), got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("success - a run continued as new with no choice chooses nothing, whatever the definition names", func(t *testing.T) {
		got := subsCase{edit: naming("author"), resume: resumedWith(t, nil), replies: quit}.run(t)
		if len(got.chose) != 0 || got.heard[0].GetModel() != "claude-old" {
			t.Errorf("chose %v and called %s, want nothing chosen and claude-old", got.chose, got.heard[0].GetModel())
		}
	})

	t.Run("success - a revived run of a definition that names a job chooses in place of reading the definition", func(t *testing.T) {
		got := revivedChoosing(t, placingThen(naming("author")), nil, quit, author)
		if len(got.chose) != 1 || got.heard[0].GetModel() != "claude-small" || !proto.Equal(got.resume.GetAgent().GetModelChoice(), author) {
			t.Errorf("chose %v, called %s and carried %v, want one choice, claude-small and the choice", got.chose, got.heard[0].GetModel(), got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("error - a revived run whose chosen first route is another provider's fails as ProviderChanged before any model call", func(t *testing.T) {
		got := revivedChoosing(t, placingThen(naming("author")), nil, nil, chosen("author", routeOf("other", "open-large")))
		var app *temporal.ApplicationError
		if !errors.As(got.err, &app) || app.Type() != ProviderChangedType || len(got.heard) != 0 {
			t.Errorf("got %v after %d calls, want ProviderChanged and none", got.err, len(got.heard))
		}
	})

	t.Run("success - a revived run of a pinned definition drops the archived choice", func(t *testing.T) {
		got := revivedChoosing(t, placing, func(a *operantv1.Archive) { a.Resume.Agent.ModelChoice = author }, quit)
		if len(got.chose) != 0 || got.resume.GetAgent().GetModelChoice() != nil {
			t.Errorf("chose %v and carried %v, want neither", got.chose, got.resume.GetAgent().GetModelChoice())
		}
	})
}

// revivedChoosing is revivedRun of a record 41 days old, choices answering each ChooseModel.
func revivedChoosing(t *testing.T, edit func(*testOperant), record func(*operantv1.Archive), replies []*agentv1.CallModelOutput, choices ...*agentv1.ModelChoice) subsRun {
	t.Helper()
	got, _, err := revive(t, reviveRecord(t, 41, record), ReviveOptions{Text: "pick it up", From: "alice"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return subsCase{resume: got.resume, origin: got.origin, edit: edit, replies: replies, choices: choices}.run(t)
}

// placingThen is the definition that delivers the grant reviveRecord holds, then edit.
func placingThen(edit func(*testOperant)) func(*testOperant) {
	return func(op *testOperant) {
		placing(op)
		edit(op)
	}
}

func TestReviewer_ModelChoice(t *testing.T) {
	tests := []struct {
		name      string
		edit      func(*testReviewer)
		choice    *agentv1.ModelChoice
		wantChose bool
		want      *agentv1.Route
	}{
		{name: "success - a pinned reviewer chooses nothing", want: routeOf("test", "claude-review")},
		{
			name:      "success - a reviewer that names a job chooses for its workflow type, and calls the first route",
			edit:      func(r *testReviewer) { r.Agent.Provider, r.Agent.Model, r.Agent.Job.Type = "", "", "review" },
			choice:    chosen("review", routeOf("other", "open-small")),
			wantChose: true,
			want:      routeOf("other", "open-small"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID + "/review/reader/1"})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			agents := agentmocks.NewMockAgentsActivities(t)
			registerModel(env, agents)
			t.Setenv("MODEL_PROVIDERS", "")
			op := reviewed()
			if tt.edit != nil {
				reviewedBy(tt.edit)(&op)
			}
			Register(env, op)
			var chose []*agentv1.ChooseModelInput
			if tt.choice != nil {
				agents.EXPECT().ChooseModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
					chose = append(chose, in)
					return tt.choice, nil
				}).Once()
			}
			var heard *agentv1.CallModelInput
			agents.EXPECT().CallModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
				heard = proto.CloneOf(in)
				return verdict(), nil
			}).Once()
			serveSandbox(t, env, signals, &[]*sandboxv1.RequestInput{})
			env.ExecuteWorkflow(reviewWorkflow("Test", "reader"), &operantv1.ReviewInput{OperantId: workflowID, Reviewer: "reader", Conclusion: 1, SandboxId: "sb-1", Brief: "Read it."})
			signals.Wait()
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			if tt.wantChose && (len(chose) != 1 || chose[0].GetOperant() != "Test/review/reader" || chose[0].GetJob() != "review") {
				t.Errorf("ChooseModel took %v, want Test/review/reader's job once", chose)
			}
			if heard.GetProvider() != tt.want.GetProvider() || heard.GetModel() != tt.want.GetModel() {
				t.Errorf("the model call went to %s %s, want %v", heard.GetProvider(), heard.GetModel(), tt.want)
			}
		})
	}
}
