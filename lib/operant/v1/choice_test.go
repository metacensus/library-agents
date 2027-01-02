package operant

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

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

// tiered is a route of tier, which flex same-tier compares.
func tiered(provider, model, tier string) *agentv1.Route {
	return &agentv1.Route{Provider: provider, Model: model, Tier: tier}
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
	author := chosen("author", tiered("test", "claude-small", "frontier"), tiered("other", "open-large", "frontier"))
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

	t.Run("success - a definition that pins only a model asks for it, on its job, and the first route's effort and max_output ride each call", func(t *testing.T) {
		route := routeOf("test", "claude-small")
		route.Effort, route.MaxOutput = "high", 32000
		answer := chosen("author", route)
		answer.Flex = agentv1.Flex_FLEX_SAME_MODEL
		edit := func(op *testOperant) {
			naming("author")(op)
			op.Agent.Model = "claude-small"
		}
		got := subsCase{edit: edit, choices: []*agentv1.ModelChoice{answer}, replies: quit}.run(t)
		want := &agentv1.ChooseModelInput{Operant: "Test", Job: "author", Model: "claude-small"}
		if len(got.chose) != 1 || !proto.Equal(got.chose[0], want) {
			t.Fatalf("ChooseModel took %v, want %v once", got.chose, want)
		}
		if h := got.heard[0]; h.GetModel() != "claude-small" || h.GetEffort() != "high" || h.GetMaxOutput() != 32000 {
			t.Errorf("the model call held %s, effort %q and max_output %d, want claude-small, high and 32000", h.GetModel(), h.GetEffort(), h.GetMaxOutput())
		}
	})

	t.Run("success - a same-model run continued as new chooses again under the running definition's model", func(t *testing.T) {
		recorded := chosen("author", routeOf("test", "claude-old"))
		recorded.Flex = agentv1.Flex_FLEX_SAME_MODEL
		edit := func(op *testOperant) {
			naming("author")(op)
			op.Agent.Model = "claude-old"
		}
		got := subsCase{edit: edit, resume: resumedWith(t, recorded), choices: []*agentv1.ModelChoice{recorded}, replies: quit}.run(t)
		if len(got.chose) != 1 || got.chose[0].GetModel() != "claude-old" {
			t.Errorf("ChooseModel took %v, want one asking for claude-old", got.chose)
		}
	})

	t.Run("success - a definition's data class is asked for, on a first run and again on a run continued as new, and the first route's endpoint and zdr ride each call", func(t *testing.T) {
		route := tiered("test", "claude-small", "frontier")
		route.Endpoint, route.Zdr = "anthropic", true
		answer := chosen("author", route)
		answer.Data = "confidential"
		edit := func(op *testOperant) {
			naming("author")(op)
			op.Agent.Job.Data = "confidential"
		}
		first := subsCase{edit: edit, choices: []*agentv1.ModelChoice{answer}, replies: quit}.run(t)
		if want := (&agentv1.ChooseModelInput{Operant: "Test", Job: "author", Data: "confidential"}); len(first.chose) != 1 || !proto.Equal(first.chose[0], want) {
			t.Fatalf("ChooseModel took %v, want %v once", first.chose, want)
		}
		if h := first.heard[0]; h.GetEndpoint() != "anthropic" || !h.GetZdr() {
			t.Errorf("the model call held endpoint %q and zdr %t, want anthropic and true", h.GetEndpoint(), h.GetZdr())
		}
		again := subsCase{edit: edit, resume: resumedWith(t, author), choices: []*agentv1.ModelChoice{answer}, replies: quit}.run(t)
		if len(again.chose) != 1 || again.chose[0].GetData() != "confidential" {
			t.Errorf("a continued run's ChooseModel took %v, want the running definition's data class", again.chose)
		}
	})

	t.Run("success - a first route's timeout rides each call and sets its window, with a minute beyond it; a route with none leaves the fixed 10 minutes", func(t *testing.T) {
		long := routeOf("test", "claude-small")
		long.Timeout = durationpb.New(30 * time.Minute)
		tests := []struct {
			name       string
			route      *agentv1.Route
			before     bool
			wantWindow time.Duration
			want       *durationpb.Duration
		}{
			{name: "a timeout of 30 minutes", route: long, wantWindow: 31 * time.Minute, want: durationpb.New(30 * time.Minute)},
			{name: "a timeout under the fixed window", route: &agentv1.Route{Provider: "test", Model: "claude-small", Timeout: durationpb.New(2 * time.Minute)}, wantWindow: 3 * time.Minute, want: durationpb.New(2 * time.Minute)},
			{name: "no timeout", route: routeOf("test", "claude-small"), wantWindow: 10 * time.Minute},
			{name: "a run before route-timeout-v1", route: long, before: true, wantWindow: 10 * time.Minute},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				got := subsCase{
					edit: naming("author"), choices: []*agentv1.ModelChoice{chosen("author", tt.route)}, replies: quit, beforeRouteTimeout: tt.before,
				}.run(t)
				if len(got.windows) != 1 || got.windows[0] != tt.wantWindow {
					t.Errorf("the call's window was %v, want %s", got.windows, tt.wantWindow)
				}
				if h := got.heard[0]; !proto.Equal(h.GetTimeout(), tt.want) {
					t.Errorf("the model call held timeout %v, want %v", h.GetTimeout(), tt.want)
				}
			})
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

	t.Run("success - a same-tier run continued as new chooses again for its recorded job, takes the new first route on its own provider and records the answer", func(t *testing.T) {
		answer := chosen("author", tiered("test", "claude-new", "frontier"))
		got := subsCase{edit: allowing, resume: resumedWith(t, author), choices: []*agentv1.ModelChoice{answer}, replies: quit}.run(t)
		if len(got.chose) != 1 || got.chose[0].GetJob() != "author" || !slices.Equal(got.chose[0].GetAllow(), []string{"test", "other"}) {
			t.Fatalf("ChooseModel took %v, want the recorded job and the running definition's Allow once", got.chose)
		}
		if got.heard[0].GetModel() != "claude-new" || !proto.Equal(got.resume.GetAgent().GetModelChoice(), answer) {
			t.Errorf("called %s and carried %v, want claude-new and the new answer", got.heard[0].GetModel(), got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("success - a pinned run continued as new asks nothing, records only the ask that checks its data class, and keeps its recorded choice and route", func(t *testing.T) {
		pinned := proto.CloneOf(author)
		pinned.Flex = agentv1.Flex_FLEX_PINNED
		got := subsCase{edit: allowing, resume: resumedWith(t, pinned), replies: quit}.run(t)
		unchosen := subsCase{edit: allowing, resume: resumedWith(t, nil), replies: quit}.run(t)
		if len(got.chose) != 0 || got.sideEffects != unchosen.sideEffects+1 {
			t.Errorf("chose %v and recorded %d SideEffects, want nothing chosen and %d", got.chose, got.sideEffects, unchosen.sideEffects+1)
		}
		if got.heard[0].GetModel() != "claude-old" || !proto.Equal(got.resume.GetAgent().GetModelChoice(), pinned) {
			t.Errorf("called %s and carried %v, want claude-old and the recorded choice", got.heard[0].GetModel(), got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("success - a run continued as new whose new first route its flex does not allow keeps its route and its recorded choice", func(t *testing.T) {
		answer := chosen("author", tiered("other", "open-large", "cheap"), tiered("test", "claude-new", "frontier"))
		got := subsCase{edit: allowing, resume: resumedWith(t, author), choices: []*agentv1.ModelChoice{answer}, replies: quit}.run(t)
		if p, m := got.heard[0].GetProvider(), got.heard[0].GetModel(); p != "test" || m != "claude-old" {
			t.Errorf("the model call went to %s %s, want the recorded test claude-old", p, m)
		}
		if !proto.Equal(got.resume.GetAgent().GetModelChoice(), author) {
			t.Errorf("carried %v, want the recorded choice", got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("success - a run continued as new under a definition that now pins a model asks nothing, and keeps its recorded choice and route", func(t *testing.T) {
		got := subsCase{resume: resumedWith(t, author), replies: quit}.run(t)
		if len(got.chose) != 0 || got.heard[0].GetModel() != "claude-old" || !proto.Equal(got.resume.GetAgent().GetModelChoice(), author) {
			t.Errorf("chose %v, called %s and carried %v, want nothing chosen, claude-old and the recorded choice", got.chose, got.heard[0].GetModel(), got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("error - a run continued as new whose data class changes to one with no cleared route fails as NoRoute, whether the ask fails, answers another provider first, or the recorded choice is pinned", func(t *testing.T) {
		classed := func(op *testOperant) {
			allowing(op)
			op.Agent.Job.Data = "confidential"
		}
		noRoute := temporal.NewNonRetryableApplicationError("no route", agent.NoRouteType, nil)
		pinned := proto.CloneOf(author)
		pinned.Flex = agentv1.Flex_FLEX_PINNED
		for name, c := range map[string]subsCase{
			"the ask fails":        {edit: classed, resume: resumedWith(t, author), chooseErr: noRoute},
			"another provider":     {edit: classed, resume: resumedWith(t, author), choices: []*agentv1.ModelChoice{chosen("author", routeOf("other", "open-large"))}},
			"the choice is pinned": {edit: classed, resume: resumedWith(t, pinned)},
		} {
			got := c.run(t)
			var app *temporal.ApplicationError
			if !errors.As(got.err, &app) || app.Type() != agent.NoRouteType || len(got.heard) != 0 {
				t.Errorf("%s: got %v after %d calls, want NoRoute and none", name, got.err, len(got.heard))
			}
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

// reviewerRun runs reader's workflow over one verdict, its definition edited
// where edit is set, choice answering its ChooseModel where set, and before a
// run before model-choice-v1. It returns each ChooseModel input, the model
// call's input and the commands asked for.
func reviewerRun(t *testing.T, edit func(*testReviewer), choice *agentv1.ModelChoice, before bool) ([]*agentv1.ChooseModelInput, *agentv1.CallModelInput, []string) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID + "/review/reader/1"})
	signals := &signalsSent{}
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
	agents := agentmocks.NewMockAgentsActivities(t)
	registerModel(env, agents)
	op := reviewed()
	if edit != nil {
		reviewedBy(edit)(&op)
	}
	Register(env, unconfigured, op)
	if before {
		env.OnGetVersion(modelChoiceChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
	}
	var chose []*agentv1.ChooseModelInput
	if choice != nil {
		agents.EXPECT().ChooseModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
			chose = append(chose, in)
			return choice, nil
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
	return chose, heard, signals.commands
}

func TestReviewer_ModelChoice(t *testing.T) {
	t.Run("success - a pinned reviewer chooses nothing, calls its model and asks for the commands of a reviewer before model-choice-v1", func(t *testing.T) {
		_, heard, commands := reviewerRun(t, nil, nil, false)
		_, _, before := reviewerRun(t, nil, nil, true)
		if heard.GetProvider() != "test" || heard.GetModel() != "claude-review" {
			t.Errorf("the model call went to %s %s, want test claude-review", heard.GetProvider(), heard.GetModel())
		}
		if !slices.Equal(commands, before) {
			t.Errorf("commands %v, want %v", commands, before)
		}
	})

	t.Run("success - a reviewer that names a job chooses for its workflow type, and calls the first route", func(t *testing.T) {
		job := func(r *testReviewer) { r.Agent.Provider, r.Agent.Model, r.Agent.Job.Type = "", "", "review" }
		chose, heard, _ := reviewerRun(t, job, chosen("review", routeOf("other", "open-small")), false)
		if len(chose) != 1 || chose[0].GetOperant() != "Test/review/reader" || chose[0].GetJob() != "review" {
			t.Errorf("ChooseModel took %v, want Test/review/reader's job once", chose)
		}
		if heard.GetProvider() != "other" || heard.GetModel() != "open-small" {
			t.Errorf("the model call went to %s %s, want other open-small", heard.GetProvider(), heard.GetModel())
		}
	})
}

// A gate and After read the route the recorded choice picked, with no activity
// or SideEffect of their own.
func TestOperant_RouteRead(t *testing.T) {
	author := chosen("author", routeOf("test", "claude-small"), routeOf("other", "open-large"))
	var read []string
	edit := func(op *testOperant) {
		naming("author")(op)
		op.Conclude = nil
		gated(Check("route", func(_ workflow.Context, round *testRound) error {
			read = append(read, "round "+round.Provider+" "+round.Model)
			return nil
		}))(op)
		op.After = func(_ workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], _ *sandboxv1.Handle) error {
			read = append(read, "after "+result.Provider+" "+result.Model)
			return nil
		}
	}
	want := []string{"round test claude-small", "after test claude-small"}
	var commands [][]string
	for range 2 {
		read = nil
		got := subsCase{edit: edit, choices: []*agentv1.ModelChoice{author}, replies: []*agentv1.CallModelOutput{reply("", finish("done"))}}.run(t)
		if !slices.Equal(read, want) {
			t.Errorf("read %v, want %v", read, want)
		}
		commands = append(commands, got.commands)
	}
	if !slices.Equal(commands[0], commands[1]) {
		t.Errorf("commands %v then %v, want the same", commands[0], commands[1])
	}
}
