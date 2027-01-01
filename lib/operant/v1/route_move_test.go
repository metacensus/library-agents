package operant

import (
	"errors"
	"slices"
	"testing"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// unavailable is CallModel's error when a provider fails in a way another route may answer.
func unavailable() error {
	return temporal.NewNonRetryableApplicationError("model unavailable", agent.UnavailableType, nil)
}

// moveOrder is three routes of one model on three providers, then a fourth of another model.
func moveOrder(flex agentv1.Flex) *agentv1.ModelChoice {
	choice := chosen("author",
		tiered("test", "claude-opus", "frontier"),
		tiered("other", "claude-opus", "frontier"),
		tiered("third", "claude-opus", "frontier"),
		tiered("test", "claude-small", "small"),
	)
	choice.Flex = flex
	return choice
}

// heldModelCalls is the model calls the Ledger of resume holds.
func heldModelCalls(t *testing.T, resume *operantv1.Resume) []*operantv1.ModelCall {
	t.Helper()
	ledger := &operantv1.Ledger{}
	held := resume.GetAgent().GetSession()[LedgerKey]
	if held == nil {
		t.Fatal("the Session holds no Ledger")
	}
	if err := held.UnmarshalTo(ledger); err != nil {
		t.Fatal(err)
	}
	return ledger.GetModelCalls()
}

// calledOn is the provider and model each model call of heard went to.
func calledOn(heard []*agentv1.CallModelInput) []string {
	var got []string
	for _, h := range heard {
		got = append(got, h.GetProvider()+"/"+h.GetModel())
	}
	return got
}

func TestOperant_RouteMove(t *testing.T) {
	quit := quitReply("done")
	filler := quitReply("lost")
	naming := naming("author")

	t.Run("success - a call that fails as Unavailable moves a same-model run to the next route of its model, records the move and carries it, and the ledger names the route that answered", func(t *testing.T) {
		choice := moveOrder(agentv1.Flex_FLEX_SAME_MODEL)
		choice.Order[1].Effort = "high"
		got := subsCase{edit: naming, choices: []*agentv1.ModelChoice{choice}, replies: []*agentv1.CallModelOutput{filler, quit}, failing: map[int]error{1: unavailable()}}.run(t)
		if want := []string{"test/claude-opus", "other/claude-opus"}; !slices.Equal(calledOn(got.heard), want) {
			t.Fatalf("the model calls went to %v, want %v", calledOn(got.heard), want)
		}
		if got.heard[0].GetEffort() != "" || got.heard[1].GetEffort() != "high" {
			t.Errorf("the calls held efforts %q and %q, want the first route's and then the second's", got.heard[0].GetEffort(), got.heard[1].GetEffort())
		}
		if !proto.Equal(got.heard[0].GetTranscript(), got.heard[1].GetTranscript()) || !proto.Equal(&agentv1.Context{Messages: got.heard[0].GetAppend()}, &agentv1.Context{Messages: got.heard[1].GetAppend()}) {
			t.Errorf("the second call sent %v after %v, want the same prompt", got.heard[1], got.heard[0])
		}
		next := got.resume.GetAgent()
		if next.GetProvider() != "other" || next.GetModel() != "claude-opus" {
			t.Errorf("State holds %s %s, want other claude-opus", next.GetProvider(), next.GetModel())
		}
		wantMoves := []*agentv1.Move{{To: 1, Cause: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE}}
		if c := next.GetModelChoice(); c.GetCurrent() != 1 || len(c.GetMoves()) != 1 || !proto.Equal(c.GetMoves()[0], wantMoves[0]) {
			t.Errorf("the choice holds current %d and moves %v, want 1 and %v", c.GetCurrent(), c.GetMoves(), wantMoves)
		}
		calls := heldModelCalls(t, got.resume)
		if len(calls) != 1 || calls[0].GetRoute() != 1 {
			t.Errorf("the ledger holds %v, want one call on route 1", calls)
		}
	})

	t.Run("success - each failure moves to the route after the one it failed on, and a choice makes at most one move fewer than its routes", func(t *testing.T) {
		choice := moveOrder(agentv1.Flex_FLEX_ANY_CAPABLE)
		got := subsCase{edit: naming, choices: []*agentv1.ModelChoice{choice}, replies: []*agentv1.CallModelOutput{filler, filler, filler, quit}, failing: map[int]error{1: unavailable(), 2: unavailable(), 3: unavailable()}}.run(t)
		if want := []string{"test/claude-opus", "other/claude-opus", "third/claude-opus", "test/claude-small"}; !slices.Equal(calledOn(got.heard), want) {
			t.Fatalf("the model calls went to %v, want %v", calledOn(got.heard), want)
		}
		if c := got.resume.GetAgent().GetModelChoice(); c.GetCurrent() != 3 || len(c.GetMoves()) != 3 || c.GetMoves()[2].GetFrom() != 2 || c.GetMoves()[2].GetTo() != 3 {
			t.Errorf("the choice holds current %d and moves %v, want 3 and three, the last 2 to 3", c.GetCurrent(), c.GetMoves())
		}
	})

	t.Run("success - flex same-model skips a route of another model, and same-tier one of another tier", func(t *testing.T) {
		for flex, want := range map[agentv1.Flex][]string{
			agentv1.Flex_FLEX_SAME_MODEL: {"test/claude-opus", "other/claude-opus", "third/claude-opus"},
			agentv1.Flex_FLEX_SAME_TIER:  {"test/claude-opus", "other/claude-opus", "third/claude-opus"},
		} {
			choice := moveOrder(flex)
			got := subsCase{edit: naming, choices: []*agentv1.ModelChoice{choice}, replies: []*agentv1.CallModelOutput{filler, filler, filler}, failing: map[int]error{1: unavailable(), 2: unavailable(), 3: unavailable()}}.run(t)
			if !slices.Equal(calledOn(got.heard), want) {
				t.Errorf("%v: the model calls went to %v, want %v", flex, calledOn(got.heard), want)
			}
			var app *temporal.ApplicationError
			if !errors.As(got.err, &app) || app.Type() != agent.UnavailableType {
				t.Errorf("%v: with no route left the run ended %v, want the Unavailable it failed with", flex, got.err)
			}
		}
	})

	t.Run("success - a spend limit moves a run to a route on another provider, never to one on its own", func(t *testing.T) {
		choice := chosen("author", tiered("test", "claude-opus", "frontier"), tiered("test", "claude-opus-2", "frontier"), tiered("other", "claude-opus", "frontier"))
		choice.Flex = agentv1.Flex_FLEX_ANY_CAPABLE
		got := subsCase{edit: naming, choices: []*agentv1.ModelChoice{choice}, replies: []*agentv1.CallModelOutput{filler, quit}, failing: map[int]error{1: atLimit()}}.run(t)
		if want := []string{"test/claude-opus", "other/claude-opus"}; !slices.Equal(calledOn(got.heard), want) {
			t.Fatalf("the model calls went to %v, want %v", calledOn(got.heard), want)
		}
		c := got.resume.GetAgent().GetModelChoice()
		if c.GetCurrent() != 2 || len(c.GetMoves()) != 1 || c.GetMoves()[0].GetFrom() != 0 || c.GetMoves()[0].GetCause() != agentv1.MoveCause_MOVE_CAUSE_SPEND_LIMIT {
			t.Errorf("the choice holds current %d and moves %v, want 2 and one, 0 to 2 for a spend limit", c.GetCurrent(), c.GetMoves())
		}
	})

	t.Run("success - a spend limit with no route on another provider waits on a grant as before, and moves nothing", func(t *testing.T) {
		choice := chosen("author", tiered("test", "claude-opus", "frontier"), tiered("test", "claude-opus-2", "frontier"))
		choice.Flex = agentv1.Flex_FLEX_ANY_CAPABLE
		moving := subsCase{edit: naming, choices: []*agentv1.ModelChoice{choice}, replies: []*agentv1.CallModelOutput{filler}, refuseAt: 1, origin: &operantv1.Origin{Budget: &operantv1.Budget{Tokens: 1000}}}.run(t)
		before := subsCase{edit: naming, choices: []*agentv1.ModelChoice{choice}, replies: []*agentv1.CallModelOutput{filler}, refuseAt: 1, origin: &operantv1.Origin{Budget: &operantv1.Budget{Tokens: 1000}}, beforeRouteMove: true}.run(t)
		if len(moving.heard) != 1 || !slices.Equal(moving.commands, before.commands) || moving.err != nil != (before.err != nil) {
			t.Errorf("heard %d calls and ran %v, want one and the commands of a run before route-move-v1, %v", len(moving.heard), moving.commands, before.commands)
		}
	})

	t.Run("success - failures that no other route answers past fail the run as they did, and a run before route-move-v1 never moves", func(t *testing.T) {
		rejected := temporal.NewNonRetryableApplicationError("route rejected", agent.RouteRejectedType, nil)
		mismatch := temporal.NewNonRetryableApplicationError("mismatch", "ModelMismatch", nil)
		for name, c := range map[string]subsCase{
			"RouteRejected":         {edit: naming, choices: []*agentv1.ModelChoice{moveOrder(agentv1.Flex_FLEX_ANY_CAPABLE)}, replies: []*agentv1.CallModelOutput{filler}, failing: map[int]error{1: rejected}},
			"a mismatch":            {edit: naming, choices: []*agentv1.ModelChoice{moveOrder(agentv1.Flex_FLEX_ANY_CAPABLE)}, replies: []*agentv1.CallModelOutput{filler}, failing: map[int]error{1: mismatch}},
			"flex pinned":           {edit: naming, choices: []*agentv1.ModelChoice{moveOrder(agentv1.Flex_FLEX_PINNED)}, replies: []*agentv1.CallModelOutput{filler}, failing: map[int]error{1: unavailable()}},
			"a run before the move": {edit: naming, choices: []*agentv1.ModelChoice{moveOrder(agentv1.Flex_FLEX_ANY_CAPABLE)}, replies: []*agentv1.CallModelOutput{filler}, failing: map[int]error{1: unavailable()}, beforeRouteMove: true},
		} {
			got := c.run(t)
			var app *temporal.ApplicationError
			if len(got.heard) != 1 || !errors.As(got.err, &app) {
				t.Errorf("%s: made %d calls and ended %v, want one call and its failure", name, len(got.heard), got.err)
			}
		}
	})

	t.Run("success - a run on a confidential class holds no uncleared route to move to", func(t *testing.T) {
		choice := chosen("author", tiered("test", "claude-opus", "frontier"))
		choice.Flex, choice.Data = agentv1.Flex_FLEX_ANY_CAPABLE, "confidential"
		edit := func(op *testOperant) {
			naming(op)
			op.Agent.Job.Data = "confidential"
		}
		got := subsCase{edit: edit, choices: []*agentv1.ModelChoice{choice}, replies: []*agentv1.CallModelOutput{filler}, failing: map[int]error{1: unavailable()}}.run(t)
		var app *temporal.ApplicationError
		if len(got.heard) != 1 || !errors.As(got.err, &app) || app.Type() != agent.UnavailableType {
			t.Errorf("made %d calls and ended %v, want one call and its Unavailable", len(got.heard), got.err)
		}
	})

	t.Run("success - a run continued as new on a moved choice calls the route it ended on", func(t *testing.T) {
		moved := moveOrder(agentv1.Flex_FLEX_SAME_MODEL)
		moved.Current, moved.Moves = 1, []*agentv1.Move{{To: 1, Cause: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE}}
		resume := resumedWith(t, moved)
		resume.Agent.Provider, resume.Agent.Model = "other", "claude-opus"
		got := subsCase{resume: resume, replies: []*agentv1.CallModelOutput{quit}}.run(t)
		if want := []string{"other/claude-opus"}; !slices.Equal(calledOn(got.heard), want) {
			t.Errorf("the model calls went to %v, want %v", calledOn(got.heard), want)
		}
	})
}

func TestOperant_RouteMoveRechoose(t *testing.T) {
	quit := quitReply("done")
	allowing := func(op *testOperant) {
		naming("author")(op)
		op.Agent.Job.Allow = []string{"test", "other", "third"}
	}
	moved := func(flex agentv1.Flex) *agentv1.ModelChoice {
		choice := moveOrder(flex)
		choice.Current, choice.Moves = 1, []*agentv1.Move{{To: 1, Cause: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE}}
		return choice
	}
	resumedMoved := func(t *testing.T, flex agentv1.Flex) *operantv1.Resume {
		resume := resumedWith(t, moved(flex))
		resume.Agent.Provider, resume.Agent.Model = "other", "claude-opus"
		return resume
	}

	t.Run("success - a re-choice takes a new first route on another provider where the recorded flex allows it, and starts at the first route with no moves", func(t *testing.T) {
		answer := chosen("author", tiered("third", "claude-opus", "frontier"), tiered("other", "claude-opus", "frontier"))
		got := subsCase{edit: allowing, resume: resumedMoved(t, agentv1.Flex_FLEX_SAME_MODEL), choices: []*agentv1.ModelChoice{answer}, replies: []*agentv1.CallModelOutput{quit}}.run(t)
		if want := []string{"third/claude-opus"}; !slices.Equal(calledOn(got.heard), want) {
			t.Fatalf("the model calls went to %v, want %v", calledOn(got.heard), want)
		}
		next := got.resume.GetAgent()
		if !proto.Equal(next.GetModelChoice(), answer) || next.GetModelChoice().GetCurrent() != 0 || len(next.GetModelChoice().GetMoves()) != 0 || next.GetProvider() != "third" {
			t.Errorf("carried %v on %s, want the new answer at its first route", next.GetModelChoice(), next.GetProvider())
		}
	})

	t.Run("success - a re-choice whose first route the recorded flex does not allow keeps the choice, its current route and its moves", func(t *testing.T) {
		answer := chosen("author", tiered("third", "claude-small", "small"))
		got := subsCase{edit: allowing, resume: resumedMoved(t, agentv1.Flex_FLEX_SAME_MODEL), choices: []*agentv1.ModelChoice{answer}, replies: []*agentv1.CallModelOutput{quit}}.run(t)
		if want := []string{"other/claude-opus"}; !slices.Equal(calledOn(got.heard), want) {
			t.Fatalf("the model calls went to %v, want %v", calledOn(got.heard), want)
		}
		if !proto.Equal(got.resume.GetAgent().GetModelChoice(), moved(agentv1.Flex_FLEX_SAME_MODEL)) {
			t.Errorf("carried %v, want the recorded choice with its move", got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("success - a run before route-move-v1 takes a new first route on its own provider only", func(t *testing.T) {
		answer := chosen("author", tiered("third", "claude-opus", "frontier"))
		got := subsCase{edit: allowing, resume: resumedMoved(t, agentv1.Flex_FLEX_SAME_MODEL), choices: []*agentv1.ModelChoice{answer}, replies: []*agentv1.CallModelOutput{quit}, beforeRouteMove: true}.run(t)
		if want := []string{"other/claude-opus"}; !slices.Equal(calledOn(got.heard), want) {
			t.Errorf("the model calls went to %v, want %v", calledOn(got.heard), want)
		}
	})

	t.Run("success - a revived run of a moved choice revives on the route it ended on and asks the config nothing", func(t *testing.T) {
		record := func(a *operantv1.Archive) {
			a.Resume.Agent.Provider, a.Resume.Agent.Model, a.Resume.Agent.ModelChoice = "other", "claude-opus", moved(agentv1.Flex_FLEX_SAME_MODEL)
		}
		got := revivedChoosing(t, placingThen(naming("author")), record, []*agentv1.CallModelOutput{quit})
		if len(got.chose) != 0 || !slices.Equal(calledOn(got.heard), []string{"other/claude-opus"}) {
			t.Errorf("chose %v and called %v, want nothing chosen and other/claude-opus", got.chose, calledOn(got.heard))
		}
		if !proto.Equal(got.resume.GetAgent().GetModelChoice(), moved(agentv1.Flex_FLEX_SAME_MODEL)) {
			t.Errorf("carried %v, want the archived choice", got.resume.GetAgent().GetModelChoice())
		}
	})

	t.Run("error - a revived run whose definition now allows only the first route's provider chooses again, and fails as ProviderChanged where that is not the route it ended on", func(t *testing.T) {
		record := func(a *operantv1.Archive) {
			a.Resume.Agent.Provider, a.Resume.Agent.Model, a.Resume.Agent.ModelChoice = "other", "claude-opus", moved(agentv1.Flex_FLEX_SAME_MODEL)
		}
		narrow := func(op *testOperant) {
			placingThen(naming("author"))(op)
			op.Agent.Job.Allow = []string{"test"}
		}
		got := revivedChoosing(t, narrow, record, nil, chosen("author", tiered("test", "claude-opus", "frontier")))
		var app *temporal.ApplicationError
		if len(got.chose) != 1 || !errors.As(got.err, &app) || app.Type() != ProviderChangedType || len(got.heard) != 0 {
			t.Errorf("chose %v and ended %v after %d calls, want one choice and ProviderChanged", got.chose, got.err, len(got.heard))
		}
	})
}
