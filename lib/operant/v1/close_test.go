package operant

import (
	"slices"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

var closeStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// closing sets the definition's Close and Idle.
func closing(notice string, idle time.Duration) func(*testOperant) {
	return func(op *testOperant) { op.Close, op.Idle = notice, idle }
}

// asked is the Close signal, sent at a time.
func closeAt(at time.Duration) timed {
	return timed{at: at, name: CloseSignalName}
}

func TestOperant_Close(t *testing.T) {
	origin := &operantv1.Origin{Delegator: delegatorID, Depth: 1}
	quit := &operantv1.Result{Quit: "done"}
	t.Run("success - a Close archives a closable Operant asleep with a Result, normalized, and it completes with its Result", func(t *testing.T) {
		got := subsCase{
			origin: origin, replies: []*agentv1.CallModelOutput{quitReply("done")},
			edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
		}.run(t)
		if got.err != nil {
			t.Fatalf("want the workflow to complete, got %v", got.err)
		}
		if len(got.archives) != 1 {
			t.Fatalf("wrote %d archives, want 1", len(got.archives))
		}
		a := got.archives[0]
		payload := &commonpb.Payload{}
		if err := a.GetCharter().UnmarshalTo(payload); err != nil || string(payload.GetData()) != charterJSON {
			t.Errorf("Charter %v (%v), want the Charter's payload byte for byte", a.GetCharter(), err)
		}
		r := a.GetResume()
		if a.GetName() != "Test" || a.GetTaskQueue() == "" || !proto.Equal(a.GetOrigin(), origin) || !proto.Equal(a.GetResult(), quit) ||
			!a.GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) {
			t.Errorf("Archive %v", a)
		}
		if r.GetPhase() != operantv1.Phase_PHASE_ASLEEP || r.GetWaiting() || r.GetLease() != nil || r.GetClose() != "wrap up" || !proto.Equal(r.GetResult(), quit) || r.GetAsleepSince() != nil {
			t.Errorf("Resume %v, want it asleep, not waiting, with no lease or clock, holding the Result and Close", r)
		}
		var closed *operantv1.OperantResult
		for _, report := range got.reports {
			if report.GetClosed() {
				closed = report
			}
		}
		if closed == nil || !proto.Equal(closed.GetResult(), quit) || closed.GetFrom() != workflowID {
			t.Errorf("signalled %v, want one that closes with the Result", got.reports)
		}
		if want := sandboxv1.LeaseReleaseSignalName + " to sandbox/sb-1"; !slices.Contains(got.log, want) {
			t.Errorf("sent %q, want %q", got.log, want)
		}
	})

	t.Run("success - Idle archives an Operant that has been asleep with a Result for that long", func(t *testing.T) {
		got := subsCase{replies: []*agentv1.CallModelOutput{quitReply("done")}, edit: closing("", 2*time.Hour)}.run(t)
		if got.err != nil || len(got.archives) != 1 {
			t.Fatalf("got %v and %d archives, want a completed run with one", got.err, len(got.archives))
		}
		if at := got.archives[0].GetArchivedAt().AsTime(); !at.Equal(closeStart.Add(2 * time.Hour)) {
			t.Errorf("archived at %v, want Idle after it fell asleep", at)
		}
		if got.archives[0].GetResume().GetIdle().AsDuration() != 2*time.Hour {
			t.Errorf("Resume %v, want Idle", got.archives[0].GetResume())
		}
	})

	t.Run("success - a Close ends an Operant with neither Close nor Idle as a cancel does", func(t *testing.T) {
		got := subsCase{origin: origin, replies: []*agentv1.CallModelOutput{quitReply("done")}, signals: []timed{closeAt(time.Hour)}}.run(t)
		if !temporal.IsCanceledError(got.err) || len(got.archives) != 0 {
			t.Errorf("got %v and %d archives, want cancelled with none", got.err, len(got.archives))
		}
		if last := got.reports[len(got.reports)-1]; last.GetFailed() != "cancelled" || last.GetClosed() {
			t.Errorf("signalled %v, want failed: cancelled", got.reports)
		}
	})

	t.Run("success - a run before close-v1 ignores a Close, and records no field", func(t *testing.T) {
		got := subsCase{replies: []*agentv1.CallModelOutput{quitReply("done")}, edit: closing("wrap up", time.Hour), beforeClose: true}.run(t)
		if len(got.archives) != 0 || got.resume == nil || got.resume.GetClose() != "" || got.resume.GetIdle() != nil || got.resume.GetAsleepSince() != nil {
			t.Errorf("got %d archives and %v, want a run that continues as new with neither field", len(got.archives), got.err)
		}
	})

	t.Run("success - the idle clock rides continue-as-new in asleep_since, and a resumed run closes when it is over", func(t *testing.T) {
		got := subsCase{replies: []*agentv1.CallModelOutput{quitReply("done")}, edit: closing("", 48*time.Hour)}.run(t)
		if got.resume == nil || !got.resume.GetAsleepSince().AsTime().Equal(closeStart) || got.resume.GetIdle().AsDuration() != 48*time.Hour {
			t.Fatalf("got %v and Resume %v, want one that continues as new with the clock's start", got.err, got.resume)
		}
		next := proto.Clone(got.resume).(*operantv1.Resume)
		next.AsleepSince = timestamppb.New(closeStart.Add(-47 * time.Hour))
		again := subsCase{edit: closing("", 48*time.Hour), resume: next}.run(t)
		if again.err != nil || len(again.archives) != 1 || !again.archives[0].GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) {
			t.Errorf("got %v and %v, want an archive an hour in", again.err, again.archives)
		}
	})
}

// The idle clock runs only while Asleep with a Result and none owed, and not
// while its own escalation, a sub's, or a request for a grant is open.
func TestOperant_IdleClock(t *testing.T) {
	const worker = "Test-1/Worker-1"
	tests := []struct {
		name string
		c    subsCase
		// pausedAt is a time the run must not have archived by, and wantAt when it does.
		wantAt time.Duration
	}{
		{
			name: "success - its own escalation pauses it, and an answer restarts it",
			c: subsCase{
				origin:  &operantv1.Origin{Delegator: delegatorID, Depth: 1},
				tools:   []agent.Toolset{Messaging},
				replies: []*agentv1.CallModelOutput{reply("", call("e1", "escalate", `{"text": "blocked"}`), call("q1", "quit", `{"reason": "done"}`)), quitReply("again")},
				signals: []timed{{at: 5 * time.Hour, name: MessageSignalName, arg: &operantv1.MessageInput{From: delegatorID, Text: "go on", Kind: operantv1.Kind_KIND_ANSWER}}},
			},
			wantAt: 7 * time.Hour,
		},
		{
			name: "success - a sub that escalated and has not closed pauses it, and its closing restarts it",
			c: subsCase{
				tools:   append(offerWorker(prefilledWorker), Messaging),
				replies: []*agentv1.CallModelOutput{reply("", call("s1", "start_worker", `{"scope": "asks"}`)), quitReply("started"), quitReply("noted")},
				signals: []timed{{at: 5 * time.Hour, name: ResultSignalName, arg: &operantv1.OperantResult{From: worker, Closed: true}}},
			},
			wantAt: 7 * time.Hour,
		},
		{
			name: "success - a sub's request for tokens pauses it, and the grant restarts it",
			c: subsCase{
				origin:  &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}},
				tools:   offerWorker(prefilledWorker),
				replies: []*agentv1.CallModelOutput{reply("", call("s1", "start_worker", `{"scope": "idle"}`)), quitReply("started")},
				signals: []timed{
					{at: time.Hour, name: BudgetRequestSignalName, arg: &operantv1.BudgetRequest{From: worker, Spent: 1}},
					{at: 5 * time.Hour, name: BudgetGrantSignalName, arg: &operantv1.BudgetGrant{From: delegatorID}},
				},
			},
			wantAt: 7 * time.Hour,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.c
			c.edit = closing("", 2*time.Hour)
			out := c.run(t)
			if out.err != nil || len(out.archives) != 1 {
				t.Fatalf("got %v and %d archives, want a completed run with one", out.err, len(out.archives))
			}
			if at := out.archives[0].GetArchivedAt().AsTime(); !at.Equal(closeStart.Add(tt.wantAt)) {
				t.Errorf("archived at %v, want %v: Idle after the pause ended", at.Sub(closeStart), tt.wantAt)
			}
		})
	}
}

func TestSub_Close(t *testing.T) {
	const worker = "Test-1/Worker-idle"
	check := func(closed *bool) func(workflow.Context) error {
		return func(ctx workflow.Context) error {
			sub, err := startWorker(ctx, "idle")
			if err != nil {
				return err
			}
			if err := sub.Close(ctx); err != nil {
				return err
			}
			*closed = true
			return nil
		}
	}
	t.Run("success - from close-v1 it signals Close and marks the sub closed at once", func(t *testing.T) {
		var closed bool
		got := subsCase{replies: []*agentv1.CallModelOutput{reply("", finish("done"))}, check: check(&closed)}.run(t)
		if !closed || !slices.Contains(got.log, CloseSignalName+" to "+worker) || slices.Contains(got.log, "cancel "+worker) {
			t.Errorf("sent %q, want Close to the sub and no cancel", got.log)
		}
		if got.resume == nil || !subsHeld(t, got.resume)[worker].GetClosed() {
			t.Errorf("Subs %v, want the sub closed", got.resume)
		}
	})
	t.Run("success - before close-v1 it request-cancels the sub", func(t *testing.T) {
		var closed bool
		got := subsCase{replies: []*agentv1.CallModelOutput{reply("", finish("done"))}, check: check(&closed), beforeClose: true}.run(t)
		if !closed || !slices.Contains(got.log, "cancel "+worker) || slices.Contains(got.log, CloseSignalName+" to "+worker) {
			t.Errorf("sent %q, want a cancel and no Close", got.log)
		}
	})
	t.Run("success - a sub that archives sends a closed Result, and the same key starts again", func(t *testing.T) {
		var restarted error
		got := subsCase{
			replies: []*agentv1.CallModelOutput{reply("", finish("done"))},
			check: func(ctx workflow.Context) error {
				if _, err := startWorker(ctx, "idle"); err != nil {
					return err
				}
				if err := workflow.Sleep(ctx, 2*time.Hour); err != nil {
					return err
				}
				_, restarted = startWorker(ctx, "idle")
				return nil
			},
			signals: []timed{{at: time.Hour, name: ResultSignalName, arg: &operantv1.OperantResult{From: worker, Closed: true, Result: &operantv1.Result{Quit: "wrapped"}}}},
		}.run(t)
		if restarted != nil {
			t.Errorf("a start under the closed sub's key failed: %v", restarted)
		}
		if got.resume == nil {
			t.Fatalf("want continue-as-new, got %v", got.err)
		}
		if s := subsHeld(t, got.resume)[worker]; s.GetClosed() != false || s.GetResult() != nil {
			t.Errorf("Sub %v, want the new start's open sub", s)
		}
	})
}

func TestArchiveKey(t *testing.T) {
	at := time.Date(2026, 3, 4, 5, 6, 7, 8, time.UTC)
	if got, want := ArchiveKey("Lead-1/Worker-a b", at), "Lead-1%2FWorker-a%20b/archive/2026-03-04T05:06:07.000000008Z"; got != want {
		t.Errorf("key %q, want %q", got, want)
	}
	if a, b := ArchiveKey("x", at), ArchiveKey("x", at.Add(time.Nanosecond)); a >= b {
		t.Errorf("keys %q and %q do not sort in time order", a, b)
	}
}

func TestArchives_WriteArchive(t *testing.T) {
	store := transcript.NewMemory()
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: "Lead-1/Worker-a"})
	operantv1.RegisterArchivesActivities(env, archives{store})
	first := &operantv1.Archive{Name: "Worker", ArchivedAt: timestamppb.New(closeStart), Result: &operantv1.Result{Quit: "one"}}
	second := &operantv1.Archive{Name: "Worker", ArchivedAt: timestamppb.New(closeStart.Add(time.Hour)), Result: &operantv1.Result{Quit: "two"}}
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context) ([]string, error) {
		var keys []string
		for _, in := range []*operantv1.Archive{first, second} {
			out, err := operantv1.WriteArchive(ctx, in)
			if err != nil {
				return nil, err
			}
			keys = append(keys, out.GetKey())
		}
		return keys, nil
	}, workflow.RegisterOptions{Name: "Writes"})
	env.ExecuteWorkflow("Writes")
	var keys []string
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if err := env.GetWorkflowResult(&keys); err != nil {
		t.Fatal(err)
	}
	listed, err := store.List(t.Context(), "Lead-1%2FWorker-a/archive/")
	if err != nil || !slices.Equal(listed, keys) || len(keys) != 2 || keys[0] == keys[1] {
		t.Fatalf("keys %q and listed %q (%v), want two, one per close", keys, listed, err)
	}
	for i, want := range []*operantv1.Archive{first, second} {
		data, err := store.Get(t.Context(), keys[i])
		got := &operantv1.Archive{}
		if err != nil || proto.Unmarshal(data, got) != nil || !proto.Equal(got, want) {
			t.Errorf("record %d is %v (%v), want %v", i, got, err, want)
		}
		if !strings.HasPrefix(keys[i], "Lead-1%2FWorker-a/archive/") {
			t.Errorf("key %q lacks the escaped ID's archive prefix", keys[i])
		}
	}
}

func TestOperant_CloseBudget(t *testing.T) {
	t.Run("success - a closing delegator charges a slice no sub reported back, whole, in its closed report", func(t *testing.T) {
		got := subsCase{
			origin:  &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}},
			tools:   offerWorker(prefilledWorker),
			replies: []*agentv1.CallModelOutput{reply("", call("s1", "start_worker", `{"scope": "idle"}`)), quitReply("started")},
			edit:    closing("wrap up", 0),
			signals: []timed{closeAt(time.Hour)},
		}.run(t)
		var closed *operantv1.OperantResult
		for _, r := range got.reports {
			if r.GetClosed() {
				closed = r
			}
		}
		const slice = budget / 2
		if got.err != nil || closed == nil || closed.GetSpent() != slice {
			t.Errorf("got %v and %v, want a closed report spending the slice, %d", got.err, got.reports, slice)
		}
		if s := got.archives[0].GetResume().GetSpend(); s.GetReserved() != 0 || len(s.GetSlices()) != 0 || s.GetSpent() != slice {
			t.Errorf("Archive spend %v, want the slice charged and none reserved", s)
		}
	})

	t.Run("success - a Close at a zero budget closes at once, not at the next run", func(t *testing.T) {
		got := subsCase{
			origin:  &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			replies: []*agentv1.CallModelOutput{spending(reply("", call("c1", "skill", `{"name": "review"}`)), overspent)},
			edit:    closing("wrap up", 0),
			signals: []timed{closeAt(time.Hour)},
		}.run(t)
		if got.err != nil || len(got.archives) != 1 || !got.archives[0].GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) {
			t.Errorf("got %v and %v, want an archive an hour in", got.err, got.archives)
		}
	})

	t.Run("success - a request a resumed run holds pauses the idle clock across continue-as-new, and a grant restarts it", func(t *testing.T) {
		resume := func() *operantv1.Resume {
			return &operantv1.Resume{
				Agent:  &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered()},
				Phase:  operantv1.Phase_PHASE_ASLEEP,
				Result: &operantv1.Result{Quit: "done"},
				Idle:   durationpb.New(2 * time.Hour),
				Spend:  &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Requested: true},
			}
		}
		origin := &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}}
		idling := closing("", 2*time.Hour)
		held := subsCase{origin: origin, resume: resume(), edit: idling}.run(t)
		if len(held.archives) != 0 || held.resume == nil || !held.resume.GetSpend().GetRequested() || held.resume.GetAsleepSince() != nil {
			t.Errorf("got %v, %d archives and Resume %v, want the pause held through continue-as-new", held.err, len(held.archives), held.resume)
		}
		// A funded turn is not a grant: the request is still held.
		worked := subsCase{
			origin: origin, resume: resume(), edit: idling,
			replies: []*agentv1.CallModelOutput{quitReply("again")},
			signals: []timed{{at: time.Hour, name: MessageSignalName, arg: &operantv1.MessageInput{From: "alice", Text: "once more"}}},
		}.run(t)
		if len(worked.archives) != 0 || worked.resume == nil || !worked.resume.GetSpend().GetRequested() {
			t.Errorf("got %v and %d archives, want the request held through a funded turn", worked.err, len(worked.archives))
		}
		again := subsCase{
			origin: origin, resume: held.resume, edit: idling,
			signals: []timed{{at: 5 * time.Hour, name: BudgetGrantSignalName, arg: &operantv1.BudgetGrant{From: "alice", Tokens: granted}}},
		}.run(t)
		if len(again.archives) != 1 || !again.archives[0].GetArchivedAt().AsTime().Equal(closeStart.Add(7*time.Hour)) {
			t.Errorf("got %v and %v, want an archive two hours after the grant", again.err, again.archives)
		}
	})
}
