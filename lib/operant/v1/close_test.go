package operant

import (
	"errors"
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
			origin: origin, replies: []*agentv1.CallModelOutput{quitReply("done"), reply("noted")},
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
		got := subsCase{replies: []*agentv1.CallModelOutput{quitReply("done"), reply("noted")}, edit: closing("", 2*time.Hour)}.run(t)
		if got.err != nil || len(got.archives) != 1 {
			t.Fatalf("got %v and %d archives, want a completed run with one", got.err, len(got.archives))
		}
		if at := got.archives[0].GetArchivedAt().AsTime(); !at.Equal(closeStart.Add(2 * time.Hour)) {
			t.Errorf("archived at %v, want Idle after it fell asleep", at)
		}
		if len(got.heard) != 2 || !strings.HasSuffix(said(got.heard[1].GetContext()), closingNotice) {
			t.Errorf("heard %v, want a wrap-up call ending on the notice alone", got.heard)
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
		again := subsCase{edit: closing("", 48*time.Hour), resume: next, replies: []*agentv1.CallModelOutput{reply("noted")}}.run(t)
		if again.err != nil || len(again.archives) != 1 || !again.archives[0].GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) {
			t.Errorf("got %v and %v, want an archive an hour in", again.err, again.archives)
		}
		if len(again.heard) != 1 || !strings.Contains(said(again.heard[0].GetContext()), "This is a new sandbox") {
			t.Errorf("heard %v, want one wrap-up turn on a new sandbox", again.heard)
		}
	})
}

// A first run of a definition that sets neither Close nor Idle asks for the
// same commands as the same run before close-v1, beyond the version markers.
func TestOperant_NoCloseNoIdleAddsNoCommand(t *testing.T) {
	run := func(before bool) subsRun {
		return subsCase{
			replies:     []*agentv1.CallModelOutput{quitReply("done")},
			edit:        func(op *testOperant) { op.Close, op.Idle = "", 0 },
			beforeClose: before, beforeClosing: before, beforeRevive: before,
		}.run(t)
	}
	before, now := run(true), run(false)
	for _, change := range []string{closeChange, closingChange, reviveChange} {
		if got := before.versions[change]; got != workflow.DefaultVersion {
			t.Errorf("the run before close-v1 read %s at version %d, want the default", change, got)
		}
		if got := now.versions[change]; got != 1 {
			t.Errorf("the run read %s at version %d, want 1", change, got)
		}
	}
	if (before.err == nil) != (now.err == nil) {
		t.Errorf("ended with %v, want %v as before close-v1", now.err, before.err)
	}
	if len(before.commands) == 0 {
		t.Fatal("the run before close-v1 asked for no commands")
	}
	if !slices.Equal(now.commands, before.commands) {
		t.Errorf("commands %q, want those before close-v1: %q", now.commands, before.commands)
	}
	if !slices.Equal(now.log, before.log) {
		t.Errorf("signals %q, want those before close-v1: %q", now.log, before.log)
	}
	if now.sideEffects != before.sideEffects || len(now.archives) != 0 {
		t.Errorf("recorded %d SideEffects and %d archives, want %d and none", now.sideEffects, len(now.archives), before.sideEffects)
	}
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
			c.replies = append(slices.Clone(c.replies), reply("noted"))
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
			replies: []*agentv1.CallModelOutput{reply("", call("s1", "start_worker", `{"scope": "idle"}`)), quitReply("started"), reply("noted")},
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
		if len(got.heard) != 1 {
			t.Errorf("made %d model calls, want the one before the close and no wrap-up turn", len(got.heard))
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
			replies: []*agentv1.CallModelOutput{reply("noted")},
			signals: []timed{{at: 5 * time.Hour, name: BudgetGrantSignalName, arg: &operantv1.BudgetGrant{From: "alice", Tokens: granted}}},
		}.run(t)
		if len(again.archives) != 1 || !again.archives[0].GetArchivedAt().AsTime().Equal(closeStart.Add(7*time.Hour)) {
			t.Errorf("got %v and %v, want an archive two hours after the grant", again.err, again.archives)
		}
	})
}

// The wrap-up turn a closed run takes before it archives.
func TestOperant_WrapUp(t *testing.T) {
	origin := &operantv1.Origin{Delegator: delegatorID, Depth: 1}
	skill := call("c1", "skill", `{"name": "review"}`)
	const read = "Read the diff first."
	stands := func(ctx workflow.Context) error { return nil }
	// archivedOnce is the one archive of a run that completed, and what its Agent read.
	archivedOnce := func(t *testing.T, got subsRun) (*operantv1.Archive, string) {
		t.Helper()
		if got.err != nil || len(got.archives) != 1 {
			t.Fatalf("got %v and %d archives, want a completed run with one", got.err, len(got.archives))
		}
		a := got.archives[0]
		return a, said(conversation(a.GetResume().GetAgent()))
	}
	notice := closingNotice + "\n" + "wrap up"

	t.Run("success - an asleep run wakes into Closing, takes its lease and one call whose tool calls run, and archives", func(t *testing.T) {
		got := subsCase{
			origin: origin, check: stands, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
			replies: []*agentv1.CallModelOutput{reply("", finish("done")), reply("", skill)},
		}.run(t)
		a, read1 := archivedOnce(t, got)
		if !proto.Equal(a.GetResult(), finished("done")) || !a.GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) {
			t.Errorf("Archive %v, want the Result before, an hour in", a)
		}
		if len(got.heard) != 2 || !strings.Contains(said(got.heard[1].GetContext()), "This is the same sandbox you left") || !strings.HasSuffix(said(got.heard[1].GetContext()), notice) {
			t.Errorf("heard %v, want one wrap-up call on the sandbox it left, the notice last", got.heard)
		}
		if !strings.Contains(read1, read) {
			t.Errorf("the Agent read %q, want its skill call run", read1)
		}
		if !slices.Contains(got.log, sandboxv1.LeaseRequestSignalName+" to sandbox/sb-1") {
			t.Errorf("sent %q, want a lease requested on sb-1", got.log)
		}
	})

	t.Run("success - a finish that passes is the Result archived and signalled", func(t *testing.T) {
		got := subsCase{
			origin: origin, check: stands, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
			replies: []*agentv1.CallModelOutput{reply("", finish("done")), spending(reply("", finish("wrapped")), spentAgain)},
		}.run(t)
		a, _ := archivedOnce(t, got)
		if !proto.Equal(a.GetResult(), finished("wrapped")) {
			t.Errorf("Archive Result %v, want the wrap-up's", a.GetResult())
		}
		last := got.reports[len(got.reports)-1]
		if !last.GetClosed() || !proto.Equal(last.GetResult(), finished("wrapped")) {
			t.Errorf("signalled %v, want it to end with the closed Result", got.reports)
		}
		if n := slices.IndexFunc(got.reports, func(r *operantv1.OperantResult) bool { return proto.Equal(r.GetResult(), finished("wrapped")) }); n != len(got.reports)-1 {
			t.Errorf("signalled %v, want the wrap-up's Result once, in the closed report", got.reports)
		}
		if a.GetResume().GetSpend().GetSpent() != tokens(spentAgain) || last.GetSpent() != tokens(spentAgain) {
			t.Errorf("Archive spent %d and report %d, want the wrap-up call's %d", a.GetResume().GetSpend().GetSpent(), last.GetSpent(), tokens(spentAgain))
		}
	})

	t.Run("success - a finish that fails its stages leaves the Result before, and its findings reach no one", func(t *testing.T) {
		var runs int
		got := subsCase{
			origin: origin, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
			check: func(workflow.Context) error {
				if runs++; runs > 1 {
					return temporal.NewNonRetryableApplicationError("not good", "Gate", nil)
				}
				return nil
			},
			replies: []*agentv1.CallModelOutput{reply("", finish("done")), reply("", finish("wrapped"))},
		}.run(t)
		a, _ := archivedOnce(t, got)
		if !proto.Equal(a.GetResult(), finished("done")) || len(a.GetResume().GetEntries()) != 0 || len(got.heard) != 2 {
			t.Errorf("Archive %v after %d calls, want the Result before and no entry held", a, len(got.heard))
		}
		if c := a.GetResume().GetConcluding(); c.GetAttempt() != 0 || c.GetConclusions() != 1 {
			t.Errorf("Archive concluding %v, want the state the first conclusion left", c)
		}
	})

	t.Run("success - a quit is dropped, and the Result before stands", func(t *testing.T) {
		got := subsCase{
			origin: origin, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
			replies: []*agentv1.CallModelOutput{quitReply("done"), quitReply("late")},
		}.run(t)
		if a, _ := archivedOnce(t, got); a.GetResult().GetQuit() != "done" {
			t.Errorf("Archive Result %v, want the quit before", a.GetResult())
		}
	})

	t.Run("success - a Close while Working waits for the turn in flight, then the wrap-up follows it on the lease held", func(t *testing.T) {
		got := subsCase{
			origin: origin, edit: closing("wrap up", 0),
			replies: []*agentv1.CallModelOutput{reply("", skill), reply("noted")},
			during: func(n int, signal func(string, any)) {
				if n == 1 {
					signal(CloseSignalName, nil)
				}
			},
		}.run(t)
		a, all := archivedOnce(t, got)
		if a.GetResult() != nil || !strings.Contains(all, read) || len(got.heard) != 2 || !strings.HasSuffix(said(got.heard[1].GetContext()), notice) {
			t.Errorf("Archive %v after %d calls reading %q, want the turn in flight answered, then the wrap-up", a, len(got.heard), all)
		}
		if strings.Contains(said(got.heard[1].GetContext()), "new sandbox") {
			t.Errorf("the wrap-up read %q, want the lease held, not a new sandbox", said(got.heard[1].GetContext()))
		}
	})

	t.Run("success - a Close while Concluding waits for the conclusion to end", func(t *testing.T) {
		got := subsCase{
			origin: origin, edit: closing("wrap up", 0), signals: []timed{closeAt(30 * time.Minute)},
			check: func(ctx workflow.Context) error {
				return workflow.Sleep(ctx, time.Hour)
			},
			replies: []*agentv1.CallModelOutput{reply("", finish("done")), reply("noted")},
		}.run(t)
		a, _ := archivedOnce(t, got)
		if !proto.Equal(a.GetResult(), finished("done")) || !a.GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) || len(got.heard) != 2 {
			t.Errorf("Archive %v after %d calls, want the conclusion's Result, archived as it ended", a, len(got.heard))
		}
	})

	t.Run("success - a second Close while closing is dropped", func(t *testing.T) {
		got := subsCase{
			origin: origin, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
			replies: []*agentv1.CallModelOutput{quitReply("done"), reply("noted")},
			during: func(n int, signal func(string, any)) {
				if n == 2 {
					signal(CloseSignalName, nil)
				}
			},
		}.run(t)
		archivedOnce(t, got)
		if len(got.heard) != 2 {
			t.Errorf("made %d calls, want the one wrap-up turn", len(got.heard))
		}
	})

	t.Run("success - a relet that fails archives at once with the Result before", func(t *testing.T) {
		var prepares int
		got := subsCase{
			origin: origin, signals: []timed{closeAt(time.Hour), {at: time.Hour, name: MessageSignalName, arg: &operantv1.MessageInput{From: "alice", Text: "once more"}}},
			edit: func(op *testOperant) {
				closing("wrap up", 0)(op)
				op.PrepareWarm = true
				op.Prepare = func(workflow.Context, *agentv1.Task, *sandboxv1.Handle) error {
					if prepares++; prepares > 1 {
						return errors.New("prepare failed")
					}
					return nil
				}
			},
			replies: []*agentv1.CallModelOutput{quitReply("done")},
		}.run(t)
		a, _ := archivedOnce(t, got)
		if a.GetResult().GetQuit() != "done" || !a.GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) || len(got.heard) != 1 {
			t.Errorf("Archive %v after %d calls, want the Result before, an hour in, and no wrap-up call", a, len(got.heard))
		}
		if e := a.GetResume().GetEntries(); len(e) == 0 || e[len(e)-1].GetText() != "once more" {
			t.Errorf("Archive entries %v, want the Message the Agent never read kept", e)
		}
	})

	t.Run("success - a finish its checks refuse leaves the Result before, and no conclusion runs", func(t *testing.T) {
		got := subsCase{
			origin: origin, edit: func(op *testOperant) {
				closing("wrap up", 0)(op)
				op.Conclude = reviewed().Conclude
			}, signals: []timed{closeAt(time.Hour)},
			replies: []*agentv1.CallModelOutput{quitReply("done"), reply("", declining("wrapped", "nope", "no"))},
		}.run(t)
		a, all := archivedOnce(t, got)
		if a.GetResult().GetQuit() != "done" || !strings.Contains(all, "names no standing finding") || a.GetResume().GetConcluding().GetConclusions() != 0 {
			t.Errorf("Archive %v reading %q, want the Result before and the decline refused", a, all)
		}
	})

	budgeted := &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}}
	t.Run("success - a call the provider refuses at its limit archives at once with the Result before", func(t *testing.T) {
		got := subsCase{
			origin: budgeted, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
			replies: []*agentv1.CallModelOutput{quitReply("done"), reply("noted")}, refuseAt: 2,
		}.run(t)
		a, _ := archivedOnce(t, got)
		if a.GetResult().GetQuit() != "done" || a.GetResume().GetSpend().GetRequested() {
			t.Errorf("Archive %v, want the Result before, no grant requested", a)
		}
	})

	t.Run("success - a run waiting at the provider's limit archives at once on a Close", func(t *testing.T) {
		got := subsCase{
			origin: budgeted, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)},
			replies: []*agentv1.CallModelOutput{reply("noted")}, refuseAt: 1,
		}.run(t)
		a, _ := archivedOnce(t, got)
		if a.GetResult() != nil || !a.GetArchivedAt().AsTime().Equal(closeStart.Add(time.Hour)) || len(got.heard) != 1 {
			t.Errorf("Archive %v after %d calls, want one an hour in, with no turn after the refused call", a, len(got.heard))
		}
	})

	t.Run("success - a run before closing-v1 archives with no turn", func(t *testing.T) {
		got := subsCase{
			origin: origin, edit: closing("wrap up", 0), signals: []timed{closeAt(time.Hour)}, beforeClosing: true,
			replies: []*agentv1.CallModelOutput{quitReply("done")},
		}.run(t)
		if a, _ := archivedOnce(t, got); a.GetResult().GetQuit() != "done" || len(got.heard) != 1 {
			t.Errorf("Archive %v after %d calls, want one with no wrap-up call", a, len(got.heard))
		}
	})
}
