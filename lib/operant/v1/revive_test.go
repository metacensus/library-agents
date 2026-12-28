package operant

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// reviveRecord is the archive record of workflowID closed days before closeStart, holding
// the ledger and grant a revival must carry and never show its Agent.
func reviveRecord(t *testing.T, days int, edit func(*operantv1.Archive)) *operantv1.Archive {
	t.Helper()
	charter := &anypb.Any{}
	if err := anypb.MarshalFrom(charter, &commonpb.Payload{
		Metadata: map[string][]byte{converter.MetadataEncoding: []byte(converter.MetadataEncodingProtoJSON)},
		Data:     []byte(charterJSON),
	}, proto.MarshalOptions{}); err != nil {
		t.Fatal(err)
	}
	held := &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{{CallId: "c0", Tool: "ledger-marker-tool"}}}
	at := closeStart.Add(-time.Duration(days) * 24 * time.Hour)
	record := &operantv1.Archive{
		Name: "Test", Charter: charter, TaskQueue: "operant", ArchivedAt: timestamppb.New(at),
		Origin: &operantv1.Origin{Delegator: delegatorID, Depth: 2, Start: 3, Budget: &operantv1.Budget{Tokens: 9000}},
		Result: &operantv1.Result{Quit: "done"},
		Resume: &operantv1.Resume{
			Agent: &agentv1.State{
				Provider: "test", Model: "claude-old", Tools: agent.Def{Tools: []agent.Toolset{agent.Command}}.Offered(),
				Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}},
				Session: map[string]*anypb.Any{LedgerKey: wrapped(held), GrantKey: wrapped(papersGrant)},
			},
			Phase: operantv1.Phase_PHASE_ASLEEP, Result: &operantv1.Result{Quit: "done"}, Held: true,
			Escalation: &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, Text: "stuck"},
			Close:      "wrap up",
		},
	}
	if edit != nil {
		edit(record)
	}
	return record
}

// store holds record under its key.
func store(t *testing.T, record *operantv1.Archive) transcript.Store {
	t.Helper()
	s := transcript.NewMemory()
	data, err := proto.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Put(t.Context(), ArchiveKey(workflowID, record.GetArchivedAt().AsTime()), data); err != nil {
		t.Fatal(err)
	}
	return s
}

// revived is what Revive started: its options and the Resume and Origin it sent.
type revived struct {
	options client.StartWorkflowOptions
	resume  *operantv1.Resume
	origin  *operantv1.Origin
	raw     *commonpb.Payload
}

// revive runs Revive over record, and reports what it started where it started one.
func revive(t *testing.T, record *operantv1.Archive, opts ReviveOptions, startErr error) (revived, string, error) {
	t.Helper()
	var got revived
	run := &mocks.WorkflowRun{}
	run.On("GetRunID").Return("run-2")
	c := &mocks.Client{}
	c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "Test", mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			got.options = args.Get(1).(client.StartWorkflowOptions)
			got.raw = args.Get(3).(converter.RawValue).Payload()
			got.resume = proto.CloneOf(args.Get(4).(*operantv1.Resume))
			if origin, ok := args.Get(5).(*operantv1.Origin); ok {
				got.origin = origin
			}
		}).Return(run, startErr).Maybe()
	runID, err := Revive(t.Context(), c, store(t, record), workflowID, opts)
	c.AssertNotCalled(t, "DescribeWorkflow", mock.Anything, mock.Anything, mock.Anything)
	return got, runID, err
}

func TestRevive(t *testing.T) {
	t.Run("success - starts the record's definition on its task queue under the same ID, as a root, with its Resume and the Message", func(t *testing.T) {
		record := reviveRecord(t, 41, nil)
		got, runID, err := revive(t, record, ReviveOptions{Text: "pick it up", From: "alice"}, nil)
		if err != nil || runID != "run-2" {
			t.Fatalf("Revive = %q, %v, want run-2", runID, err)
		}
		o := got.options
		if o.ID != workflowID || o.TaskQueue != "operant" || o.WorkflowIDReusePolicy != enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE ||
			o.WorkflowIDConflictPolicy != enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL || !o.WorkflowExecutionErrorWhenAlreadyStarted {
			t.Errorf("started %+v, want the record's ID and queue, duplicates allowed and a running ID refused", o)
		}
		if string(got.raw.GetData()) != charterJSON {
			t.Errorf("Charter %s, want the recorded one byte for byte", got.raw.GetData())
		}
		if want := (&operantv1.Origin{Depth: 2, Budget: &operantv1.Budget{Tokens: 9000}}); !proto.Equal(got.origin, want) {
			t.Errorf("Origin %v, want the archived depth and budget with no delegator", got.origin)
		}
		r := got.resume
		if !r.GetRevivedFrom().AsTime().Equal(record.GetArchivedAt().AsTime()) || r.GetHeld() || r.GetEscalation() != nil {
			t.Errorf("Resume %v, want revived_from the record's time, nothing held and no escalation", r)
		}
		want := &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: "alice", Text: "pick it up"}
		if n := len(r.GetEntries()); n != 1 || !proto.Equal(r.GetEntries()[0], want) {
			t.Errorf("entries %v, want the Message alone", r.GetEntries())
		}
		if !proto.Equal(r.GetAgent(), record.GetResume().GetAgent()) || !proto.Equal(r.GetResult(), record.GetResult()) {
			t.Errorf("Resume %v, want the record's Agent and Result", r)
		}
		if record.GetResume().GetRevivedFrom() != nil || !record.GetResume().GetHeld() {
			t.Errorf("the record was edited: %v", record.GetResume())
		}
	})

	t.Run("success - a record of a root with no budget starts with no Origin, and a Message from no one is the operator's", func(t *testing.T) {
		got, _, err := revive(t, reviveRecord(t, 1, func(a *operantv1.Archive) { a.Origin = nil }), ReviveOptions{Text: "go"}, nil)
		if err != nil || got.origin != nil || got.resume.GetEntries()[0].GetFrom() != "operator" {
			t.Errorf("got %v, Origin %v and entries %v", err, got.origin, got.resume.GetEntries())
		}
	})

	tests := []struct {
		name     string
		edit     func(*operantv1.Archive)
		startErr error
		want     error
	}{
		{name: "error - a one-shot Operant's record", edit: func(a *operantv1.Archive) { a.Resume.OneShot = true }, want: ErrOneShot},
		{
			name: "error - a transcript whose pages are gone",
			edit: func(a *operantv1.Archive) {
				a.Resume.Agent.Transcript = &agentv1.TranscriptRef{Id: "Test-1/run-1", Length: 2, Head: "ab12"}
			},
			want: ErrTranscriptGone,
		},
		{name: "error - an ID that is running", startErr: serviceerror.NewWorkflowExecutionAlreadyStarted("started", workflowID, "run-1"), want: ErrReviveRunning},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, runID, err := revive(t, reviveRecord(t, 1, tt.edit), ReviveOptions{}, tt.startErr)
			if !errors.Is(err, tt.want) || runID != "" {
				t.Errorf("Revive = %q, %v, want %v", runID, err, tt.want)
			}
		})
	}

	t.Run("error - an ID with no record is NotArchived, and nothing is started", func(t *testing.T) {
		c := &mocks.Client{}
		_, err := Revive(t.Context(), c, transcript.NewMemory(), workflowID, ReviveOptions{})
		if !errors.Is(err, ErrNotArchived) {
			t.Errorf("err = %v, want ErrNotArchived", err)
		}
		c.AssertNotCalled(t, "ExecuteWorkflow", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("error - a start that fails for another cause is returned as it is", func(t *testing.T) {
		boom := errors.New("unavailable")
		if _, _, err := revive(t, reviveRecord(t, 1, nil), ReviveOptions{}, boom); !errors.Is(err, boom) || errors.Is(err, ErrReviveRunning) {
			t.Errorf("err = %v, want %v", err, boom)
		}
	})
}

func TestAgo(t *testing.T) {
	tests := map[time.Duration]string{
		30 * time.Second: "moments ago", time.Minute: "1 minute ago", 90 * time.Minute: "1 hour ago",
		5 * time.Hour: "5 hours ago", 24 * time.Hour: "1 day ago", 41*24*time.Hour + time.Hour: "41 days ago",
	}
	for d, want := range tests {
		if got := ago(d); got != want {
			t.Errorf("ago(%v) = %q, want %q", d, got, want)
		}
	}
}

// revivedRun is a revival of a record closed days ago, started through Revive, run in subsCase's environment.
func revivedRun(t *testing.T, days int, edit func(*testOperant), record func(*operantv1.Archive), replies []*agentv1.CallModelOutput, signals ...timed) subsRun {
	t.Helper()
	got, _, err := revive(t, reviveRecord(t, days, record), ReviveOptions{Text: "pick it up", From: "alice"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return subsCase{resume: got.resume, origin: got.origin, edit: edit, replies: replies, signals: signals}.run(t)
}

func TestOperant_Revived(t *testing.T) {
	quit := []*agentv1.CallModelOutput{quitReply("again")}
	// placed is the definition that delivers the grant the record holds, then edit.
	placed := func(edit func(*testOperant)) func(*testOperant) {
		return func(op *testOperant) {
			placing(op)
			edit(op)
		}
	}

	t.Run("success - a record 41 days old revives on a new sandbox that restages its files, and the Agent reads them in order, told how long it was away", func(t *testing.T) {
		got := revivedRun(t, 41, placing, nil, quit)
		if got.err == nil || got.resume == nil {
			t.Fatalf("got %v, want a run that sleeps and continues as new", got.err)
		}
		if want := []string{paperPath}; !slices.Equal(got.fetched, want) {
			t.Errorf("staged %v, want the recorded grant's assets %v", got.fetched, want)
		}
		if len(got.heard) != 1 {
			t.Fatalf("the run made %d model calls, want 1", len(got.heard))
		}
		said := said(got.heard[0].GetContext())
		var at []int
		for _, line := range []string{
			"This is a new sandbox: the last was released, or had closed, and what you left in it is gone.",
			"You were archived 41 days ago; the files placed for you are back.",
			"Message from alice:\npick it up",
		} {
			i := strings.Index(said, line)
			if i < 0 {
				t.Fatalf("the Agent reads %q, want %q", said, line)
			}
			at = append(at, i)
		}
		if !slices.IsSorted(at) {
			t.Errorf("the Agent reads %q, want the new sandbox, the time away, then the Message", said)
		}
		if !strings.Contains(said, "You are an author.") {
			t.Errorf("the Agent's context %q lacks its own", said)
		}
		if got.sideEffects != 1 {
			t.Errorf("recorded %d SideEffects, want the one the revival makes", got.sideEffects)
		}
		if len(got.reports) != 0 || len(got.archives) != 0 {
			t.Errorf("signalled %v and archived %d times: a revived run is a root that was not closed", got.reports, len(got.archives))
		}
	})

	t.Run("success - no input to the revived Agent carries the archived ledger or grant", func(t *testing.T) {
		got := revivedRun(t, 41, placing, nil, quit)
		if len(got.heard) != 1 {
			t.Fatalf("the run made %d model calls, want 1", len(got.heard))
		}
		for _, in := range got.heard {
			text := prototext.Format(in)
			for _, secret := range append([]string{"ledger-marker-tool"}, grantMarks...) {
				if strings.Contains(text, secret) {
					t.Errorf("a model call carries %q: %s", secret, text)
				}
			}
		}
		session := got.resume.GetAgent().GetSession()
		if session[LedgerKey] == nil || heldGrant(t, got.resume) == nil || !proto.Equal(heldGrant(t, got.resume), papersGrant) {
			t.Errorf("the next run's Session holds %v, want the archived ledger and grant", session)
		}
	})

	t.Run("success - a revival without assets is told only the time", func(t *testing.T) {
		got := revivedRun(t, 3, nil, func(a *operantv1.Archive) { delete(a.Resume.Agent.Session, GrantKey) }, quit)
		if text := said(got.heard[0].GetContext()); !strings.Contains(text, "You were archived 3 days ago.\n") || len(got.fetched) != 0 {
			t.Errorf("the Agent reads %q after staging %v", text, got.fetched)
		}
	})

	t.Run("success - the revived run picks its model, tools, Close and Idle again from the running definition, and its next run carries them", func(t *testing.T) {
		edit := placed(func(op *testOperant) { op.Close, op.Idle = "wrap up again", 0 })
		got := revivedRun(t, 41, edit, func(a *operantv1.Archive) { a.Resume.Close, a.Resume.Idle = "wrap up", durationpb.New(2*time.Hour) }, quit)
		if got.resume == nil {
			t.Fatalf("got %v, want a run that continues as new", got.err)
		}
		want := definition()
		if got.heard[0].GetModel() != want.Agent.Model || got.resume.GetAgent().GetModel() != want.Agent.Model {
			t.Errorf("model %q then %q, want %q", got.heard[0].GetModel(), got.resume.GetAgent().GetModel(), want.Agent.Model)
		}
		names := func(tools []*agentv1.Tool) (n []string) {
			for _, tool := range tools {
				n = append(n, tool.GetName())
			}
			return n
		}
		if !slices.Equal(names(got.heard[0].GetTools().GetTools()), names(append(want.Agent.Offered().GetTools(), stopTools[*agentv1.Instructions](false)...))) {
			t.Errorf("tools %v, want the definition's offering then finish and quit", names(got.heard[0].GetTools().GetTools()))
		}
		if got.resume.GetClose() != "wrap up again" || got.resume.GetIdle() != nil || got.resume.GetRevivedFrom() != nil {
			t.Errorf("next Resume holds Close %q, Idle %v and revived_from %v, want the definition's Close, no Idle and no revival", got.resume.GetClose(), got.resume.GetIdle(), got.resume.GetRevivedFrom())
		}
	})

	t.Run("success - a revived run closes again as the root it is: it archives with the Origin it was given and tells no one", func(t *testing.T) {
		edit := placed(func(op *testOperant) { op.Close = "wrap up" })
		got := revivedRun(t, 41, edit, nil, []*agentv1.CallModelOutput{quitReply("again"), reply("noted")}, closeAt(time.Hour))
		if got.err != nil || len(got.archives) != 1 {
			t.Fatalf("got %v and %d archives, want a completed run with one", got.err, len(got.archives))
		}
		if want := (&operantv1.Origin{Depth: 2, Budget: &operantv1.Budget{Tokens: 9000}}); !proto.Equal(got.archives[0].GetOrigin(), want) || len(got.reports) != 0 {
			t.Errorf("archived Origin %v and signalled %v, want the archived depth and budget, and no report", got.archives[0].GetOrigin(), got.reports)
		}
	})

	t.Run("error - a definition that names another provider fails the run as ProviderChanged before any model call", func(t *testing.T) {
		got := revivedRun(t, 41, placed(func(op *testOperant) { op.Agent.Provider = "other" }), nil, nil)
		var app *temporal.ApplicationError
		if !errors.As(got.err, &app) || app.Type() != ProviderChangedType || len(got.heard) != 0 {
			t.Errorf("got %v after %d calls, want ProviderChanged and none", got.err, len(got.heard))
		}
	})

	t.Run("success - a resume that is not a revival records nothing at its start", func(t *testing.T) {
		resume := reviveRecord(t, 1, nil).GetResume()
		delete(resume.Agent.Session, GrantKey)
		resume.Held = false
		resume.Entries = []*operantv1.Entry{message("again")}
		got := subsCase{resume: resume, replies: quit}.run(t)
		if got.sideEffects != 0 {
			t.Errorf("recorded %d SideEffects, want none", got.sideEffects)
		}
	})
}
