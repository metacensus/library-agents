//go:build integration

package e2e

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/transcript/v1/s3store"
)

const (
	closeNotice = "You are closing: write down what a later session needs."
	// idleAfter leaves the test time to read the Result before the run closes itself.
	idleAfter = 15 * time.Second
	away      = 41 * 24 * time.Hour
)

func closingOperant() operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	op := grantedOperant("granted-closing", "papers-read")
	op.Close, op.Idle = closeNotice, idleAfter
	return op
}

// TestClosing_AnIdleOperantArchivesAndIsRevivedAfterTemporalForgotIt holds the Closing Epic's Done when.
func TestClosing_AnIdleOperantArchivesAndIsRevivedAfterTemporalForgotIt(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	grantedData(t, s)
	objects := s.ObjectStore()
	store, err := s3store.New(s3store.Config{Endpoint: objects.Endpoint, Bucket: "transcripts", AccessKeyID: objects.AccessKeyID, SecretAccessKey: objects.SecretAccessKey})
	if err != nil {
		t.Fatal(err)
	}
	id := t.Name()
	run := s.Operant("granted-closing", &agentv1.Task{Scope: "p-17"},
		harness.Sh("cat paper.pdf schema.json"), harness.Done(),
		harness.Done(),
		harness.Sh("cat paper.pdf schema.json"), harness.Done(),
		harness.Done(),
	)
	if printed, _ := harness.Cut(run.ToolOutputs()[0]); printed != "the paper's bytes\n{\"the\": \"schema\"}\n" {
		t.Fatalf("the first run read %q, want its placed files", printed)
	}
	first := run.SandboxID()

	// Idle closes it: the wrap-up turn, then the archive, then completion.
	ctx, cancel := context.WithTimeout(t.Context(), 2*harness.WaitLimit)
	defer cancel()
	if err := s.Temporal().GetWorkflow(ctx, id, "").Get(ctx, nil); err != nil {
		t.Fatalf("the idle Operant ended with %v, want it complete", err)
	}
	closedByIdle(t, history(t, s.Temporal(), id))
	wrapUp := run.Context()
	if !slices.ContainsFunc(wrapUp.GetMessages(), func(m *agentv1.Message) bool { return strings.Contains(m.GetContent(), closeNotice) }) {
		t.Errorf("the Agent's wrap-up turn did not read %q: %v", closeNotice, wrapUp)
	}
	archive, err := operant.LatestArchive(ctx, store, id)
	if err != nil {
		t.Fatalf("a closed Operant left no archive record: %v", err)
	}

	if _, err := s.Temporal().WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{
		Namespace: "default", WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id},
	}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(harness.WaitLimit); ; time.Sleep(500 * time.Millisecond) {
		_, err := s.Temporal().DescribeWorkflow(ctx, id, "")
		var gone *serviceerror.NotFound
		if errors.As(err, &gone) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the closed execution was not deleted: %v", err)
		}
	}
	var kept agentv1.Instructions
	if err := archive.GetResult().GetOutput().UnmarshalTo(&kept); err != nil || kept.GetText() != "step 1" {
		t.Errorf("the archive holds the Result %v (%v), want the wrap-up's, step 1", archive.GetResult(), err)
	}
	old := proto.CloneOf(archive)
	old.ArchivedAt = timestamppb.New(archive.GetArchivedAt().AsTime().Add(-away))
	data, err := proto.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	key := operant.ArchiveKey(id, old.GetArchivedAt().AsTime())
	if err := store.Put(ctx, key, data); err != nil {
		t.Fatal(err)
	}
	// The store is write-once: the re-dated record is the latest once the original's key is removed.
	was := operant.ArchiveKey(id, archive.GetArchivedAt().AsTime())
	if _, err := objects.MC(ctx, "rm", "local/transcripts/"+was); err != nil {
		t.Fatal(err)
	}
	if kept, err := operant.LatestArchive(ctx, store, id); err != nil || !kept.GetArchivedAt().AsTime().Equal(old.GetArchivedAt().AsTime()) {
		t.Fatalf("the latest archive is %v (%v), want the one dated %s", kept.GetArchivedAt(), err, old.GetArchivedAt().AsTime())
	}

	if _, err := operant.Revive(ctx, s.Temporal(), store, id, operant.ReviveOptions{Text: "Which paper did you read?"}); err != nil {
		t.Fatal(err)
	}
	run.Resumed(2) // the first run's step and its wrap-up
	answered := run.ToolOutputs()
	if printed, status := harness.Cut(answered[0]); answered[0].GetError() || printed != "the paper's bytes\n{\"the\": \"schema\"}\n" || !strings.HasPrefix(status, "[exited 0 ") {
		t.Errorf("the revived run read %v, want its placed files restaged", answered[0])
	}
	if ids := grants(t, s, id); len(ids) == 0 || slices.Contains(ids, first) {
		t.Errorf("the revived run held sandboxes %v, want one new, not %s", ids, first)
	}

	messages := run.Context().GetMessages()
	closed := wrapUp.GetMessages()
	if len(messages) < len(closed) || !slices.EqualFunc(messages[:len(closed)], closed, func(a, b *agentv1.Message) bool { return proto.Equal(a, b) }) {
		t.Errorf("the revived run's context does not begin with the context the wrap-up turn read:\n%v\nwant it to begin with\n%v", messages, closed)
	}
	var read []string
	for _, m := range messages[min(len(closed), len(messages)):] {
		read = append(read, m.GetContent())
	}
	all, at := strings.Join(read, "\n"), 0
	for _, notice := range []string{"This is a new sandbox", "You were archived 41 days ago; the files placed for you are back.", "Which paper did you read?"} {
		i := strings.Index(all[at:], notice)
		if i < 0 {
			t.Fatalf("the revived Agent read %q, want %q in the order new sandbox, archived, Text", all, notice)
		}
		at += i + len(notice)
	}
}

// closedByIdle fails unless h shows the run closed by its idle timer: no Close
// signal and no cancel, and a timer of idleAfter that fired before the wrap-up call.
func closedByIdle(t *testing.T, h *historypb.History) {
	t.Helper()
	var started, fired, wrapUp int64
	for _, e := range h.GetEvents() {
		switch {
		case e.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == operant.CloseSignalName:
			t.Error("the history holds a Close signal, want the idle clock alone")
		case e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED:
			t.Error("the history holds a cancel request, want the idle clock alone")
		case e.GetTimerStartedEventAttributes().GetStartToFireTimeout().AsDuration() == idleAfter && started == 0:
			started = e.GetEventId()
		case e.GetTimerFiredEventAttributes().GetStartedEventId() == started && started != 0 && fired == 0:
			fired = e.GetEventId()
		case e.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() == agentv1.CallModelActivityName:
			wrapUp = e.GetEventId()
		}
	}
	if started == 0 || fired == 0 || wrapUp < fired {
		t.Errorf("the idle timer started at event %d and fired at %d, the last model call is event %d, want the timer fired before it", started, fired, wrapUp)
	}
}
