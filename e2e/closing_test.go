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

// closingOperant is granted with a Close notice and an Idle.
func closingOperant() operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	op := grantedOperant("granted-closing", "papers-read")
	op.Close, op.Idle = closeNotice, idleAfter
	return op
}

// TestClosing_AnIdleOperantArchivesAndIsRevivedAfterTemporalForgotIt holds the
// Closing Epic's Done when: an Operant that places a granted file closes itself
// once idle, wraps up and archives; with its execution deleted and its record
// dated 41 days back, Revive starts it again on a new sandbox, its file
// restaged, its transcript whole, told how long it was away.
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
	wrapUp := run.Context()
	if !slices.ContainsFunc(wrapUp.GetMessages(), func(m *agentv1.Message) bool { return strings.Contains(m.GetContent(), closeNotice) }) {
		t.Errorf("the Agent's wrap-up turn did not read %q: %v", closeNotice, wrapUp)
	}
	archive, err := operant.LatestArchive(ctx, store, id)
	if err != nil {
		t.Fatalf("a closed Operant left no archive record: %v", err)
	}

	// Temporal forgets the run, and the record is 41 days old.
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
	// The store never deletes: the record just written is the latest once the one it replaces is gone.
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
	run.Resumed(2)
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
		t.Errorf("the revived run's context does not continue the closed run's transcript:\n%v\nwant it to begin with\n%v", messages, wrapUp.GetMessages())
	}
	var read []string
	for _, m := range messages {
		read = append(read, m.GetContent())
	}
	notice := "You were archived 41 days ago; the files placed for you are back."
	if all := strings.Join(read, "\n"); !strings.Contains(all, notice) || strings.Index(all, notice) > strings.Index(all, "Which paper did you read?") {
		t.Errorf("the revived Agent read %q, want %q then the Text", all, notice)
	}
	if res := run.Result(); res.Output.GetText() != "step 2" {
		t.Errorf("the revived run answered %v, want its step's Result", res.Output)
	}
}
