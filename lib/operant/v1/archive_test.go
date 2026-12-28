package operant

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/data"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// archived puts a record of id, archived at, holding ledger, in store.
func archived(t *testing.T, store transcript.Store, id string, at time.Time, ledger *operantv1.Ledger) *operantv1.Archive {
	t.Helper()
	record := &operantv1.Archive{
		Name:       "Test",
		ArchivedAt: timestamppb.New(at),
		Resume:     &operantv1.Resume{Agent: &agentv1.State{Session: map[string]*anypb.Any{}}},
	}
	if ledger != nil {
		record.Resume.Agent.Session[LedgerKey] = wrapped(ledger)
	}
	data, err := proto.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), ArchiveKey(id, at), data); err != nil {
		t.Fatal(err)
	}
	return record
}

func TestLatestArchive(t *testing.T) {
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t.Run("success - the latest of an ID's records, not another ID's", func(t *testing.T) {
		store := transcript.NewMemory()
		archived(t, store, workflowID, day, nil)
		want := archived(t, store, workflowID, day.Add(41*24*time.Hour), nil)
		archived(t, store, workflowID+"0", day.Add(90*24*time.Hour), nil)
		archived(t, store, "Other", day.Add(100*24*time.Hour), nil)
		got, err := LatestArchive(context.Background(), store, workflowID)
		if err != nil || !proto.Equal(got, want) {
			t.Errorf("LatestArchive = %v, %v, want %v", got, err, want)
		}
	})
	t.Run("success - an ID that needs escaping keeps its records apart", func(t *testing.T) {
		store := transcript.NewMemory()
		want := archived(t, store, "a/b", day, nil)
		archived(t, store, "a", day.Add(time.Hour), nil)
		got, err := LatestArchive(context.Background(), store, "a/b")
		if err != nil || !proto.Equal(got, want) {
			t.Errorf("LatestArchive = %v, %v, want %v", got, err, want)
		}
	})
	t.Run("error - an ID with no record is ErrNotArchived", func(t *testing.T) {
		_, err := LatestArchive(context.Background(), transcript.NewMemory(), workflowID)
		if !errors.Is(err, ErrNotArchived) {
			t.Errorf("err = %v, want ErrNotArchived", err)
		}
	})
	t.Run("error - a record that does not decode names its key", func(t *testing.T) {
		store := transcript.NewMemory()
		key := ArchiveKey(workflowID, day)
		if err := store.Put(context.Background(), key, []byte{0xff}); err != nil {
			t.Fatal(err)
		}
		_, err := LatestArchive(context.Background(), store, workflowID)
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("err = %v, want one naming %s", err, key)
		}
	})
}

func TestGetArchivedLedger(t *testing.T) {
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	older := &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{{CallId: "c1", Tool: "run"}}}
	newer := &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{{CallId: "c1", Tool: "run"}, {CallId: "c2", Tool: "run", OutputBytes: 3}}}
	tests := []struct {
		name    string
		records map[time.Time]*operantv1.Ledger
		want    *operantv1.Ledger
		wantErr error
	}{
		{name: "success - the latest record's ledger", records: map[time.Time]*operantv1.Ledger{day: older, day.Add(time.Hour): newer}, want: newer},
		{name: "success - a record holding no ledger answers an empty one", records: map[time.Time]*operantv1.Ledger{day: nil}, want: &operantv1.Ledger{}},
		{name: "error - no record", wantErr: ErrNotArchived},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := transcript.NewMemory()
			for at, ledger := range tt.records {
				archived(t, store, workflowID, at, ledger)
			}
			got, err := GetArchivedLedger(context.Background(), store, workflowID)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("err = %v, want %v", err, tt.wantErr)
			}
			if !proto.Equal(got, tt.want) {
				t.Errorf("GetArchivedLedger = %v, want %v", got, tt.want)
			}
		})
	}
}

// A run's archive holds its ledger and grant, and no model call it makes carries either.
func TestArchive_notInTheAgentsContext(t *testing.T) {
	held := &operantv1.Ledger{Entries: []*operantv1.LedgerEntry{{CallId: "c0", Tool: "ledger-marker-tool"}}}
	resume := &operantv1.Resume{
		Agent: &agentv1.State{
			Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
			Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}},
			Session: map[string]*anypb.Any{LedgerKey: wrapped(held), GrantKey: wrapped(papersGrant)},
		},
		Phase: operantv1.Phase_PHASE_WORKING, Close: "wrap up",
		Lease: &sandboxv1.Lease{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1", Expiry: timestamppb.New(closeStart.Add(time.Hour)), RenewBefore: durationpb.New(5 * time.Minute)},
	}
	got := subsCase{
		resume: resume, edit: func(op *testOperant) {
			dataKinds(data.Kind{Name: papersKind, Needs: needs, Provider: fake{}})(op)
			closing("wrap up", 0)(op)
		},
		replies: []*agentv1.CallModelOutput{quitReply("done"), quitReply("done")}, signals: []timed{closeAt(time.Hour)},
	}.run(t)
	if got.err != nil || len(got.archives) != 1 {
		t.Fatalf("got %v and %d archives, want one archive", got.err, len(got.archives))
	}
	session := got.archives[0].GetResume().GetAgent().GetSession()
	if session[LedgerKey] == nil || session[GrantKey] == nil {
		t.Fatalf("archive Session holds %v, want its ledger and grant", session)
	}
	if len(got.heard) != 2 {
		t.Fatalf("the run made %d model calls, want its turn and the wrap-up", len(got.heard))
	}
	for _, in := range got.heard {
		text := prototext.Format(in)
		for _, secret := range []string{"ledger-marker-tool", papersName, paperRef} {
			if strings.Contains(text, secret) {
				t.Errorf("a model call carries %q: %s", secret, text)
			}
		}
	}
}
