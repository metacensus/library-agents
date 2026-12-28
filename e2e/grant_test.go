//go:build integration

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/data/blob"
	"github.com/metacensus/library-agents/lib/grant"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	s3grant "github.com/metacensus/library-agents/lib/sandbox/v1/grant"
)

// grantedQueue serves the granted Operants' resolver and key-holder.
const grantedQueue = "granted-data"

var papersRead = grant.Set{Name: "papers-read", Access: []grant.Access{
	{Kind: blob.Name, Scope: "papers/*", Level: grant.Read, Deliver: grant.Placed},
	{Kind: blob.Name, Scope: "schemas/*", Level: grant.Read, Deliver: grant.Placed},
	{Kind: blob.Name, Scope: "papers/*", Level: grant.Read, Deliver: grant.OnRequest},
}}

// grantedOperant places the Charter's paper and a schema from set pick.
func grantedOperant(name, pick string) operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: name,
		Agent: agent.Def{
			Provider: "scripted",
			Model:    "claude-test",
			Sandbox:  "sealed",
			Tools:    []agent.Toolset{agent.Command},
			Prompt:   agent.Prompt{Fixed: "Use the run tool.", Charter: "Read paper {{.Scope}}."},
		},
		Grants: []grant.Set{papersRead},
		Place: func(c *agentv1.Task) []data.Asset {
			return []data.Asset{
				{Set: pick, Kind: blob.Name, Ref: c.GetScope(), Path: "paper.pdf"},
				{Set: pick, Kind: blob.Name, Ref: "s-3", Path: "schema.json"},
			}
		},
		Data: []data.Kind{blob.Kind(grantedQueue)},
	}
}

// refs resolves each ref to the object written under it; it deposits nothing.
type refs map[string]*sandboxv1.ResolveResult

func (r refs) Resolve(_ context.Context, in *sandboxv1.ResolveInput) (*sandboxv1.ResolveResult, error) {
	if object, ok := r[in.GetRef()]; ok {
		return object, nil
	}
	return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("no object %q", in.GetRef()), "CODE_NOT_FOUND", nil)
}

func (refs) Place(context.Context, *sandboxv1.PlaceInput) (*sandboxv1.PlaceResult, error) {
	return nil, temporal.NewNonRetryableApplicationError("nothing deposits", "CODE_PERMISSION_DENIED", nil)
}

func TestGrant_PlacesItsSetsFilesBeforeTheFirstTurnAndReadsTheGrantBack(t *testing.T) {
	t.Parallel()
	cli := filepath.Join(t.TempDir(), "operant")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-C", "..", "-o", cli, "./cmd/operant").CombinedOutput(); err != nil {
		t.Fatalf("building cmd/operant: %v\n%s", err, out)
	}
	s := harness.New(t)
	store := s.ObjectStore()
	credentials := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: store.AccessKeyID, SecretAccessKey: store.SecretAccessKey}, nil
	})
	here := &s3grant.S3{Bucket: store.Endpoint + "/data", Region: "us-east-1", Credentials: credentials}
	resolver := refs{}
	for ref, object := range map[string]struct{ key, body string }{
		"p-17":   {"papers/p-17.pdf", "the paper's bytes\n"},
		"s-3":    {"schemas/s-3.json", "{\"the\": \"schema\"}\n"},
		"secret": {"secrets/k", "a key outside the grant\n"},
	} {
		putObject(t, here, object.key, []byte(object.body))
		sum := sha256.Sum256([]byte(object.body))
		resolver[ref] = &sandboxv1.ResolveResult{Key: object.key, Sha256: hex.EncodeToString(sum[:]), Size: uint64(len(object.body))}
	}

	w := worker.New(s.Temporal(), grantedQueue, worker.Options{})
	sandboxv1.RegisterGrantsActivities(w, &s3grant.S3{Bucket: store.PodEndpoint + "/data", Region: "us-east-1", Credentials: credentials})
	sandboxv1.RegisterResolversActivities(w, resolver)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	run := s.Operant("granted", &agentv1.Task{Scope: "p-17"},
		harness.Sh("cat paper.pdf schema.json"),
		harness.Call("fetch").With("ref", "secret").With("path", "k"),
		harness.Done(),
	)
	answered := run.ToolOutputs()
	harness.Asleep[*agentv1.Instructions](run)

	if len(answered) != 2 {
		t.Fatalf("the step answered %d calls, want 2: %v", len(answered), answered)
	}
	if printed, status := harness.Cut(answered[0]); answered[0].GetError() || printed != "the paper's bytes\n{\"the\": \"schema\"}\n" || !strings.HasPrefix(status, "[exited 0 ") {
		t.Errorf("the first turn's first call was answered %v, want the paper's bytes then the schema's, placed before it", answered[0])
	}
	refused := answered[1]
	if !refused.GetError() || !strings.Contains(refused.GetOutput(), `read of key "secrets/k" is outside the run's grant`) || strings.Contains(refused.GetOutput(), "papers/") {
		t.Errorf("the fetch of a key outside the scope was answered %v, want grant.S3's refusal naming the key and no scope", refused)
	}
	for _, m := range run.Context().GetMessages() {
		for _, leak := range []string{"papers-read", "papers/", "schemas/"} {
			if strings.Contains(protojson.Format(m), leak) {
				t.Errorf("a %s message reached the Agent holding %q: %v", m.GetRole(), leak, m)
			}
		}
	}

	var got operantv1.Grant
	if err := protojson.Unmarshal([]byte(s.Operator(cli, "grant", t.Name())), &got); err != nil {
		t.Fatal(err)
	}
	read, placed, onRequest := operantv1.Level_LEVEL_READ, operantv1.Deliver_DELIVER_PLACED, operantv1.Deliver_DELIVER_ON_REQUEST
	want := &operantv1.Grant{
		Sets: []*operantv1.Set{{Name: "papers-read", Access: []*operantv1.Access{
			{Kind: blob.Name, Scope: "papers/*", Level: read, Deliver: placed},
			{Kind: blob.Name, Scope: "schemas/*", Level: read, Deliver: placed},
			{Kind: blob.Name, Scope: "papers/*", Level: read, Deliver: onRequest},
		}}},
		Assets: []*operantv1.Asset{
			{Set: "papers-read", Kind: blob.Name, Ref: "p-17", Path: "paper.pdf"},
			{Set: "papers-read", Kind: blob.Name, Ref: "s-3", Path: "schema.json"},
		},
	}
	if !proto.Equal(&got, want) {
		t.Errorf("cmd/operant grant printed %v, want %v", &got, want)
	}

	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: codec.Converter()})
	if err != nil {
		t.Fatal(err)
	}
	operant.Register(replayer, grantedOperant("granted", "papers-read"))
	if err := replayer.ReplayWorkflowHistoryWithOptions(nil, events(t, s, t.Name()), worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: t.Name()}}); err != nil {
		t.Errorf("the run's history does not replay: %v", err)
	}
}

func TestGrant_APickOutsideItsSetsFailsBeforeAnyLease(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	s.Operant("granted-outside", &agentv1.Task{Scope: "p-17"})

	err := s.Temporal().GetWorkflow(t.Context(), t.Name(), "").Get(t.Context(), nil)
	var failed *temporal.ApplicationError
	if !errors.As(err, &failed) || failed.Type() != "BadCharter" || failed.Message() != "place: asset 1 names a set not granted" {
		t.Fatalf("the run ended with %v, want BadCharter: place: asset 1 names a set not granted", err)
	}
	for _, e := range events(t, s, t.Name()).GetEvents() {
		if e.GetEventType() == enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED || e.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
			t.Errorf("the run recorded %s before it failed, want no lease asked for and no activity", e.GetEventType())
		}
	}
}

// events is workflow id's history, as of now.
func events(t *testing.T, s *harness.Scenario, id string) *historypb.History {
	t.Helper()
	h := &historypb.History{}
	it := s.Temporal().GetWorkflowHistory(t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		e, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		h.Events = append(h.Events, e)
	}
	return h
}
