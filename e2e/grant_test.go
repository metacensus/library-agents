//go:build integration

package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	enumspb "go.temporal.io/api/enums/v1"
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
	"github.com/metacensus/library-agents/lib/workers/config"
)

const grantedQueue = "granted-data"

var papersRead = grant.Set{Name: "papers-read", Access: []grant.Access{
	{Kind: blob.Name, Scope: "papers/*", Level: grant.Read, Deliver: grant.Placed},
	{Kind: blob.Name, Scope: "schemas/*", Level: grant.Read, Deliver: grant.Placed},
	{Kind: blob.Name, Scope: "papers/*", Level: grant.Read, Deliver: grant.OnRequest},
}}

// grantedOperant places both assets from set pick; "unlisted" is not in its Grants.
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

// grantedData serves the two papers' objects and the grants and resolvers
// activities on grantedQueue, until the test ends.
func grantedData(t *testing.T, s *harness.Scenario) {
	t.Helper()
	store := s.ObjectStore()
	credentials := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: store.AccessKeyID, SecretAccessKey: store.SecretAccessKey}, nil
	})
	here := &s3grant.S3{Bucket: store.Endpoint + "/data", Region: "us-east-1", Credentials: credentials}
	resolver := refs{}
	for ref, object := range map[string]struct{ key, body string }{
		"p-17": {"papers/p-17.pdf", "the paper's bytes\n"},
		"s-3":  {"schemas/s-3.json", "{\"the\": \"schema\"}\n"},
	} {
		putObject(t, here, object.key, []byte(object.body))
		sum := sha256.Sum256([]byte(object.body))
		resolver[ref] = &sandboxv1.ResolveResult{Key: object.key, Sha256: hex.EncodeToString(sum[:]), Size: uint64(len(object.body))}
	}

	w := worker.New(s.Temporal(), grantedQueue, worker.Options{})
	sandboxv1.RegisterGrantsActivities(w, &s3grant.S3{Bucket: store.PodEndpoint + "/data", Region: "us-east-1", Credentials: credentials, RequireScopes: true})
	sandboxv1.RegisterResolversActivities(w, resolver)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)
}

func TestGrant_PlacesItsSetsFilesBeforeTheFirstTurnAndReadsTheGrantBack(t *testing.T) {
	t.Parallel()
	cli := operatorCLI(t)
	s := harness.New(t)
	grantedData(t, s)

	run := s.Operant("granted", &agentv1.Task{Scope: "p-17"},
		harness.Sh("cat paper.pdf schema.json"),
		harness.Call("fetch").With("ref", "s-3").With("path", "again.json"),
		harness.Call("fetch").With("ref", "p-17").With("path", "again.pdf"),
		harness.Done(),
	)
	answered := run.ToolOutputs()
	harness.Asleep[*agentv1.Instructions](run)
	h := history(t, s.Temporal(), t.Name())

	if len(answered) != 3 {
		t.Fatalf("the step answered %d calls, want 3: %v", len(answered), answered)
	}
	if printed, status := harness.Cut(answered[0]); answered[0].GetError() || printed != "the paper's bytes\n{\"the\": \"schema\"}\n" || !strings.HasPrefix(status, "[exited 0 ") {
		t.Errorf("the first turn's first call was answered %v, want the paper's bytes then the schema's, placed before it", answered[0])
	}
	var fetches []int
	firstCall := -1
	for i, e := range h.GetEvents() {
		switch e.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() {
		case sandboxv1.FetchActivityName:
			fetches = append(fetches, i)
		case agentv1.CallModelActivityName:
			if firstCall < 0 {
				firstCall = i
			}
		}
	}
	if len(fetches) != 3 || firstCall < 0 || fetches[1] > firstCall || fetches[2] < firstCall {
		t.Errorf("the history schedules Fetch at events %v and the first CallModel at event %d, want both assets fetched before it and the on-request fetch after", fetches, firstCall)
	}
	if refused := answered[1]; !refused.GetError() || refused.GetOutput() != `read of key "schemas/s-3.json" is outside the run's grant` {
		t.Errorf("the fetch of a key placed but not on request was answered %v, want grant.S3's refusal alone", refused)
	}
	if fetched := answered[2]; fetched.GetError() || fetched.GetOutput() != "[fetched p-17 to /workspace/again.pdf, 18 bytes]" {
		t.Errorf("the fetch of a key on request was answered %v, want it fetched", fetched)
	}
	call := run.Call()
	if !slices.ContainsFunc(call.GetTools().GetTools(), func(tool *agentv1.Tool) bool { return tool.GetName() == "fetch" }) {
		t.Errorf("the Agent was offered %v, want fetch among them", call.GetTools())
	}
	// Scopes and not their prefixes, since a refusal names the key it read.
	for _, leak := range []string{"papers-read", "papers/*", "schemas/*"} {
		if strings.Contains(protojson.Format(call), leak) {
			t.Errorf("the Agent's last call held %q: %v", leak, call)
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
	operant.Register(replayer, &config.Config{}, grantedOperant("granted", "papers-read"))
	if err := replayer.ReplayWorkflowHistoryWithOptions(nil, h, worker.ReplayWorkflowHistoryOptions{OriginalExecution: workflow.Execution{ID: t.Name()}}); err != nil {
		t.Errorf("the run's history does not replay: %v", err)
	}
}

func TestGrant_APickOutsideItsSetsFailsBeforeAnyLease(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	s.Operant("granted-outside", &agentv1.Task{Scope: "p-17"})

	ctx, cancel := context.WithTimeout(t.Context(), harness.WaitLimit)
	defer cancel()
	err := s.Temporal().GetWorkflow(ctx, t.Name(), "").Get(ctx, nil)
	var failed *temporal.ApplicationError
	if !errors.As(err, &failed) || failed.Type() != "BadCharter" || failed.Message() != "place: asset 1 names a set not granted" {
		t.Fatalf("the run ended with %v, want BadCharter: place: asset 1 names a set not granted", err)
	}
	h := history(t, s.Temporal(), t.Name()).GetEvents()
	if last := h[len(h)-1].GetEventType(); last != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED {
		t.Fatalf("the history ends in %s, want WorkflowExecutionFailed", last)
	}
	for _, e := range h {
		if e.GetEventType() == enumspb.EVENT_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED || e.GetEventType() == enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED {
			t.Errorf("the run recorded %s before it failed, want no lease asked for and no activity", e.GetEventType())
		}
	}
}
