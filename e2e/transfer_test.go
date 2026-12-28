//go:build integration

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/metacensus/library-api/go/kit"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/grant"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// historyCeiling is far under the file moved, so a history holding its bytes passes it.
const historyCeiling = 64 << 10

type transfer struct {
	GrantQueue, SandboxQueue, In, Out, Sha256 string
	Size                                      uint64
}

// moveByURL fetches In into the sandbox and deposits it back as Out.
func moveByURL(ctx workflow.Context, in transfer) (*sandboxv1.DepositResult, error) {
	url := func(key string, access sandboxv1.GrantAccess) (string, error) {
		r, err := sandboxv1.Grant(ctx, &sandboxv1.GrantInput{Key: key, Access: access}, sandboxv1.NewGrantActivityOptions().WithTaskQueue(in.GrantQueue))
		return r.GetUrl(), err
	}
	get, err := url(in.In, sandboxv1.GrantAccess_GRANT_ACCESS_READ)
	if err != nil {
		return nil, err
	}
	if _, err := sandboxv1.Fetch(ctx, &sandboxv1.FetchInput{Url: get, Path: "in.bin", Sha256: in.Sha256, Size: in.Size}, sandboxv1.NewFetchActivityOptions().WithTaskQueue(in.SandboxQueue)); err != nil {
		return nil, err
	}
	put, err := url(in.Out, sandboxv1.GrantAccess_GRANT_ACCESS_WRITE)
	if err != nil {
		return nil, err
	}
	return sandboxv1.Deposit(ctx, &sandboxv1.DepositInput{Path: "in.bin", Url: put, Key: in.Out}, sandboxv1.NewDepositActivityOptions().WithTaskQueue(in.SandboxQueue))
}

func TestTransfer_MovesAFilePastMaxFileBytesByURL(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	store := s.ObjectStore()
	credentials := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: store.AccessKeyID, SecretAccessKey: store.SecretAccessKey}, nil
	})
	// The test reaches the store at its published port, and the sidecar at its own address.
	here := &grant.S3{Bucket: store.Endpoint + "/data", Region: "us-east-1", Credentials: credentials}
	pods := &grant.S3{Bucket: store.PodEndpoint + "/data", Region: "us-east-1", Credentials: credentials}

	data := make([]byte, 3*handle.MaxFileBytes+1)
	_, _ = rand.Read(data)
	sum := sha256.Sum256(data)
	digest, prefix := hex.EncodeToString(sum[:]), "e2e/"+rand.Text()
	putObject(t, here, prefix+"/in.bin", data)

	queue := "transfer-" + rand.Text()
	w := worker.New(s.Temporal(), queue, worker.Options{})
	w.RegisterWorkflow(moveByURL)
	sandboxv1.RegisterGrantsActivities(w, pods)
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	id := s.Sandbox("sealed", harness.Sh("true"), harness.Done()).SandboxID()
	run, err := s.Temporal().ExecuteWorkflow(t.Context(), client.StartWorkflowOptions{ID: queue, TaskQueue: queue, WorkflowExecutionTimeout: harness.WaitLimit}, moveByURL,
		transfer{GrantQueue: queue, SandboxQueue: sandbox.TaskQueue(id), In: prefix + "/in.bin", Out: prefix + "/out.bin", Sha256: digest, Size: uint64(len(data))})
	if err != nil {
		t.Fatal(err)
	}
	var deposited sandboxv1.DepositResult
	if err := run.Get(t.Context(), &deposited); err != nil {
		t.Fatal(err)
	}
	inSandbox := s.Exec(id, "sandbox", "sha256sum /workspace/in.bin")
	out := getObject(t, here, prefix+"/out.bin")
	size, fetched := moved(t, history(t, s.Temporal(), run.GetID()))

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - the file lands in the sealed sandbox whole", strings.HasPrefix(inSandbox, digest+" ")},
		{"success - the file deposited is the file fetched", bytes.Equal(out, data)},
		{"success - Deposit returns the key, sha256 and size of what it wrote", deposited.GetKey() == prefix+"/out.bin" && deposited.GetSha256() == digest && deposited.GetSize() == uint64(len(data))},
		{"success - Fetch is handed a URL to the store as pods reach it", strings.HasPrefix(fetched.GetUrl(), store.PodEndpoint+"/data/"+prefix+"/in.bin?")},
		{"success - the history holds URLs, keys, digests and sizes, never the file's bytes", size < historyCeiling},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold: the sandbox hashed %q, the store returned %d bytes, Deposit returned %v, Fetch was handed %q, the history is %d bytes", inSandbox, len(out), &deposited, fetched.GetUrl(), size)
			}
		})
	}
}

func putObject(t *testing.T, g *grant.S3, key string, data []byte) {
	t.Helper()
	r, err := g.Grant(t.Context(), &sandboxv1.GrantInput{Key: key, Access: sandboxv1.GrantAccess_GRANT_ACCESS_WRITE})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, r.GetUrl(), bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := do(req); err != nil {
		t.Fatal(err)
	}
}

func getObject(t *testing.T, g *grant.S3, key string) []byte {
	t.Helper()
	r, err := g.Grant(t.Context(), &sandboxv1.GrantInput{Key: key, Access: sandboxv1.GrantAccess_GRANT_ACCESS_READ})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, r.GetUrl(), nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := do(req)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func do(req *http.Request) ([]byte, error) {
	resp, err := kit.NewClient(harness.WaitLimit).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }() //nolint:errcheck // the body is read or abandoned; nothing it holds is lost
	body, err := io.ReadAll(resp.Body)       //nolint:forbidigo // the suite's own store, serving what the test put there
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("%s %s answered %s: %s", req.Method, req.URL.Path, resp.Status, body)
	}
	return body, err
}

// moved is the bytes of h's events, and the input its Fetch was scheduled with.
func moved(t *testing.T, h *historypb.History) (int, *sandboxv1.FetchInput) {
	t.Helper()
	var size int
	var fetched sandboxv1.FetchInput
	for _, e := range h.GetEvents() {
		size += proto.Size(e)
		if a := e.GetActivityTaskScheduledEventAttributes(); a.GetActivityType().GetName() == sandboxv1.FetchActivityName {
			if err := converter.GetDefaultDataConverter().FromPayloads(a.GetInput(), &fetched); err != nil {
				t.Fatal(err)
			}
		}
	}
	return size, &fetched
}

// history is workflow id's latest run's history, as of now.
func history(t *testing.T, c client.Client, id string) *historypb.History {
	t.Helper()
	h := &historypb.History{}
	events := c.GetWorkflowHistory(t.Context(), id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		e, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		h.Events = append(h.Events, e)
	}
	return h
}
