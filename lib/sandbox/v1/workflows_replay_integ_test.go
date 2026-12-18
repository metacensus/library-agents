//go:build integration

package sandbox

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"

	helmv1 "github.com/metacensus/library-temporal-kube/gen/helm/v1"
	kubev1 "github.com/metacensus/library-temporal-kube/gen/kube/v1"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// replay is every identity and sticky queue host the recorded histories name.
const replay = "replay"

// TestSandboxes_Record records the histories testdata/replay lacks, on the
// SDK's dev server over the temporal CLI on PATH, helm and kube stubbed and
// each holder a workflow on a queue no worker polls:
//
//	REPLAY_RECORD=1 go test -tags=integration -run Record ./lib/sandbox/v1/
//
// configured-type's holder leases a type the replayer does not serve,
// sealed's a type on chart sealed, and cancelled-holder's holds its lease
// while the Sandbox is cancelled, recording the Sandbox alone. Sandbox/sealed.json was recorded at v0.2.1,
// before sealChange: the recorder serves no Commands worker for the probe.
func TestSandboxes_Record(t *testing.T) {
	if os.Getenv("REPLAY_RECORD") != "1" {
		t.Skip("REPLAY_RECORD=1 records the missing histories")
	}
	for name, tt := range map[string]struct {
		typeName string
		cancel   bool
	}{"holder-signals": {}, "configured-type": {typeName: "app"}, "sealed": {typeName: "sealed"}, "cancelled-holder": {cancel: true}} {
		t.Run(name, func(t *testing.T) { recordSandboxes(t, name, tt.typeName, tt.cancel) })
	}
}

func recordSandboxes(t *testing.T, name, typeName string, cancel bool) {
	orchestratorFile := filepath.Join("testdata/replay/SandboxOrchestrator", name+".json")
	sandboxFile := filepath.Join("testdata/replay/Sandbox", name+".json")
	_, orchestratorErr := os.Stat(orchestratorFile)
	_, sandboxErr := os.Stat(sandboxFile)
	if (cancel || orchestratorErr == nil) && sandboxErr == nil {
		t.Skipf("%s and %s are recorded", orchestratorFile, sandboxFile)
	}

	temporalCLI, err := exec.LookPath("temporal")
	if err != nil {
		t.Fatal(err)
	}
	options := worker.Options{Identity: replay}
	server, err := testsuite.StartDevServer(t.Context(), testsuite.DevServerOptions{ExistingPath: temporalCLI, ClientOptions: &client.Options{Identity: replay}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Stop() }()
	c := server.Client()
	ctx := t.Context()

	sandboxes := worker.New(c, "sandboxes", options)
	pb.RegisterSandboxesWorkflows(sandboxes, Workflows{types: map[string]sandboxType{"container": builtinTypes["container"], "app": {chart: defaultChart, image: sandboxImage}, "sealed": {chart: "sealed", image: sandboxImage}}})
	helmv1.RegisterRenderChartActivity(sandboxes, func(context.Context, *helmv1.RenderChartInput) (*helmv1.RenderChartOutput, error) {
		return &helmv1.RenderChartOutput{Resources: []*kubev1.Resource{{Id: "pod"}}}, nil
	})
	infra := worker.New(c, infraQueue, options)
	kubev1.RegisterCreateActivity(infra, func(context.Context, *kubev1.CreateInput) (*kubev1.CreateOutput, error) {
		return &kubev1.CreateOutput{Resources: []*kubev1.ResourceIdentifier{{Id: "pod"}}}, nil
	})
	kubev1.RegisterReadyActivity(infra, func(context.Context, *kubev1.ReadyInput) (*kubev1.ReadyOutput, error) {
		return &kubev1.ReadyOutput{}, nil
	})
	kubev1.RegisterDeleteActivity(infra, func(context.Context, *kubev1.DeleteInput) (*kubev1.DeleteOutput, error) {
		return &kubev1.DeleteOutput{}, nil
	})
	for _, w := range []worker.Worker{sandboxes, infra} {
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		defer w.Stop()
	}

	holder, other := &pb.Identity{WorkflowId: "holder"}, &pb.Identity{WorkflowId: "other"}
	for _, h := range []*pb.Identity{holder, other} {
		if _, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: h.GetWorkflowId(), TaskQueue: "unpolled"}, "holder"); err != nil {
			t.Fatal(err)
		}
	}
	orchestrator, err := pb.NewSandboxesClient(c).SandboxOrchestratorAsync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	signal := func(workflowID, name string, in any) {
		if err := c.SignalWorkflow(ctx, workflowID, "", name, in); err != nil {
			t.Fatal(err)
		}
	}

	signal(orchestrator.ID(), pb.RequestSignalName, &pb.RequestInput{Requester: holder, TypeName: typeName})
	signal(orchestrator.ID(), pb.RequestSignalName, &pb.RequestInput{Requester: other, TypeName: "microvm"})
	var assign pb.SandboxAssignInput
	if err := converter.GetDefaultDataConverter().FromPayloads(received(t, c, holder.GetWorkflowId(), pb.SandboxAssignSignalName), &assign); err != nil {
		t.Fatal(err)
	}
	received(t, c, other.GetWorkflowId(), pb.SandboxLeaseDenySignalName)
	if !cancel {
		record(t, c, orchestrator.ID(), pb.SandboxLeaseDenySignalName, orchestratorFile)
	}

	sandbox := "sandbox/" + assign.GetSandboxId()
	signal(sandbox, pb.LeaseRequestSignalName, &pb.LeaseRequestInput{Requester: holder})
	received(t, c, holder.GetWorkflowId(), pb.SandboxLeaseGrantSignalName)
	signal(sandbox, pb.LeaseRequestSignalName, &pb.LeaseRequestInput{Requester: other})
	received(t, c, other.GetWorkflowId(), pb.SandboxLeaseDenySignalName)
	if cancel {
		if err := c.CancelWorkflow(ctx, sandbox, ""); err != nil {
			t.Fatal(err)
		}
		received(t, c, holder.GetWorkflowId(), pb.SandboxLeaseDenySignalName)
		if err := c.GetWorkflow(ctx, sandbox, "").Get(ctx, nil); !temporal.IsCanceledError(err) {
			t.Fatalf("want cancelled, got %v", err)
		}
		record(t, c, sandbox, pb.SandboxLeaseDenySignalName, sandboxFile)
		return
	}
	signal(sandbox, pb.LeaseReleaseSignalName, &pb.LeaseReleaseInput{Requester: holder})
	record(t, c, sandbox, pb.LeaseReleaseSignalName, sandboxFile)
}

// received waits for the holder's history to hold signal, and returns its input.
func received(t *testing.T, c client.Client, holder, signal string) *commonpb.Payloads {
	t.Helper()
	for {
		for _, e := range history(t, c, holder).GetEvents() {
			if a := e.GetWorkflowExecutionSignaledEventAttributes(); a.GetSignalName() == signal {
				return a.GetInput()
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// record writes the run's history, as `temporal workflow show --output json`
// writes it, once the workflow task after the last event naming signal completes.
func record(t *testing.T, c client.Client, workflowID, signal, file string) {
	t.Helper()
	for {
		h := history(t, c, workflowID)
		var named, completed bool
		for _, e := range h.GetEvents() {
			switch {
			case e.GetWorkflowExecutionSignaledEventAttributes().GetSignalName() == signal,
				e.GetSignalExternalWorkflowExecutionInitiatedEventAttributes().GetSignalName() == signal:
				named, completed = true, false
			case named && e.GetEventType() == enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				completed = true
			}
		}
		if completed {
			data, err := temporalproto.CustomJSONMarshalOptions{Indent: "  "}.Marshal(h)
			if err != nil {
				t.Fatal(err)
			}
			// The recording host's name, in sticky queues, reads replay.
			host, err := os.Hostname()
			if err != nil {
				t.Fatal(err)
			}
			data = bytes.ReplaceAll(data, []byte(`"`+host+`:`), []byte(`"`+replay+`:`))
			if err := os.WriteFile(file, append(data, '\n'), 0o644); err != nil {
				t.Fatal(err)
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func history(t *testing.T, c client.Client, workflowID string) *historypb.History {
	t.Helper()
	var h historypb.History
	events := c.GetWorkflowHistory(t.Context(), workflowID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for events.HasNext() {
		e, err := events.Next()
		if err != nil {
			t.Fatal(err)
		}
		h.Events = append(h.Events, e)
	}
	return &h
}
