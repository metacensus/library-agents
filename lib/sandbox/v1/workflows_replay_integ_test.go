//go:build integration

package sandbox

import (
	"bytes"
	"cmp"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"

	"github.com/metacensus/library-agents/lib/codec/v1"
	helmv1 "github.com/metacensus/library-temporal-kube/gen/helm/v1"
	kubev1 "github.com/metacensus/library-temporal-kube/gen/kube/v1"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// replay is every identity and sticky queue host the recorded histories name.
const replay = "replay"

// TestSandboxes_Record records the histories the replay directory lacks, on the
// SDK's dev server over the temporal CLI on PATH, helm and kube stubbed and
// each holder a workflow on a queue no worker polls:
//
//	REPLAY_RECORD=1 go test -tags=integration -run Record ./lib/sandbox/v1/
//
// REPLAY_DIR names the directory, testdata/replay-1.53 by default, and must
// match the replay test's testdata/replay-* glob; a set recorded under another
// SDK version has a directory of its own.
//
// configured-type's holder leases a type the replayer does not serve,
// sealed's a type on chart sealed, its probe answered blocked by a Run worker
// on the new sandbox's queue, cancelled-holder's holds its lease while the
// Sandbox is cancelled, and pod-gone's renews once its pod reads deleted, each
// of the last two recording the Sandbox alone. toolset-denied's other
// names a toolset its type lacks, in a run whose first Request named none, and
// specless-toolsets' is served the same one by a run begun before specChange;
// each records the orchestrator alone. replay-1.34/Sandbox/sealed.json
// predates sealChange.
func TestSandboxes_Record(t *testing.T) {
	if os.Getenv("REPLAY_RECORD") != "1" {
		t.Skip("REPLAY_RECORD=1 records the missing histories")
	}
	for name, tt := range map[string]struct {
		typeName string
		cancel   bool
		gone     bool
		toolsets []string // the other's, which asks for a container instead
		specless bool
	}{
		"holder-signals": {}, "configured-type": {typeName: "app"}, "sealed": {typeName: "sealed"}, "cancelled-holder": {cancel: true}, "pod-gone": {gone: true},
		"toolset-denied": {toolsets: []string{"command", "count"}}, "specless-toolsets": {toolsets: []string{"command", "count"}, specless: true},
	} {
		t.Run(name, func(t *testing.T) {
			recordSandboxes(t, name, tt.typeName, tt.cancel, tt.gone, tt.toolsets, tt.specless)
		})
	}
}

// specless answers GetVersion(specChange) as in a run begun before it,
// recording nothing.
type specless struct {
	interceptor.WorkerInterceptorBase
}

func (*specless) InterceptWorkflow(_ workflow.Context, next interceptor.WorkflowInboundInterceptor) interceptor.WorkflowInboundInterceptor {
	return &speclessInbound{interceptor.WorkflowInboundInterceptorBase{Next: next}}
}

type speclessInbound struct {
	interceptor.WorkflowInboundInterceptorBase
}

func (i *speclessInbound) Init(outbound interceptor.WorkflowOutboundInterceptor) error {
	return i.Next.Init(&speclessOutbound{interceptor.WorkflowOutboundInterceptorBase{Next: outbound}})
}

type speclessOutbound struct {
	interceptor.WorkflowOutboundInterceptorBase
}

func (o *speclessOutbound) GetVersion(ctx workflow.Context, change string, minSupported, maxSupported workflow.Version) workflow.Version {
	if change == specChange {
		return workflow.DefaultVersion
	}
	return o.Next.GetVersion(ctx, change, minSupported, maxSupported)
}

func recordSandboxes(t *testing.T, name, typeName string, cancel, gone bool, toolsets []string, beforeSpec bool) {
	dir := cmp.Or(os.Getenv("REPLAY_DIR"), "testdata/replay-1.53")
	orchestratorFile := filepath.Join(dir, "SandboxOrchestrator", name+".json")
	sandboxFile := filepath.Join(dir, "Sandbox", name+".json")
	for _, file := range []string{orchestratorFile, sandboxFile} {
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	_, orchestratorErr := os.Stat(orchestratorFile)
	_, sandboxErr := os.Stat(sandboxFile)
	sandboxAlone := cancel || gone
	if (sandboxAlone || orchestratorErr == nil) && (toolsets != nil || sandboxErr == nil) {
		t.Skipf("%s and %s are recorded", orchestratorFile, sandboxFile)
	}

	temporalCLI, err := exec.LookPath("temporal")
	if err != nil {
		t.Fatal(err)
	}
	options := worker.Options{Identity: replay}
	server, err := testsuite.StartDevServer(t.Context(), testsuite.DevServerOptions{ExistingPath: temporalCLI, ClientOptions: &client.Options{Identity: replay, DataConverter: codec.Converter()}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = server.Stop() }() //nolint:errcheck // the dev server is the test's own, and goes with it
	c := server.Client()
	ctx := t.Context()

	served := options
	if beforeSpec {
		served.Interceptors = []interceptor.WorkerInterceptor{&specless{}}
	}
	sandboxes := worker.New(c, "sandboxes", served)
	pb.RegisterSandboxesWorkflows(sandboxes, Workflows{types: map[string]sandboxType{"container": builtinTypes["container"], "app": {chart: defaultChart, image: BaseImage, toolsets: defaultToolsets}, "sealed": {chart: "sealed", image: BaseImage, toolsets: defaultToolsets}}})
	helmv1.RegisterRenderChartActivity(sandboxes, func(context.Context, *helmv1.RenderChartInput) (*helmv1.RenderChartOutput, error) {
		return &helmv1.RenderChartOutput{Resources: []*kubev1.Resource{{Id: "pod"}}}, nil
	})
	infra := worker.New(c, infraQueue, options)
	pod := &kubev1.ResourceIdentifier{Id: "pod", ApiVersion: "v1", Kind: "Pod", Name: "sandbox-pod"}
	kubev1.RegisterCreateActivity(infra, func(context.Context, *kubev1.CreateInput) (*kubev1.CreateOutput, error) {
		return &kubev1.CreateOutput{Resources: []*kubev1.ResourceIdentifier{pod}}, nil
	})
	// The pod reads deleted from its second read on, where the scenario's goes.
	reads := 0
	kubev1.RegisterStatusActivity(infra, func(context.Context, *kubev1.StatusInput) (*kubev1.StatusOutput, error) {
		condition := kubev1.Condition_CONDITION_CURRENT
		if reads++; gone && reads > 1 {
			condition = kubev1.Condition_CONDITION_NOT_FOUND
		}
		return &kubev1.StatusOutput{Resources: []*kubev1.ResourceStatus{{Id: pod.GetId(), Condition: condition}}}, nil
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
	request, answered := &pb.RequestInput{Requester: other, TypeName: "microvm"}, pb.SandboxLeaseDenySignalName
	if toolsets != nil {
		request = &pb.RequestInput{Requester: other, Toolsets: toolsets}
	}
	if beforeSpec {
		answered = pb.SandboxAssignSignalName
	}
	signal(orchestrator.ID(), pb.RequestSignalName, request)
	if typeName == "sealed" {
		// The seal probe runs on the new sandbox's queue before it assigns.
		probed := worker.New(c, TaskQueue(sandboxStarted(t, c, orchestrator.ID())), options)
		pb.RegisterRunActivity(probed, func(context.Context, *pb.RunInput) (*pb.RunResult, error) {
			return &pb.RunResult{Output: "dns kubernetes.default.svc.cluster.local: blocked\ntcp 1.1.1.1:443: blocked\n", State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED}}, nil
		})
		if err := probed.Start(); err != nil {
			t.Fatal(err)
		}
		defer probed.Stop()
	}
	var assign pb.SandboxAssignInput
	if err := codec.Converter().FromPayloads(received(t, c, holder.GetWorkflowId(), pb.SandboxAssignSignalName), &assign); err != nil {
		t.Fatal(err)
	}
	received(t, c, other.GetWorkflowId(), answered)
	if !sandboxAlone {
		record(t, c, orchestrator.ID(), answered, orchestratorFile)
	}
	if toolsets != nil {
		return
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
	if gone {
		signal(sandbox, pb.LeaseRequestSignalName, &pb.LeaseRequestInput{Requester: holder})
		received(t, c, holder.GetWorkflowId(), pb.SandboxLeaseDenySignalName)
		if err := c.GetWorkflow(ctx, sandbox, "").Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
		record(t, c, sandbox, pb.SandboxLeaseDenySignalName, sandboxFile)
		return
	}
	signal(sandbox, pb.LeaseReleaseSignalName, &pb.LeaseReleaseInput{Requester: holder})
	record(t, c, sandbox, pb.LeaseReleaseSignalName, sandboxFile)
}

func sandboxStarted(t *testing.T, c client.Client, orchestratorID string) string {
	t.Helper()
	for {
		for _, e := range history(t, c, orchestratorID).GetEvents() {
			if a := e.GetChildWorkflowExecutionStartedEventAttributes(); a != nil {
				return strings.TrimPrefix(a.GetWorkflowExecution().GetWorkflowId(), "sandbox/")
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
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
