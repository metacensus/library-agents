package sandbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	helmv1 "github.com/metacensus/library-temporal-kube/gen/helm/v1"
	kubev1 "github.com/metacensus/library-temporal-kube/gen/kube/v1"
	helmmocks "github.com/metacensus/library-temporal-kube/mocks/helm/v1"
	kubemocks "github.com/metacensus/library-temporal-kube/mocks/kube/v1"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// errCluster is non-retryable so a failing activity is called exactly once.
var errCluster = temporal.NewNonRetryableApplicationError("cluster unavailable", "ClusterError", nil)

var errRequesterGone = &temporal.UnknownExternalWorkflowExecutionError{}

func identity(workflowID string) *pb.Identity {
	return &pb.Identity{WorkflowId: workflowID}
}

func TestSandboxOrchestratorWorkflow_Execute(t *testing.T) {
	containers := map[string]sandboxType{"container": builtinTypes["container"]}
	microVMs := map[string]sandboxType{"microvm": builtinTypes["microvm"]}
	apps := map[string]sandboxType{"app": {chart: "microvm", image: "app:1", sidecarImage: "sidecar:1"}}
	tests := []struct {
		name         string
		kind         pb.Kind
		typ          string
		types        map[string]sandboxType
		ungated      bool
		specless     bool
		unchecked    bool
		unmoved      bool
		gone         string
		toolsets     []string
		wantStarted  string
		wantAssigned int
		wantDenial   string
	}{
		{name: "success - an untyped request starts a container and assigns it", types: containers, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a read/write request starts a read/write sandbox", kind: pb.Kind_KIND_READ_WRITE, types: containers, wantStarted: pb.ReadWriteSandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a listed type starts a sandbox of that type", typ: "microvm", types: microVMs, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - an unlisted type is denied and starts nothing", typ: "microvm", types: containers},
		{name: "success - a configured type starts a sandbox of its spec", typ: "app", types: apps, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a configured type the worker stopped serving is denied", typ: "app", types: containers},
		{name: "success - a run that served before the spec starts a sandbox by name alone", specless: true, typ: "app", types: apps, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a run that served before the spec denies an unlisted type", specless: true, typ: "app", types: containers},
		{name: "success - an untyped request is denied where containers are unlisted", types: microVMs},
		{name: "success - a request whose toolsets its type serves starts a sandbox", types: containers, toolsets: []string{"command", "filesystem"}, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a request naming a toolset its type lacks is denied by that name", types: containers, toolsets: []string{"command", "count"}, wantDenial: "toolset not served: count"},
		{name: "success - a request with no toolsets is not checked", typ: "app", types: apps, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - an unlisted type is denied as a type before its toolsets", typ: "microvm", types: containers, toolsets: []string{"count"}, wantDenial: "type not served"},
		{name: "success - a run that answered before toolsets starts a sandbox whatever they name", unchecked: true, types: containers, toolsets: []string{"count"}, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a run that served before the gate starts a container, listed or not", ungated: true, types: microVMs, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a run that served before the gate denies a microVM, listed or not", ungated: true, typ: "microvm", types: microVMs},
		{name: "success - a requester gone leaves the orchestrator serving", types: containers, gone: "agent-0", wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun - 1},
		{name: "success - a run that answered before the holder signals moved answers on agent.v1's", unmoved: true, types: containers, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			client := pb.NewTestSandboxesClient(env, Workflows{types: tt.types}, nil)
			if tt.ungated {
				env.OnGetVersion(typesChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.specless {
				env.OnGetVersion(specChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.unchecked {
				env.OnGetVersion(toolsetsChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			assign, denial := pb.SandboxAssignSignalName, pb.SandboxLeaseDenySignalName
			if tt.unmoved {
				env.OnGetVersion(answersChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
				assign, denial = "agent.v1.Agents.SandboxAssign", "agent.v1.Agents.SandboxLeaseDeny"
			}

			wantType := cmp.Or(tt.typ, defaultType)
			var wantSpec *pb.TypeSpec
			if !tt.ungated && !tt.specless {
				wantSpec = tt.types[wantType].spec()
			}
			started := map[string]string{}
			for _, workflowName := range []string{pb.SandboxWorkflowName, pb.ReadWriteSandboxWorkflowName} {
				env.OnWorkflow(workflowName, mock.Anything, mock.Anything).
					Return(func(_ workflow.Context, in *pb.SandboxInput) error {
						if in.GetTypeName() != wantType {
							t.Errorf("sandbox started as %q, want %q", in.GetTypeName(), wantType)
						}
						if !proto.Equal(in.GetSpec(), wantSpec) {
							t.Errorf("sandbox started with spec %v, want %v", in.GetSpec(), wantSpec)
						}
						started[in.GetSandboxId()] = workflowName
						return nil
					}).Maybe()
			}
			assigned := map[string]string{}
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", assign, mock.Anything).
				Return(func(_, workflowID, _, _ string, arg any) error {
					if workflowID == tt.gone {
						return errRequesterGone
					}
					assigned[workflowID] = arg.(*pb.SandboxAssignInput).GetSandboxId()
					return nil
				}).Maybe()
			denied := 0
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", denial, mock.Anything).
				Return(func(_, _, _, _ string, arg any) error {
					reason := arg.(*pb.SandboxLeaseDenyInput).GetReason()
					if reason == "" || tt.wantDenial != "" && reason != tt.wantDenial {
						t.Errorf("denied for %q, want %q", reason, tt.wantDenial)
					}
					denied++
					return nil
				}).Maybe()

			// One request per tick: a callback posting them all would fill the
			// channel its own main loop drains.
			var send func(i int)
			send = func(i int) {
				env.SignalWorkflow(pb.RequestSignalName, &pb.RequestInput{Requester: identity(fmt.Sprintf("agent-%d", i)), Kind: tt.kind, TypeName: tt.typ, Toolsets: tt.toolsets})
				if i+1 < requestsPerRun {
					env.RegisterDelayedCallback(func() { send(i + 1) }, time.Second)
				}
			}
			env.RegisterDelayedCallback(func() { send(0) }, 0)

			var can *workflow.ContinueAsNewError
			if err := client.SandboxOrchestrator(context.Background()); !errors.As(err, &can) {
				t.Fatalf("want continue-as-new, got %v", err)
			}
			wantStarted, wantDenied := requestsPerRun, 0
			if tt.wantStarted == "" {
				wantStarted, wantDenied = 0, requestsPerRun
			}
			if len(started) != wantStarted || denied != wantDenied {
				t.Errorf("started %d sandboxes and denied %d requests, want %d and %d", len(started), denied, wantStarted, wantDenied)
			}
			if len(assigned) != tt.wantAssigned {
				t.Errorf("assigned %d requesters, want %d", len(assigned), tt.wantAssigned)
			}
			for requester, id := range assigned {
				if started[id] != tt.wantStarted {
					t.Errorf("%s assigned %q, started as %q, want %q", requester, id, started[id], tt.wantStarted)
				}
			}
		})
	}
}

// A redeploy that adds a toolset to a type serves the requests after it, and
// leaves the ones before it denied.
func TestSandboxOrchestratorWorkflow_Execute_redeployChangesToolsets(t *testing.T) {
	types := map[string]sandboxType{"app": {chart: defaultChart, image: "app:1", toolsets: defaultToolsets}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	client := pb.NewTestSandboxesClient(env, Workflows{types: types}, nil)
	started := 0
	env.OnWorkflow(pb.SandboxWorkflowName, mock.Anything, mock.Anything).
		Return(func(_ workflow.Context, in *pb.SandboxInput) error {
			if !slices.Contains(in.GetSpec().GetToolsets(), "count") {
				t.Errorf("sandbox started with toolsets %v, want count among them", in.GetSpec().GetToolsets())
			}
			started++
			return nil
		}).Maybe()
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", pb.SandboxAssignSignalName, mock.Anything).Return(nil).Maybe()
	denied := 0
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", pb.SandboxLeaseDenySignalName, mock.Anything).
		Return(func(_, _, _, _ string, arg any) error {
			if reason := arg.(*pb.SandboxLeaseDenyInput).GetReason(); reason != "toolset not served: count" {
				t.Errorf("denied for %q", reason)
			}
			denied++
			return nil
		}).Maybe()

	redeploy := requestsPerRun / 2
	var send func(i int)
	send = func(i int) {
		if i == redeploy {
			types["app"] = sandboxType{chart: defaultChart, image: "app:1", toolsets: []string{"command", "filesystem", "count"}}
		}
		env.SignalWorkflow(pb.RequestSignalName, &pb.RequestInput{Requester: identity(fmt.Sprintf("agent-%d", i)), TypeName: "app", Toolsets: []string{"count"}})
		if i+1 < requestsPerRun {
			env.RegisterDelayedCallback(func() { send(i + 1) }, time.Second)
		}
	}
	env.RegisterDelayedCallback(func() { send(0) }, 0)

	var can *workflow.ContinueAsNewError
	if err := client.SandboxOrchestrator(context.Background()); !errors.As(err, &can) {
		t.Fatalf("want continue-as-new, got %v", err)
	}
	if denied != redeploy || started != requestsPerRun-redeploy {
		t.Errorf("denied %d requests and started %d sandboxes, want %d and %d", denied, started, redeploy, requestsPerRun-redeploy)
	}
}

func TestNewPod(t *testing.T) {
	tests := []struct {
		name      string
		input     *pb.SandboxInput
		wantChart string
		wantErr   string
	}{
		{
			name:    "error - missing sandbox id",
			input:   &pb.SandboxInput{},
			wantErr: "sandbox_id",
		},
		{
			name:    "error - a type neither served nor built in",
			input:   &pb.SandboxInput{SandboxId: "sb-1", TypeName: "vm"},
			wantErr: `"vm"`,
		},
		{
			name:      "success - a served type renders its chart",
			input:     &pb.SandboxInput{SandboxId: "sb-1", TypeName: "app"},
			wantChart: "microvm",
		},
		{
			name:      "success - a container renders its chart",
			input:     &pb.SandboxInput{SandboxId: "sb-1", TypeName: "container"},
			wantChart: "sandbox",
		},
		{
			name:      "success - an unserved built-in renders its chart, so a sandbox outlives a redeploy",
			input:     &pb.SandboxInput{SandboxId: "sb-1", TypeName: "microvm"},
			wantChart: "microvm",
		},
		{
			name:      "success - a spec renders whatever types the worker serves",
			input:     &pb.SandboxInput{SandboxId: "sb-1", TypeName: "gone", Spec: &pb.TypeSpec{Chart: "microvm", Image: "gone:1"}},
			wantChart: "microvm",
		},
		{
			name:      "success - a spec outranks the served type of its name",
			input:     &pb.SandboxInput{SandboxId: "sb-1", TypeName: "app", Spec: &pb.TypeSpec{Chart: "sandbox", Image: "app:0"}},
			wantChart: "sandbox",
		},
		{
			name:      "success - a sandbox started before types renders the container chart",
			input:     &pb.SandboxInput{SandboxId: "sb-1"},
			wantChart: "sandbox",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := newPod(tt.input, nil, nil, Pods{}, map[string]sandboxType{"app": {chart: "microvm", image: "app:1"}})
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if p.typ.chart != tt.wantChart {
				t.Errorf("renders chart %q, want %q", p.typ.chart, tt.wantChart)
			}
		})
	}
}

// leaseEvent is a signal the test delivers at a workflow-time offset.
type leaseEvent struct {
	at        time.Duration
	release   bool
	requester string
	mode      pb.Mode
}

func deliver(env *testsuite.TestWorkflowEnvironment, events []leaseEvent) {
	for _, ev := range events {
		env.RegisterDelayedCallback(func() {
			if ev.release {
				env.SignalWorkflow(pb.LeaseReleaseSignalName, &pb.LeaseReleaseInput{Requester: identity(ev.requester)})
				return
			}
			env.SignalWorkflow(pb.LeaseRequestSignalName, &pb.LeaseRequestInput{Requester: identity(ev.requester), Mode: ev.mode})
		}, ev.at)
	}
}

func TestSandboxWorkflow_Execute(t *testing.T) {
	const requester, gone, late = "agent-1", "agent-gone", "agent-late"
	rendered := []*kubev1.Resource{
		{Id: "pod", ManifestYaml: []byte("apiVersion: v1\nkind: Pod\nmetadata: {name: sandbox-sb-1, namespace: ns-1}\n")},
		{Id: "policy", ManifestYaml: []byte("apiVersion: networking.k8s.io/v1\nkind: NetworkPolicy\nmetadata: {name: sandbox-sb-1, namespace: ns-1}\n")},
	}
	named := []*kubev1.ResourceIdentifier{
		{Id: "pod", ApiVersion: "v1", Kind: "Pod", Name: "sandbox-sb-1", Namespace: "ns-1"},
		{Id: "policy", ApiVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy", Name: "sandbox-sb-1", Namespace: "ns-1"},
	}
	created := []*kubev1.ResourceIdentifier{
		{Id: "pod", ApiVersion: "v1", Kind: "Pod", Name: "sandbox-sb-1", Namespace: "ns-1", Uid: "uid-1"},
		{Id: "policy", ApiVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy", Name: "sandbox-sb-1", Namespace: "ns-1", Uid: "uid-2"},
	}
	tests := []struct {
		name                string
		spec                *pb.TypeSpec
		events              []leaseEvent
		requestDuringDelete bool
		renderErr           error
		createErr           error
		readyErr            error
		deleteErr           error
		wantOwners          []string
		wantDenied          []string
		wantDuration        time.Duration
		wantErr             bool
	}{
		{
			name:         "success - no request, pod deleted after grace",
			wantDuration: grace,
		},
		{
			name:         "success - a spec its worker no longer serves renders, its pod leased then deleted",
			spec:         &pb.TypeSpec{Chart: "microvm", Image: "app:1"},
			events:       []leaseEvent{{requester: requester}},
			wantOwners:   []string{requester},
			wantDuration: leaseDuration + grace,
		},
		{
			name:         "success - request during pod creation granted once the pod is ready",
			events:       []leaseEvent{{requester: requester}},
			wantOwners:   []string{requester},
			wantDuration: leaseDuration + grace,
		},
		{
			name: "success - owner extends",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
			},
			wantOwners:   []string{requester, requester},
			wantDuration: 5*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - stranger denied while the lease is live",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: "agent-2"},
			},
			wantOwners:   []string{requester},
			wantDenied:   []string{"agent-2"},
			wantDuration: leaseDuration + grace,
		},
		{
			name: "success - a read is granted write and holds the pod alone",
			events: []leaseEvent{
				{requester: requester, mode: pb.Mode_MODE_READ},
				{at: 5 * time.Minute, requester: "agent-2", mode: pb.Mode_MODE_READ},
			},
			wantOwners:   []string{requester},
			wantDenied:   []string{"agent-2"},
			wantDuration: leaseDuration + grace,
		},
		{
			name: "success - stranger granted after expiry",
			events: []leaseEvent{
				{requester: requester},
				{at: 16 * time.Minute, requester: "agent-2"},
			},
			wantOwners:   []string{requester, "agent-2"},
			wantDuration: 16*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - release then stranger granted",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, release: true, requester: requester},
				{at: 6 * time.Minute, requester: "agent-2"},
			},
			wantOwners:   []string{requester, "agent-2"},
			wantDuration: 6*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - requester gone leaves the sandbox ownerless",
			events: []leaseEvent{
				{at: time.Minute, requester: gone},
				{at: 2 * time.Minute, requester: requester},
			},
			wantOwners:   []string{requester},
			wantDuration: 2*time.Minute + leaseDuration + grace,
		},
		{
			name:                "success - request during pod deletion denied",
			requestDuringDelete: true,
			wantDenied:          []string{late},
			wantDuration:        grace,
		},
		{
			name:       "error - render fails, nothing to delete",
			events:     []leaseEvent{{requester: requester}},
			renderErr:  errCluster,
			wantDenied: []string{requester},
			wantErr:    true,
		},
		{
			name:       "error - create fails, each rendered resource deleted by name",
			events:     []leaseEvent{{requester: requester}},
			createErr:  errCluster,
			wantDenied: []string{requester},
			wantErr:    true,
		},
		{
			name:       "error - pod never ready, pod deleted",
			events:     []leaseEvent{{requester: requester}},
			readyErr:   errCluster,
			wantDenied: []string{requester},
			wantErr:    true,
		},
		{
			name:       "error - delete fails after the pod never became ready",
			events:     []leaseEvent{{requester: requester}},
			readyErr:   errCluster,
			deleteErr:  errCluster,
			wantDenied: []string{requester},
			wantErr:    true,
		},
		{
			name:      "error - delete fails after serving",
			deleteErr: errCluster,
			wantErr:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			env.SetStartTime(start)

			render := helmmocks.NewMockHelmActivities(t)
			kube := kubemocks.NewMockKubernetesActivities(t)
			helmv1.RegisterHelmActivities(env, render)
			kubev1.RegisterKubernetesActivities(env, kube)
			// Registrations must precede any env.On… mock.
			client := pb.NewTestSandboxesClient(env, Workflows{pods: Pods{Namespace: "ns-1"}}, nil)

			// The worker serves no types, as after a redeploy that dropped the spec's.
			input, typ := &pb.SandboxInput{SandboxId: "sb-1"}, builtinTypes["container"]
			if tt.spec != nil {
				input.TypeName, input.Spec, typ = "app", tt.spec, typeOf(tt.spec)
			}
			render.EXPECT().RenderChart(mock.Anything, mock.MatchedBy(func(req *helmv1.RenderChartInput) bool {
				return req.GetChart() == typ.chart && req.GetReleaseName() == "sandbox-sb-1" && strings.Contains(req.GetValuesYaml(), TaskQueue("sb-1")) && strings.Contains(req.GetValuesYaml(), typ.image)
			})).Return(&helmv1.RenderChartOutput{Resources: rendered}, tt.renderErr).Once()

			// A failed creation must delete and deny at once: neither may wait on the other.
			concurrent := (tt.createErr != nil || tt.readyErr != nil) && len(tt.events) > 0
			deleteStarted, deniedSent := make(chan struct{}), make(chan struct{})
			meet := func(mine, theirs chan struct{}) {
				if !concurrent {
					return
				}
				close(mine)
				select {
				case <-theirs:
				case <-time.After(5 * time.Second):
					t.Error("deleting and denying waited on each other")
				}
			}

			var ready bool
			if tt.renderErr == nil {
				kube.EXPECT().Create(mock.Anything, mock.MatchedBy(func(req *kubev1.CreateInput) bool {
					return proto.Equal(req, &kubev1.CreateInput{Resources: rendered})
				})).Return(&kubev1.CreateOutput{Resources: created}, tt.createErr).Once()

				wantDeleted := created
				if tt.createErr != nil {
					wantDeleted = named
				} else {
					kube.EXPECT().Ready(mock.Anything, mock.MatchedBy(func(req *kubev1.ReadyInput) bool {
						return proto.Equal(req, &kubev1.ReadyInput{Resources: created})
					})).Run(func(context.Context, *kubev1.ReadyInput) { ready = tt.readyErr == nil }).Return(&kubev1.ReadyOutput{}, tt.readyErr).Once()
				}
				kube.EXPECT().Delete(mock.Anything, mock.MatchedBy(func(req *kubev1.DeleteInput) bool {
					return proto.Equal(req, &kubev1.DeleteInput{Resources: wantDeleted})
				})).Run(func(context.Context, *kubev1.DeleteInput) {
					meet(deleteStarted, deniedSent)
					if tt.requestDuringDelete {
						env.SignalWorkflow(pb.LeaseRequestSignalName, &pb.LeaseRequestInput{Requester: identity(late)})
					}
				}).Return(&kubev1.DeleteOutput{}, tt.deleteErr).Once()
			}

			var owners, denied []string
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, pb.SandboxLeaseGrantSignalName, mock.Anything).
				Return(func(_, workflowID, _, _ string, arg any) error {
					if !ready {
						t.Error("lease granted before the pod was ready")
					}
					if workflowID == gone {
						return errRequesterGone
					}
					lease := arg.(*pb.SandboxLeaseGrantInput).GetLease()
					owner := lease.GetOwner().GetWorkflowId()
					owners = append(owners, owner)
					if workflowID != owner {
						t.Errorf("lease sent to %q, owner is %q", workflowID, owner)
					}
					if lease.GetTaskQueue() != TaskQueue("sb-1") {
						t.Errorf("lease names queue %q", lease.GetTaskQueue())
					}
					if lease.GetMode() != pb.Mode_MODE_WRITE {
						t.Errorf("lease granted %v", lease.GetMode())
					}
					return nil
				})
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, pb.SandboxLeaseDenySignalName, mock.Anything).
				Return(func(_, workflowID, _, _ string, arg any) error {
					if arg.(*pb.SandboxLeaseDenyInput).GetReason() == "" {
						t.Error("denied without a reason")
					}
					meet(deniedSent, deleteStarted)
					denied = append(denied, workflowID)
					return nil
				})

			deliver(env, tt.events)

			err := client.Sandbox(context.Background(), input)
			if tt.wantErr {
				if err == nil {
					t.Fatal("want error, got none")
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if strings.Join(owners, ",") != strings.Join(tt.wantOwners, ",") {
				t.Errorf("leases went to %v, want %v", owners, tt.wantOwners)
			}
			if strings.Join(denied, ",") != strings.Join(tt.wantDenied, ",") {
				t.Errorf("denials went to %v, want %v", denied, tt.wantDenied)
			}
			if got := env.Now().Sub(start); !tt.wantErr && got != tt.wantDuration {
				t.Errorf("sandbox lived %v, want %v", got, tt.wantDuration)
			}
		})
	}
}

// grant is a lease the test saw sent, at a workflow-time offset.
type grant struct {
	at    time.Duration
	owner string
	mode  pb.Mode
}

func TestReadWriteSandboxWorkflow_Execute(t *testing.T) {
	const read, write = pb.Mode_MODE_READ, pb.Mode_MODE_WRITE
	const gone = "agent-gone"
	tests := []struct {
		name         string
		events       []leaseEvent
		queryAt      time.Duration
		wantLeases   []string
		wantGrants   []grant
		wantDuration time.Duration
	}{
		{
			name:         "success - no request, pod deleted after grace",
			wantDuration: grace,
		},
		{
			name:         "success - a write on an idle pod is granted at once",
			events:       []leaseEvent{{requester: "agent-1", mode: write}},
			wantGrants:   []grant{{0, "agent-1", write}},
			wantDuration: leaseDuration + grace,
		},
		{
			name: "success - an unset mode asks for write",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2"},
			},
			wantGrants:   []grant{{0, "agent-1", read}, {leaseDuration, "agent-2", write}},
			wantDuration: 2*leaseDuration + grace,
		},
		{
			name: "success - reads share the pod",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
			},
			queryAt:      2 * time.Minute,
			wantLeases:   []string{"agent-1", "agent-2"},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}},
			wantDuration: time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a read waits behind a live write",
			events: []leaseEvent{
				{requester: "agent-1", mode: write},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 5 * time.Minute, release: true, requester: "agent-1"},
			},
			queryAt:      2 * time.Minute,
			wantLeases:   []string{"agent-1"},
			wantGrants:   []grant{{0, "agent-1", write}, {5 * time.Minute, "agent-2", read}},
			wantDuration: 5*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a write waits for the last reader's release",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, requester: "agent-3", mode: write},
				{at: 3 * time.Minute, release: true, requester: "agent-1"},
				{at: 4 * time.Minute, release: true, requester: "agent-2"},
			},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}, {4 * time.Minute, "agent-3", write}},
			wantDuration: 4*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a write waits for the last reader's expiry",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, requester: "agent-3", mode: write},
			},
			queryAt:      leaseDuration + 30*time.Second,
			wantLeases:   []string{"agent-2"},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}, {time.Minute + leaseDuration, "agent-3", write}},
			wantDuration: time.Minute + 2*leaseDuration + grace,
		},
		{
			name: "success - a read behind a waiting write waits",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: write},
				{at: 2 * time.Minute, requester: "agent-3", mode: read},
				{at: 3 * time.Minute, release: true, requester: "agent-1"},
				{at: 4 * time.Minute, release: true, requester: "agent-2"},
			},
			wantGrants:   []grant{{0, "agent-1", read}, {3 * time.Minute, "agent-2", write}, {4 * time.Minute, "agent-3", read}},
			wantDuration: 4*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a reader renews while a write waits",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: write},
				{at: 10 * time.Minute, requester: "agent-1", mode: read},
			},
			queryAt:      11 * time.Minute,
			wantLeases:   []string{"agent-1"},
			wantGrants:   []grant{{0, "agent-1", read}, {10 * time.Minute, "agent-1", read}, {10*time.Minute + leaseDuration, "agent-2", write}},
			wantDuration: 10*time.Minute + 2*leaseDuration + grace,
		},
		{
			name: "success - a released lease holds the pod until grace past its expiry",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, release: true, requester: "agent-2"},
			},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}},
			wantDuration: time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a renewal keeps the mode held",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: 5 * time.Minute, requester: "agent-1", mode: write},
				{at: 6 * time.Minute, requester: "agent-2", mode: read},
			},
			wantGrants:   []grant{{0, "agent-1", read}, {5 * time.Minute, "agent-1", read}, {6 * time.Minute, "agent-2", read}},
			wantDuration: 6*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a waiter gone at its turn is skipped",
			events: []leaseEvent{
				{requester: "agent-1", mode: write},
				{at: time.Minute, requester: gone, mode: write},
				{at: 2 * time.Minute, requester: "agent-2", mode: read},
				{at: 3 * time.Minute, release: true, requester: "agent-1"},
			},
			wantGrants:   []grant{{0, "agent-1", write}, {3 * time.Minute, "agent-2", read}},
			wantDuration: 3*time.Minute + leaseDuration + grace,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			env.SetStartTime(start)

			// Pod failures are tested through Sandbox, which shares them.
			render := helmmocks.NewMockHelmActivities(t)
			kube := kubemocks.NewMockKubernetesActivities(t)
			helmv1.RegisterHelmActivities(env, render)
			kubev1.RegisterKubernetesActivities(env, kube)
			client := pb.NewTestSandboxesClient(env, Workflows{}, nil)
			render.EXPECT().RenderChart(mock.Anything, mock.Anything).Return(&helmv1.RenderChartOutput{}, nil).Once()
			kube.EXPECT().Create(mock.Anything, mock.Anything).Return(&kubev1.CreateOutput{Resources: []*kubev1.ResourceIdentifier{{Id: "pod"}}}, nil).Once()
			kube.EXPECT().Ready(mock.Anything, mock.Anything).Return(&kubev1.ReadyOutput{}, nil).Once()
			kube.EXPECT().Delete(mock.Anything, mock.Anything).Return(&kubev1.DeleteOutput{}, nil).Once()

			var grants []grant
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, pb.SandboxLeaseGrantSignalName, mock.Anything).
				Return(func(_, workflowID, _, _ string, arg any) error {
					if workflowID == gone {
						return errRequesterGone
					}
					lease := arg.(*pb.SandboxLeaseGrantInput).GetLease()
					grants = append(grants, grant{env.Now().Sub(start), lease.GetOwner().GetWorkflowId(), lease.GetMode()})
					return nil
				})
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, pb.SandboxLeaseDenySignalName, mock.Anything).
				Return(func(_, workflowID, _, _ string, _ any) error {
					t.Errorf("%s denied", workflowID)
					return nil
				})

			deliver(env, tt.events)
			var leases []string
			if tt.wantLeases != nil {
				env.RegisterDelayedCallback(func() {
					val, err := env.QueryWorkflow(pb.GetLeasesQueryName)
					var out pb.GetLeasesOutput
					if err == nil {
						err = val.Get(&out)
					}
					if err != nil {
						t.Errorf("GetLeases: %v", err)
					}
					for _, l := range out.GetLeases() {
						leases = append(leases, l.GetOwner().GetWorkflowId())
					}
				}, tt.queryAt)
			}

			if err := client.ReadWriteSandbox(context.Background(), &pb.SandboxInput{SandboxId: "sb-1"}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !slices.Equal(grants, tt.wantGrants) {
				t.Errorf("granted %v, want %v", grants, tt.wantGrants)
			}
			if !slices.Equal(leases, tt.wantLeases) {
				t.Errorf("GetLeases listed %v at %v, want %v", leases, tt.queryAt, tt.wantLeases)
			}
			for _, ev := range tt.events {
				if !ev.release && ev.requester != gone && !slices.ContainsFunc(grants, func(g grant) bool { return g.owner == ev.requester }) {
					t.Errorf("%s never answered", ev.requester)
				}
			}
			if got := env.Now().Sub(start); got != tt.wantDuration {
				t.Errorf("sandbox lived %v, want %v", got, tt.wantDuration)
			}
		})
	}
}
