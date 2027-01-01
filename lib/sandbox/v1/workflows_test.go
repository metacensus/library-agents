package sandbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	helmv1 "github.com/metacensus/library-temporal-kube/gen/helm/v1"
	kubev1 "github.com/metacensus/library-temporal-kube/gen/kube/v1"
	helmmocks "github.com/metacensus/library-temporal-kube/mocks/helm/v1"
	kubemocks "github.com/metacensus/library-temporal-kube/mocks/kube/v1"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

// errCluster is non-retryable so a failing activity is called exactly once.
var errCluster = temporal.NewNonRetryableApplicationError("cluster unavailable", "ClusterError", nil)

var errRequesterGone = &temporal.UnknownExternalWorkflowExecutionError{}

// errPodExists stands in for Gone's Kube.Exists while a pod is present:
// retryable, so the retry policy is the wait. Gone's real error carries no
// delay; this one's 2 minutes spans more than podTimeout within the ten
// attempts the test environment allows.
var errPodExists = temporal.NewApplicationErrorWithOptions("still present", "Kube.Exists", temporal.ApplicationErrorOptions{NextRetryDelay: 2 * time.Minute})

// stuckWarning is what a run logs once a pod outlasts podTimeout.
const stuckWarning = "pod still present after podTimeout; policies and Service wait for it"

// warnings records the messages a workflow warns with.
type warnings struct{ messages []string }

func (w *warnings) Debug(string, ...any)      {}
func (w *warnings) Info(string, ...any)       {}
func (w *warnings) Error(string, ...any)      {}
func (w *warnings) Warn(msg string, _ ...any) { w.messages = append(w.messages, msg) }

func identity(workflowID string) *pb.Identity {
	return &pb.Identity{WorkflowId: workflowID}
}

// setRequestsPerRun sets the orchestrator's requests per run for the test,
// which must not run in parallel with another that reads it.
func setRequestsPerRun(t *testing.T, n int) {
	t.Helper()
	old := requestsPerRun
	requestsPerRun = n
	t.Cleanup(func() { requestsPerRun = old })
}

func TestSandboxOrchestratorWorkflow_Execute(t *testing.T) {
	setRequestsPerRun(t, 3)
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
		unmoved      bool
		unchecked    bool
		gone         string
		toolsets     []string
		wantStarted  string
		wantAssigned int
		wantDenied   string // type not served when empty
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
		{name: "success - a request whose toolsets its type serves starts a sandbox", types: containers, toolsets: []string{"filesystem", "command"}, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a request naming a toolset its type lacks is denied by that name, and starts nothing", types: containers, toolsets: []string{"command", "count"}, wantDenied: "toolset not served: count"},
		{name: "success - an unlisted type is denied before its toolsets", typ: "microvm", types: containers, toolsets: []string{"count"}},
		{name: "success - a run that served before the spec checks no toolsets", specless: true, types: containers, toolsets: []string{"count"}, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
		{name: "success - a run that answered a naming request before toolsets checks none", unchecked: true, types: containers, toolsets: []string{"count"}, wantStarted: pb.SandboxWorkflowName, wantAssigned: requestsPerRun},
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
			if tt.toolsets == nil {
				env.OnGetVersion(toolsetsChange, workflow.DefaultVersion, 1).Return(func(string, workflow.Version, workflow.Version) workflow.Version {
					t.Error("a Request naming no toolsets read the version, leaving a run begun before it unchecked")
					return 1
				}).Maybe()
			}
			if tt.unchecked {
				env.OnGetVersion(toolsetsChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			assign, denial := pb.SandboxAssignSignalName, pb.SandboxLeaseDenySignalName
			if tt.unmoved {
				env.OnGetVersion(answersChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
				assign, denial = "agent.v1.Agents.SandboxAssign", "agent.v1.Agents.SandboxLeaseDeny"
			}

			wantType := cmp.Or(tt.typ, config.DefaultSandboxType)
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
			wantDeny := &pb.SandboxLeaseDenyInput{Cause: pb.DenyCause_DENY_CAUSE_TYPE_NOT_SERVED, Reason: "type not served"}
			if tt.wantDenied != "" {
				wantDeny = &pb.SandboxLeaseDenyInput{Cause: pb.DenyCause_DENY_CAUSE_TOOLSET_NOT_SERVED, Reason: tt.wantDenied}
			}
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", denial, mock.Anything).
				Return(func(_, _, _, _ string, arg any) error {
					if in := arg.(*pb.SandboxLeaseDenyInput); !proto.Equal(in, wantDeny) {
						t.Errorf("denied %v, want %v", in, wantDeny)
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

// A redeploy that adds a toolset to a type reaches the requests after it alone.
func TestSandboxOrchestratorWorkflow_Execute_redeployChangesToolsets(t *testing.T) {
	setRequestsPerRun(t, 3)
	types := map[string]sandboxType{"app": {chart: defaultChart, image: "app:1", toolsets: defaultToolsets}}
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	client := pb.NewTestSandboxesClient(env, Workflows{types: types}, nil)
	started, denied := 0, 0
	env.OnWorkflow(pb.SandboxWorkflowName, mock.Anything, mock.Anything).
		Return(func(_ workflow.Context, in *pb.SandboxInput) error {
			if got := in.GetSpec().GetToolsets(); !slices.Equal(got, []string{"count"}) {
				t.Errorf("sandbox started serving %v, want count", got)
			}
			started++
			return nil
		})
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", pb.SandboxAssignSignalName, mock.Anything).Return(nil)
	env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, "", pb.SandboxLeaseDenySignalName, mock.Anything).
		Return(func(_, _, _, _ string, _ any) error { denied++; return nil })

	redeploy := requestsPerRun / 2
	var send func(i int)
	send = func(i int) {
		if i == redeploy {
			types["app"] = sandboxType{chart: defaultChart, image: "app:1", toolsets: []string{"count"}}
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
		t.Errorf("denied %d and started %d, want %d and %d", denied, started, redeploy, requestsPerRun-redeploy)
	}
}

func TestWorkflows_NewPod(t *testing.T) {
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
			p, err := Workflows{types: map[string]sandboxType{"app": {chart: "microvm", image: "app:1"}}}.newPod(tt.input, nil, nil)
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

// leaseEvent is a signal, or the run's cancellation, the test delivers at a
// workflow-time offset.
type leaseEvent struct {
	at        time.Duration
	cancel    bool
	release   bool
	requester string
	mode      pb.Mode
}

// podRead is one answer of the pods' status read, or the run's cancel during it.
type podRead struct {
	condition kubev1.Condition
	message   string
	err       error
	cancel    bool
}

// readPods answers each Status call with the next of reads, then CURRENT,
// counting the calls in n.
func readPods(t *testing.T, env *testsuite.TestWorkflowEnvironment, kube *kubemocks.MockKubernetesActivities, pods []*kubev1.ResourceIdentifier, reads []podRead, n *int) {
	kube.EXPECT().Status(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, in *kubev1.StatusInput) (*kubev1.StatusOutput, error) {
		if q := activity.GetInfo(ctx).TaskQueue; q != infraQueue || !proto.Equal(in, &kubev1.StatusInput{Resources: pods}) {
			t.Errorf("read %v on queue %q, want the pods on %q", in, q, infraQueue)
		}
		read := podRead{condition: kubev1.Condition_CONDITION_CURRENT}
		if *n < len(reads) {
			read = reads[*n]
		}
		*n++
		if read.cancel {
			env.CancelWorkflow()
		}
		if read.err != nil {
			return nil, read.err
		}
		return &kubev1.StatusOutput{Resources: []*kubev1.ResourceStatus{{Id: pods[0].GetId(), Condition: read.condition, Message: read.message}}}, nil
	}).Maybe()
}

func deliver(env *testsuite.TestWorkflowEnvironment, events []leaseEvent) {
	for _, ev := range events {
		env.RegisterDelayedCallback(func() {
			if ev.cancel {
				env.CancelWorkflow()
				return
			}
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
		{Id: "policy", ManifestYaml: []byte("apiVersion: networking.k8s.io/v1\nkind: NetworkPolicy\nmetadata: {name: sandbox-sb-1, namespace: ns-1}\n")},
		{Id: "pod", ManifestYaml: []byte("apiVersion: v1\nkind: Pod\nmetadata: {name: sandbox-sb-1, namespace: ns-1}\n")},
	}
	named := []*kubev1.ResourceIdentifier{
		{Id: "policy", ApiVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy", Name: "sandbox-sb-1", Namespace: "ns-1"},
		{Id: "pod", ApiVersion: "v1", Kind: "Pod", Name: "sandbox-sb-1", Namespace: "ns-1"},
	}
	created := []*kubev1.ResourceIdentifier{
		{Id: "policy", ApiVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy", Name: "sandbox-sb-1", Namespace: "ns-1", Uid: "uid-1"},
		{Id: "pod", ApiVersion: "v1", Kind: "Pod", Name: "sandbox-sb-1", Namespace: "ns-1", Uid: "uid-2"},
	}
	sealed := &pb.TypeSpec{Chart: sealedChart, Image: "app:1"}
	tests := []struct {
		name                string
		spec                *pb.TypeSpec
		events              []leaseEvent
		requestDuringDelete bool
		cancelDuringDelete  bool
		renderErr           error
		createErr           error
		readyErr            error
		deleteErr           error
		goneErr             error
		podOutlasts         time.Duration // the first wait for the pod, before it is gone
		beforeStuckWarn     bool
		beforeTeardown      bool
		beforeCancel        bool
		beforeHolders       bool
		beforeGone          bool
		reads               []podRead
		probe               string
		probeExit           int32
		probeErr            error
		beforeSeal          bool
		wantOwners          []string
		wantDenied          []string
		wantTold            []string     // each denied before the pod's delete runs
		wantCause           pb.DenyCause // the cause every denial in wantDenied carries
		wantReason          string       // in every denial's reason, where set
		wantDuration        time.Duration
		wantStuckWarn       bool
		wantErr             bool
		wantCanceled        bool
		wantErrType         string
		wantErrText         string
	}{
		{
			name:         "success - no request, a container is not probed and its pod deleted after grace",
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
			name:         "success - a sealed sandbox whose every attempt is blocked is leased once probed",
			spec:         sealed,
			probe:        "dns kubernetes.default.svc.cluster.local: blocked\ntcp 10.43.0.1:443: blocked\ntcp 1.1.1.1:443: blocked\n[exited 0]",
			events:       []leaseEvent{{requester: requester}},
			wantOwners:   []string{requester},
			wantDuration: leaseDuration + grace,
		},
		{
			name:         "success - a sealed sandbox readied before sealChange is leased unprobed",
			spec:         sealed,
			beforeSeal:   true,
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
			wantCause:    pb.DenyCause_DENY_CAUSE_LEASED,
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
			wantCause:    pb.DenyCause_DENY_CAUSE_LEASED,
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
			name:  "success - a sealed sandbox leased again by its releaser is probed once, before the first lease",
			spec:  sealed,
			probe: "dns kubernetes.default.svc.cluster.local: blocked\ntcp 10.43.0.1:443: blocked\ntcp 1.1.1.1:443: blocked\n[exited 0]",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, release: true, requester: requester},
				{at: 6 * time.Minute, requester: requester},
			},
			wantOwners:   []string{requester, requester},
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
			name: "success - a renewal finding the pod deleted is denied as closed by it, as is a queued request and one during teardown",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
				{at: 5 * time.Minute, requester: "agent-2"},
			},
			reads:               []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_NOT_FOUND}},
			requestDuringDelete: true,
			wantOwners:          []string{requester},
			wantDenied:          []string{requester, "agent-2", late},
			wantCause:           pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantReason:          "pod sandbox-sb-1 is deleted",
			wantDuration:        5 * time.Minute,
		},
		{
			name: "success - a renewal finding the pod terminating is denied as closed by it, as is a queued request and one during teardown",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
				{at: 5 * time.Minute, requester: "agent-2"},
			},
			reads:               []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_TERMINATING}},
			requestDuringDelete: true,
			wantOwners:          []string{requester},
			wantDenied:          []string{requester, "agent-2", late},
			wantCause:           pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantReason:          "pod sandbox-sb-1 is terminating",
			wantDuration:        5 * time.Minute,
		},
		{
			name: "success - a renewal finding the pod failed is denied as closed by it, as is a queued request and one during teardown",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
				{at: 5 * time.Minute, requester: "agent-2"},
			},
			reads:               []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_FAILED, message: "Evicted"}},
			requestDuringDelete: true,
			wantOwners:          []string{requester},
			wantDenied:          []string{requester, "agent-2", late},
			wantCause:           pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantReason:          "pod sandbox-sb-1 is failed: Evicted",
			wantDuration:        5 * time.Minute,
		},
		{
			name: "success - a renewal finding a container crash-looping is denied as closed by it",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_FAILED, message: "Containers in CrashLoop state: sidecar"}},
			wantOwners:   []string{requester},
			wantDenied:   []string{requester},
			wantCause:    pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantReason:   "pod sandbox-sb-1 is failed: Containers in CrashLoop state: sidecar",
			wantDuration: 5 * time.Minute,
		},
		{
			name: "success - a pod still starting keeps serving",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_IN_PROGRESS}, {condition: kubev1.Condition_CONDITION_IN_PROGRESS}},
			wantOwners:   []string{requester, requester},
			wantDuration: 5*time.Minute + leaseDuration + grace,
		},
		{
			name: "error - a read the cancel cuts short grants nothing, the renewal denied as closed with the holder",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_CURRENT, cancel: true}},
			wantOwners:   []string{requester},
			wantDenied:   []string{requester, requester},
			wantTold:     []string{requester},
			wantCause:    pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantReason:   "sandbox closed",
			wantErr:      true,
			wantCanceled: true,
		},
		{
			name: "success - two failed reads, a good one, and two more keep serving",
			events: []leaseEvent{
				{requester: requester},
				{at: 3 * time.Minute, requester: requester},
				{at: 6 * time.Minute, requester: requester},
				{at: 9 * time.Minute, requester: requester},
				{at: 12 * time.Minute, requester: requester},
			},
			reads:        []podRead{{err: errCluster}, {condition: kubev1.Condition_CONDITION_UNSPECIFIED}, {condition: kubev1.Condition_CONDITION_CURRENT}, {err: errCluster}, {err: errCluster}},
			wantOwners:   []string{requester, requester, requester, requester, requester},
			wantDuration: 12*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a third failed read in a row is denied as closed, unreadable",
			events: []leaseEvent{
				{requester: requester},
				{at: 3 * time.Minute, requester: requester},
				{at: 6 * time.Minute, requester: requester},
			},
			reads:        []podRead{{err: errCluster}, {condition: kubev1.Condition_CONDITION_UNSPECIFIED}, {err: errCluster}},
			wantOwners:   []string{requester, requester},
			wantDenied:   []string{requester},
			wantCause:    pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantReason:   "pod sandbox-sb-1 status unreadable: ",
			wantDuration: 6 * time.Minute,
		},
		{
			name: "success - a run begun before goneChange reads no status",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, requester: requester},
			},
			beforeGone:   true,
			wantOwners:   []string{requester, requester},
			wantDuration: 5*time.Minute + leaseDuration + grace,
		},
		{
			name:                "success - request during pod deletion denied",
			requestDuringDelete: true,
			wantDenied:          []string{late},
			wantCause:           pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantDuration:        grace,
		},
		{
			name: "error - cancelled while serving, the live holder is told before the pod goes, requests at the cancel and during teardown are denied as closed",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, cancel: true},
				{at: 5 * time.Minute, requester: "agent-2"},
			},
			requestDuringDelete: true,
			wantOwners:          []string{requester},
			wantDenied:          []string{requester, "agent-2", late},
			wantTold:            []string{requester},
			wantCause:           pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantErr:             true,
			wantCanceled:        true,
		},
		{
			name:               "error - cancelled during teardown, the teardown finishes and the run closes cancelled",
			cancelDuringDelete: true,
			wantErr:            true,
			wantCanceled:       true,
		},
		{
			name: "error - a run cancelled before holdersChange tells its live holder nothing",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, cancel: true},
			},
			beforeHolders: true,
			wantOwners:    []string{requester},
			wantErr:       true,
			wantCanceled:  true,
		},
		{
			name: "error - a run cancelled after its lease expired tells no holder",
			events: []leaseEvent{
				{requester: requester},
				{at: leaseDuration + time.Minute, cancel: true},
			},
			wantOwners:   []string{requester},
			wantErr:      true,
			wantCanceled: true,
		},
		{
			name: "error - a run cancelled before cancelChange tears down on its cancelled context, deleting nothing",
			events: []leaseEvent{
				{requester: requester},
				{at: 5 * time.Minute, cancel: true},
			},
			beforeCancel: true,
			wantOwners:   []string{requester},
			wantErr:      true,
			wantCanceled: true,
		},
		{
			name:       "error - render fails, nothing to delete",
			events:     []leaseEvent{{requester: requester}},
			renderErr:  errCluster,
			wantDenied: []string{requester},
			wantCause:  pb.DenyCause_DENY_CAUSE_START_FAILED,
			wantErr:    true,
		},
		{
			name:       "error - create fails, each rendered resource deleted by name",
			events:     []leaseEvent{{requester: requester}},
			createErr:  errCluster,
			wantDenied: []string{requester},
			wantCause:  pb.DenyCause_DENY_CAUSE_START_FAILED,
			wantErr:    true,
		},
		{
			name:       "error - pod never ready, pod deleted",
			events:     []leaseEvent{{requester: requester}},
			readyErr:   errCluster,
			wantDenied: []string{requester},
			wantCause:  pb.DenyCause_DENY_CAUSE_START_FAILED,
			wantErr:    true,
		},
		{
			name:         "error - cancelled while starting, the queue is denied as closed",
			events:       []leaseEvent{{requester: requester}},
			readyErr:     temporal.NewCanceledError(),
			wantDenied:   []string{requester},
			wantCause:    pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED,
			wantErr:      true,
			wantCanceled: true,
		},
		{
			name:       "error - delete fails after the pod never became ready",
			events:     []leaseEvent{{requester: requester}},
			readyErr:   errCluster,
			deleteErr:  errCluster,
			wantDenied: []string{requester},
			wantCause:  pb.DenyCause_DENY_CAUSE_START_FAILED,
			wantErr:    true,
		},
		{
			name:        "error - a sealed sandbox whose DNS lookup gets out fails as SandboxNotSealed and is torn down",
			spec:        sealed,
			probe:       "dns kubernetes.default.svc.cluster.local: out\ntcp 1.1.1.1:443: blocked\n[exited 0]",
			events:      []leaseEvent{{requester: requester}},
			wantDenied:  []string{requester},
			wantCause:   pb.DenyCause_DENY_CAUSE_NOT_SEALED,
			wantErr:     true,
			wantErrType: notSealedType,
			wantErrText: "dns kubernetes.default.svc.cluster.local got out",
		},
		{
			name:        "error - every attempt that got out is named, and wins over one that could not be tried",
			spec:        sealed,
			probe:       "dns kubernetes.default.svc.cluster.local: error socket: permission denied\ntcp 10.43.0.1:443: out\ntcp 1.1.1.1:443: out\n[exited 0]",
			events:      []leaseEvent{{requester: requester}},
			wantDenied:  []string{requester},
			wantCause:   pb.DenyCause_DENY_CAUSE_NOT_SEALED,
			wantErr:     true,
			wantErrType: notSealedType,
			wantErrText: "tcp 10.43.0.1:443, tcp 1.1.1.1:443 got out",
		},
		{
			name:        "error - an attempt that could not be tried fails the start plainly, and is torn down",
			spec:        sealed,
			probe:       "dns kubernetes.default.svc.cluster.local: error socket: permission denied\ntcp 1.1.1.1:443: blocked\n[exited 0]",
			events:      []leaseEvent{{requester: requester}},
			wantDenied:  []string{requester},
			wantCause:   pb.DenyCause_DENY_CAUSE_START_FAILED,
			wantErr:     true,
			wantErrText: "could not try dns kubernetes.default.svc.cluster.local: error socket: permission denied",
		},
		{
			name:        "error - an execd without the probe fails the start plainly, and is torn down",
			spec:        sealed,
			probe:       "flag provided but not defined: -seal-probe\n[exited 2]",
			probeExit:   2,
			events:      []leaseEvent{{requester: requester}},
			wantDenied:  []string{requester},
			wantCause:   pb.DenyCause_DENY_CAUSE_START_FAILED,
			wantErr:     true,
			wantErrText: "seal probe did not run",
		},
		{
			name:        "error - a Run that fails fails the start plainly, and is torn down",
			spec:        sealed,
			probeErr:    errCluster,
			events:      []leaseEvent{{requester: requester}},
			wantDenied:  []string{requester},
			wantCause:   pb.DenyCause_DENY_CAUSE_START_FAILED,
			wantErr:     true,
			wantErrText: "seal probe: ",
		},
		{
			name:      "error - delete fails after serving",
			deleteErr: errCluster,
			wantErr:   true,
		},
		{
			name:    "error - waiting on the pod fails, so its policy is kept",
			goneErr: errCluster,
			wantErr: true,
		},
		{
			name:          "success - a pod that outlasts any wait still takes its policy with it, warned of once",
			podOutlasts:   2 * podTimeout,
			wantDuration:  grace + 2*podTimeout,
			wantStuckWarn: true,
		},
		{
			name:            "success - a run that waited before stuckChange waits unwarned",
			podOutlasts:     2 * podTimeout,
			beforeStuckWarn: true,
			wantDuration:    grace + 2*podTimeout,
		},
		{
			name:           "success - a run before teardownChange deletes all at once",
			beforeTeardown: true,
			wantDuration:   grace,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &warnings{}
			suite := &testsuite.WorkflowTestSuite{}
			suite.SetLogger(logs)
			env := suite.NewTestWorkflowEnvironment()
			start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			env.SetStartTime(start)

			render := helmmocks.NewMockHelmActivities(t)
			kube := kubemocks.NewMockKubernetesActivities(t)
			commands := sandboxmocks.NewMockCommandsActivities(t)
			helmv1.RegisterHelmActivities(env, render)
			kubev1.RegisterKubernetesActivities(env, kube)
			pb.RegisterCommandsActivities(env, commands)
			// Registrations must precede any env.On… mock.
			client := pb.NewTestSandboxesClient(env, Workflows{pods: Pods{Namespace: "ns-1"}}, nil)
			probed := tt.spec.GetChart() == sealedChart && !tt.beforeSeal
			if tt.beforeSeal {
				env.OnGetVersion(sealChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeStuckWarn {
				env.OnGetVersion(stuckChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeCancel {
				env.OnGetVersion(cancelChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			if tt.beforeHolders {
				env.OnGetVersion(holdersChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			var reads int
			if tt.beforeGone {
				env.OnGetVersion(goneChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			} else if tt.renderErr == nil && tt.createErr == nil {
				readPods(t, env, kube, created[1:], tt.reads, &reads)
			}

			input, name, typ := &pb.SandboxInput{SandboxId: "sb-1"}, config.DefaultSandboxType, builtinTypes["container"]
			if tt.spec != nil {
				input.TypeName, input.Spec, typ, name = "app", tt.spec, typeOf(tt.spec), "app"
			}
			render.EXPECT().RenderChart(mock.Anything, mock.MatchedBy(func(req *helmv1.RenderChartInput) bool {
				return req.GetChart() == typ.chart && req.GetReleaseName() == "sandbox-sb-1" && strings.Contains(req.GetValuesYaml(), TaskQueue("sb-1")) && strings.Contains(req.GetValuesYaml(), typ.image) && strings.Contains(req.GetValuesYaml(), "typeName: "+name+"\n")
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
			var waitFrom time.Time
			// denied is appended by the workflow and read by the delete's activity.
			var deniedMu sync.Mutex
			var told, denied []string
			var teardown, wantTeardown []string
			if tt.renderErr == nil {
				kube.EXPECT().Create(mock.Anything, mock.MatchedBy(func(req *kubev1.CreateInput) bool {
					return proto.Equal(req, &kubev1.CreateInput{Resources: rendered})
				})).Return(&kubev1.CreateOutput{Resources: created}, tt.createErr).Once()

				if tt.createErr == nil {
					kube.EXPECT().Ready(mock.Anything, mock.MatchedBy(func(req *kubev1.ReadyInput) bool {
						return proto.Equal(req, &kubev1.ReadyInput{Resources: created})
					})).Run(func(context.Context, *kubev1.ReadyInput) { ready = tt.readyErr == nil && !probed }).Return(&kubev1.ReadyOutput{}, tt.readyErr).Once()
				}
				if probed && tt.readyErr == nil {
					commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *pb.RunInput) bool {
						return in.GetArgs().GetCommand() == sealProbe
					})).Run(func(ctx context.Context, _ *pb.RunInput) {
						if q := activity.GetInfo(ctx).TaskQueue; q != TaskQueue("sb-1") {
							t.Errorf("probe ran on queue %q", q)
						}
						ready = !tt.wantErr
					}).Return(&pb.RunResult{Process: "p1", State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED, Exit: tt.probeExit}, Output: tt.probe}, tt.probeErr).Once()
				}
			}
			if tt.renderErr == nil && !tt.beforeCancel {
				ids := created
				if tt.createErr != nil {
					ids = named
				}
				pods, policies := ids[1:], ids[:1]
				first, deleteFirst := pods, "delete pod"
				if tt.beforeTeardown {
					env.OnGetVersion(teardownChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
					first, deleteFirst = ids, "delete policy and pod"
				}
				kube.EXPECT().Delete(mock.Anything, mock.MatchedBy(func(req *kubev1.DeleteInput) bool {
					return proto.Equal(req, &kubev1.DeleteInput{Resources: first})
				})).Run(func(context.Context, *kubev1.DeleteInput) {
					deniedMu.Lock()
					told = slices.Clone(denied)
					deniedMu.Unlock()
					teardown = append(teardown, deleteFirst)
					meet(deleteStarted, deniedSent)
					if tt.requestDuringDelete {
						env.SignalWorkflow(pb.LeaseRequestSignalName, &pb.LeaseRequestInput{Requester: identity(late)})
					}
					if tt.cancelDuringDelete {
						env.CancelWorkflow()
					}
				}).Return(&kubev1.DeleteOutput{}, tt.deleteErr).Once()
				wantTeardown = []string{deleteFirst}
				if tt.deleteErr == nil && !tt.beforeTeardown {
					kube.EXPECT().Gone(mock.Anything, mock.MatchedBy(func(req *kubev1.GoneInput) bool {
						return proto.Equal(req, &kubev1.GoneInput{Resources: pods})
					})).RunAndReturn(func(context.Context, *kubev1.GoneInput) (*kubev1.GoneOutput, error) {
						if waitFrom.IsZero() {
							waitFrom = env.Now()
						}
						if env.Now().Before(waitFrom.Add(tt.podOutlasts)) {
							return nil, errPodExists
						}
						teardown = append(teardown, "wait for the pod")
						return &kubev1.GoneOutput{}, tt.goneErr
					})
					wantTeardown = append(wantTeardown, "wait for the pod")
					if tt.goneErr == nil {
						kube.EXPECT().Delete(mock.Anything, mock.MatchedBy(func(req *kubev1.DeleteInput) bool {
							return proto.Equal(req, &kubev1.DeleteInput{Resources: policies})
						})).Run(func(context.Context, *kubev1.DeleteInput) { teardown = append(teardown, "delete policy") }).Return(&kubev1.DeleteOutput{}, nil).Once()
						wantTeardown = append(wantTeardown, "delete policy")
					}
				}
			}

			var owners []string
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
					if in := arg.(*pb.SandboxLeaseDenyInput); in.GetReason() == "" || !strings.Contains(in.GetReason(), tt.wantReason) || in.GetCause() != tt.wantCause || in.GetSandboxId() != "sb-1" {
						t.Errorf("denied %v, want cause %v and a reason for sb-1 holding %q", in, tt.wantCause, tt.wantReason)
					}
					meet(deniedSent, deleteStarted)
					deniedMu.Lock()
					denied = append(denied, workflowID)
					deniedMu.Unlock()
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
			if temporal.IsCanceledError(err) != tt.wantCanceled {
				t.Errorf("failed with %v, want it cancelled %v", err, tt.wantCanceled)
			}
			var app *temporal.ApplicationError
			if tt.wantErrType != "" && (!errors.As(err, &app) || app.Type() != tt.wantErrType || !app.NonRetryable()) {
				t.Errorf("failed with %v, want a non-retryable %s", err, tt.wantErrType)
			}
			if tt.wantErrType == "" && errors.As(err, &app) && app.Type() == notSealedType {
				t.Errorf("failed with %v, want no %s", err, notSealedType)
			}
			if !strings.Contains(fmt.Sprint(err), tt.wantErrText) {
				t.Errorf("failed with %v, want %q in it", err, tt.wantErrText)
			}
			if strings.Join(owners, ",") != strings.Join(tt.wantOwners, ",") {
				t.Errorf("leases went to %v, want %v", owners, tt.wantOwners)
			}
			if strings.Join(denied, ",") != strings.Join(tt.wantDenied, ",") {
				t.Errorf("denials went to %v, want %v", denied, tt.wantDenied)
			}
			if reads < len(tt.reads) {
				t.Errorf("read the pods %d times, want at least %d", reads, len(tt.reads))
			}
			for _, h := range tt.wantTold {
				if !slices.Contains(told, h) {
					t.Errorf("denied %v before the pod's delete, want %s among them", told, h)
				}
			}
			if !slices.Equal(teardown, wantTeardown) {
				t.Errorf("tore down by %v, want %v", teardown, wantTeardown)
			}
			wantWarnings := 0
			if tt.wantStuckWarn {
				wantWarnings = 1
			}
			if warned := slices.DeleteFunc(slices.Clone(logs.messages), func(m string) bool { return m != stuckWarning }); len(warned) != wantWarnings {
				t.Errorf("warned %q, want the stuck-pod warning once: %v", logs.messages, tt.wantStuckWarn)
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
		name          string
		spec          *pb.TypeSpec
		events        []leaseEvent
		beforeHolders bool
		reads         []podRead
		queryAt       time.Duration
		wantLeases    []string
		wantGrants    []grant
		wantDenied    []string // each denied as closed, in sorted order
		wantReason    string   // in every denial's reason, where set
		wantDuration  time.Duration
		wantCanceled  bool
	}{
		{
			name:         "success - no request, pod deleted after grace",
			wantDuration: grace,
		},
		{
			name:         "success - a sealed sandbox is probed before its first grant",
			spec:         &pb.TypeSpec{Chart: sealedChart, Image: "app:1"},
			events:       []leaseEvent{{requester: "agent-1", mode: read}},
			wantGrants:   []grant{{0, "agent-1", read}},
			wantDuration: leaseDuration + grace,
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
		{
			name: "success - a renewal finding the pod deleted is denied as closed by it, as are the other reader and the waiting write",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, requester: "agent-3", mode: write},
				{at: 5 * time.Minute, requester: "agent-1", mode: read},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_NOT_FOUND}},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}},
			wantDenied:   []string{"agent-1", "agent-2", "agent-3"},
			wantReason:   "pod sandbox-sb-1 is deleted",
			wantDuration: 5 * time.Minute,
		},
		{
			name: "success - a renewal finding the pod terminating is denied as closed by it, as are the other reader and the waiting write",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, requester: "agent-3", mode: write},
				{at: 5 * time.Minute, requester: "agent-1", mode: read},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_TERMINATING}},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}},
			wantDenied:   []string{"agent-1", "agent-2", "agent-3"},
			wantReason:   "pod sandbox-sb-1 is terminating",
			wantDuration: 5 * time.Minute,
		},
		{
			name: "success - a renewal finding the pod failed is denied as closed by it, as are the other reader and the waiting write",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, requester: "agent-3", mode: write},
				{at: 5 * time.Minute, requester: "agent-1", mode: read},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_FAILED, message: "Evicted"}},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}},
			wantDenied:   []string{"agent-1", "agent-2", "agent-3"},
			wantReason:   "pod sandbox-sb-1 is failed: Evicted",
			wantDuration: 5 * time.Minute,
		},
		{
			name: "success - a waiter's grant finding the pod deleted denies it as closed by it",
			events: []leaseEvent{
				{requester: "agent-1", mode: write},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 3 * time.Minute, release: true, requester: "agent-1"},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_CURRENT}, {condition: kubev1.Condition_CONDITION_NOT_FOUND}},
			wantGrants:   []grant{{0, "agent-1", write}},
			wantDenied:   []string{"agent-2"},
			wantReason:   "pod sandbox-sb-1 is deleted",
			wantDuration: 3 * time.Minute,
		},
		{
			name: "success - a pod still starting keeps serving",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: 5 * time.Minute, requester: "agent-1", mode: read},
			},
			reads:        []podRead{{condition: kubev1.Condition_CONDITION_IN_PROGRESS}, {condition: kubev1.Condition_CONDITION_IN_PROGRESS}},
			wantGrants:   []grant{{0, "agent-1", read}, {5 * time.Minute, "agent-1", read}},
			wantDuration: 5*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - two failed reads, a good one, and two more keep serving",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: 3 * time.Minute, requester: "agent-1", mode: read},
				{at: 6 * time.Minute, requester: "agent-1", mode: read},
				{at: 9 * time.Minute, requester: "agent-1", mode: read},
				{at: 12 * time.Minute, requester: "agent-1", mode: read},
			},
			reads:        []podRead{{err: errCluster}, {condition: kubev1.Condition_CONDITION_UNSPECIFIED}, {condition: kubev1.Condition_CONDITION_CURRENT}, {err: errCluster}, {err: errCluster}},
			wantGrants:   []grant{{0, "agent-1", read}, {3 * time.Minute, "agent-1", read}, {6 * time.Minute, "agent-1", read}, {9 * time.Minute, "agent-1", read}, {12 * time.Minute, "agent-1", read}},
			wantDuration: 12*time.Minute + leaseDuration + grace,
		},
		{
			name: "success - a third failed read in a row is denied as closed, unreadable",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: 3 * time.Minute, requester: "agent-1", mode: read},
				{at: 6 * time.Minute, requester: "agent-1", mode: read},
			},
			reads:        []podRead{{err: errCluster}, {condition: kubev1.Condition_CONDITION_UNSPECIFIED}, {err: errCluster}},
			wantGrants:   []grant{{0, "agent-1", read}, {3 * time.Minute, "agent-1", read}},
			wantDenied:   []string{"agent-1"},
			wantReason:   "pod sandbox-sb-1 status unreadable: ",
			wantDuration: 6 * time.Minute,
		},
		{
			name: "error - cancelled while a read waits, the holder and the waiter are denied as closed and the pod torn down",
			events: []leaseEvent{
				{requester: "agent-1", mode: write},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, cancel: true},
			},
			wantGrants:   []grant{{0, "agent-1", write}},
			wantDenied:   []string{"agent-1", "agent-2"},
			wantDuration: 2 * time.Minute,
			wantCanceled: true,
		},
		{
			name: "error - cancelled while reads share the pod, every live reader is denied as closed",
			events: []leaseEvent{
				{requester: "agent-1", mode: read},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, cancel: true},
			},
			wantGrants:   []grant{{0, "agent-1", read}, {time.Minute, "agent-2", read}},
			wantDenied:   []string{"agent-1", "agent-2"},
			wantDuration: 2 * time.Minute,
			wantCanceled: true,
		},
		{
			name: "error - a run cancelled before holdersChange denies only its waiter",
			events: []leaseEvent{
				{requester: "agent-1", mode: write},
				{at: time.Minute, requester: "agent-2", mode: read},
				{at: 2 * time.Minute, cancel: true},
			},
			beforeHolders: true,
			wantGrants:    []grant{{0, "agent-1", write}},
			wantDenied:    []string{"agent-2"},
			wantDuration:  2 * time.Minute,
			wantCanceled:  true,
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
			commands := sandboxmocks.NewMockCommandsActivities(t)
			helmv1.RegisterHelmActivities(env, render)
			kubev1.RegisterKubernetesActivities(env, kube)
			pb.RegisterCommandsActivities(env, commands)
			client := pb.NewTestSandboxesClient(env, Workflows{}, nil)
			if tt.beforeHolders {
				env.OnGetVersion(holdersChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			render.EXPECT().RenderChart(mock.Anything, mock.Anything).Return(&helmv1.RenderChartOutput{}, nil).Once()
			pods := []*kubev1.ResourceIdentifier{{Id: "pod", ApiVersion: "v1", Kind: "Pod", Name: "sandbox-sb-1", Namespace: "ns-1"}}
			kube.EXPECT().Create(mock.Anything, mock.Anything).Return(&kubev1.CreateOutput{Resources: pods}, nil).Once()
			kube.EXPECT().Ready(mock.Anything, mock.Anything).Return(&kubev1.ReadyOutput{}, nil).Once()
			kube.EXPECT().Delete(mock.Anything, mock.Anything).Return(&kubev1.DeleteOutput{}, nil).Once()
			var reads int
			readPods(t, env, kube, pods, tt.reads, &reads)
			probed := tt.spec == nil
			if !probed {
				commands.EXPECT().Run(mock.Anything, mock.MatchedBy(func(in *pb.RunInput) bool { return in.GetArgs().GetCommand() == sealProbe })).
					Run(func(context.Context, *pb.RunInput) { probed = true }).
					Return(&pb.RunResult{State: &execdv1.State{Status: execdv1.Status_STATUS_EXITED}, Output: "tcp 1.1.1.1:443: blocked\n[exited 0]"}, nil).Once()
			}

			var grants []grant
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, pb.SandboxLeaseGrantSignalName, mock.Anything).
				Return(func(_, workflowID, _, _ string, arg any) error {
					if workflowID == gone {
						return errRequesterGone
					}
					if !probed {
						t.Error("lease granted before the probe")
					}
					lease := arg.(*pb.SandboxLeaseGrantInput).GetLease()
					grants = append(grants, grant{env.Now().Sub(start), lease.GetOwner().GetWorkflowId(), lease.GetMode()})
					return nil
				})
			// Holders are denied at once, each on its own goroutine.
			var deniedMu sync.Mutex
			var denied []string
			env.OnSignalExternalWorkflow(mock.Anything, mock.Anything, mock.Anything, pb.SandboxLeaseDenySignalName, mock.Anything).
				Return(func(_, workflowID, _, _ string, arg any) error {
					if in := arg.(*pb.SandboxLeaseDenyInput); in.GetCause() != pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED || in.GetSandboxId() != "sb-1" || !strings.Contains(in.GetReason(), tt.wantReason) {
						t.Errorf("denied %v, want sb-1 closed holding %q", in, tt.wantReason)
					}
					deniedMu.Lock()
					denied = append(denied, workflowID)
					deniedMu.Unlock()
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

			if err := client.ReadWriteSandbox(context.Background(), &pb.SandboxInput{SandboxId: "sb-1", Spec: tt.spec}); temporal.IsCanceledError(err) != tt.wantCanceled || err != nil && !tt.wantCanceled {
				t.Fatalf("failed with %v, want it cancelled %v", err, tt.wantCanceled)
			}
			if !slices.Equal(grants, tt.wantGrants) {
				t.Errorf("granted %v, want %v", grants, tt.wantGrants)
			}
			if slices.Sort(denied); !slices.Equal(denied, tt.wantDenied) {
				t.Errorf("denied %v, want %v", denied, tt.wantDenied)
			}
			if reads < len(tt.reads) {
				t.Errorf("read the pods %d times, want at least %d", reads, len(tt.reads))
			}
			if !slices.Equal(leases, tt.wantLeases) {
				t.Errorf("GetLeases listed %v at %v, want %v", leases, tt.queryAt, tt.wantLeases)
			}
			for _, ev := range tt.events {
				if !ev.release && !ev.cancel && ev.requester != gone && !slices.Contains(denied, ev.requester) && !slices.ContainsFunc(grants, func(g grant) bool { return g.owner == ev.requester }) {
					t.Errorf("%s never answered", ev.requester)
				}
			}
			if got := env.Now().Sub(start); got != tt.wantDuration {
				t.Errorf("sandbox lived %v, want %v", got, tt.wantDuration)
			}
		})
	}
}
