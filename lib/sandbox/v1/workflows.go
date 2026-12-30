// Package sandbox is the provider boundary; sandbox.proto holds its contract.
package sandbox

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	enumsv1 "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"sigs.k8s.io/yaml"

	helmv1 "github.com/metacensus/library-temporal-kube/gen/helm/v1"
	kubev1 "github.com/metacensus/library-temporal-kube/gen/kube/v1"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
	"github.com/metacensus/library-agents/lib/workers/config"
)

const (
	leaseDuration  = 15 * time.Minute
	renewBefore    = 5 * time.Minute
	grace          = 10 * time.Minute
	infraQueue     = "infra"
	podTimeout     = 5 * time.Minute
	typesChange    = "sandbox-types"
	specChange     = "sandbox-type-spec"
	toolsetsChange = "toolsets"
	answersChange  = "holder-signals"
	teardownChange = "pods-gone-first"
	sealChange     = "seal-probe"
	stuckChange    = "stuck-pod-warn"
	cancelChange   = "teardown-disconnected"
	holdersChange  = "tell-holders"
	goneChange     = "pod-gone-ends"
	// unreadLimit is how many status reads in a row may fail before the run ends.
	unreadLimit = 3
	// sealProbe tries cluster DNS, the kube API and a public address from the
	// sandbox, printing "<attempt>: out", "<attempt>: blocked" or "<attempt>: error <err>".
	sealProbe        = sealedExecd + " -seal-probe"
	sealProbeTimeout = time.Minute
	notSealedType    = "SandboxNotSealed"
)

var sealProbeLine = regexp.MustCompile(`(?m)^(\S+ \S+): (out|blocked|error .*)$`)

// TaskQueue is where a sandbox's sidecar polls for tool calls.
func TaskQueue(sandboxID string) string {
	return "sandbox-" + sandboxID
}

// Pods is where sandbox pods run, the sidecar image a type runs unless it
// names one, how pods reach Temporal and where a sealed sidecar's policy
// admits it, any address where TemporalPeers is empty, and the addresses and
// port a sealed sidecar reaches the store at, none where StoreCIDRs is empty.
type Pods struct {
	Namespace         string
	SidecarImage      string
	TemporalAddress   string
	TemporalNamespace string
	TemporalPeers     []map[string]any
	StoreCIDRs        []string
	StorePort         int
}

type Workflows struct {
	pods  Pods
	types map[string]sandboxType
}

func (w Workflows) SandboxOrchestrator(_ workflow.Context, input *pb.SandboxOrchestratorWorkflowInput) (pb.SandboxOrchestratorWorkflow, error) {
	return &orchestrator{input: input, types: w.types}, nil
}

func (w Workflows) Sandbox(_ workflow.Context, input *pb.SandboxWorkflowInput) (pb.SandboxWorkflow, error) {
	p, err := w.newPod(input.Req, input.LeaseRequest, input.LeaseRelease)
	if err != nil {
		return nil, err
	}
	return &sandbox{pod: p}, nil
}

func (w Workflows) ReadWriteSandbox(_ workflow.Context, input *pb.ReadWriteSandboxWorkflowInput) (pb.ReadWriteSandboxWorkflow, error) {
	p, err := w.newPod(input.Req, input.LeaseRequest, input.LeaseRelease)
	if err != nil {
		return nil, err
	}
	return &readWriteSandbox{pod: p}, nil
}

// requestsPerRun bounds the orchestrator's history before continue_as_new.
// Tests lower it with setRequestsPerRun.
var requestsPerRun = 1000

// orchestrator is the singleton that creates sandboxes.
type orchestrator struct {
	input *pb.SandboxOrchestratorWorkflowInput
	types map[string]sandboxType
}

func (o *orchestrator) Execute(ctx workflow.Context) error {
	for served := 0; served < requestsPerRun; served++ {
		req, _ := o.input.Request.Receive(ctx)
		if err := o.start(ctx, req); err != nil {
			return err
		}
	}
	// Requests buffered after the loop would otherwise be lost to continue_as_new.
	for req := o.input.Request.ReceiveAsync(); req != nil; req = o.input.Request.ReceiveAsync() {
		if err := o.start(ctx, req); err != nil {
			return err
		}
	}
	return workflow.NewContinueAsNewError(ctx, pb.SandboxOrchestratorWorkflowName)
}

func (o *orchestrator) start(ctx workflow.Context, req *pb.RequestInput) error {
	typ := cmp.Or(req.GetTypeName(), config.DefaultSandboxType)
	// A run that served before the gate serves containers alone until it continues as new.
	served := typ == config.DefaultSandboxType
	var spec *pb.TypeSpec
	if workflow.GetVersion(ctx, typesChange, workflow.DefaultVersion, 1) > workflow.DefaultVersion {
		var err error
		if served, spec, err = o.serves(ctx, typ); err != nil {
			return err
		}
	}
	if !served {
		deny(ctx, req.GetRequester(), "", pb.DenyCause_DENY_CAUSE_TYPE_NOT_SERVED, "type not served")
		return nil
	}
	// The version is read only for a Request that names toolsets.
	if spec != nil && len(req.GetToolsets()) > 0 && workflow.GetVersion(ctx, toolsetsChange, workflow.DefaultVersion, 1) > workflow.DefaultVersion {
		for _, name := range req.GetToolsets() {
			if !slices.Contains(spec.GetToolsets(), name) {
				deny(ctx, req.GetRequester(), "", pb.DenyCause_DENY_CAUSE_TOOLSET_NOT_SERVED, "toolset not served: "+name)
				return nil
			}
		}
	}
	var id string
	if err := workflow.SideEffect(ctx, func(workflow.Context) any { return uuid.NewString() }).Get(&id); err != nil {
		return err
	}
	input := &pb.SandboxInput{SandboxId: id, TypeName: typ, Spec: spec}
	var run interface {
		WaitStart(workflow.Context) (*workflow.Execution, error)
	}
	var err error
	if req.GetKind() == pb.Kind_KIND_READ_WRITE {
		run, err = pb.ReadWriteSandboxChildAsync(ctx, input,
			pb.NewReadWriteSandboxChildOptions().WithParentClosePolicy(enumsv1.PARENT_CLOSE_POLICY_ABANDON))
	} else {
		run, err = pb.SandboxChildAsync(ctx, input,
			pb.NewSandboxChildOptions().WithParentClosePolicy(enumsv1.PARENT_CLOSE_POLICY_ABANDON))
	}
	if err != nil {
		return err
	}
	if _, err := run.WaitStart(ctx); err != nil {
		return err
	}
	requester := req.GetRequester().GetWorkflowId()
	if err := answer(ctx, requester, pb.SandboxAssignSignalName, &pb.SandboxAssignInput{SandboxId: id}); err != nil {
		workflow.GetLogger(ctx).Warn("requester not assigned; sandbox expires unleased", "requester", requester, "sandbox", id, "error", err)
	}
	return nil
}

// serves is recorded, so a worker redeployed with other types replays this run's answers.
func (o *orchestrator) serves(ctx workflow.Context, typ string) (bool, *pb.TypeSpec, error) {
	if workflow.GetVersion(ctx, specChange, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		var served bool
		err := workflow.SideEffect(ctx, func(workflow.Context) any {
			_, ok := o.types[typ]
			return ok
		}).Get(&served)
		return served, nil, err
	}
	var spec *pb.TypeSpec
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		t, ok := o.types[typ]
		if !ok {
			return (*pb.TypeSpec)(nil)
		}
		return t.spec()
	}).Get(&spec)
	return spec != nil, spec, err
}

type pod struct {
	input    *pb.SandboxInput
	typeName string
	typ      sandboxType
	requests *pb.LeaseRequestSignal
	releases *pb.LeaseReleaseSignal
	pods     Pods
	gone     string // why the pod is gone, once a read finds it so
	unread   int    // status reads failed in a row
}

func (w Workflows) newPod(input *pb.SandboxInput, requests *pb.LeaseRequestSignal, releases *pb.LeaseReleaseSignal) (pod, error) {
	if input.GetSandboxId() == "" {
		return pod{}, errors.New("sandbox_id is required")
	}
	typ, ok := typeOf(input.GetSpec()), input.GetSpec() != nil
	name := cmp.Or(input.GetTypeName(), config.DefaultSandboxType)
	if !ok {
		typ, ok = w.types[name]
	}
	// A built-in outlives a redeploy that stops serving it.
	if !ok {
		typ, ok = builtinTypes[name]
	}
	if !ok {
		return pod{}, fmt.Errorf("sandbox type %q is not served", name)
	}
	return pod{input: input, typeName: name, typ: typ, requests: requests, releases: releases, pods: w.pods}, nil
}

// Only a cancelled run, or one whose pod is gone, leaves any waiting or live
// holders; a gone pod's reason is every denial's.
func (p pod) run(ctx workflow.Context, serve func(workflow.Context, []*kubev1.ResourceIdentifier) (waiting, holders []*pb.Identity, gone string)) error {
	cause, reason := pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, "sandbox closed"
	resources, err := p.createPod(ctx)
	var waiting, holders []*pb.Identity
	var gone string
	if err == nil {
		pods, _ := splitPods(resources)
		waiting, holders, gone = serve(ctx, pods)
		reason = cmp.Or(gone, reason)
	} else {
		cause, reason = pb.DenyCause_DENY_CAUSE_START_FAILED, err.Error()
		var app *temporal.ApplicationError
		switch {
		case errors.As(err, &app) && app.Type() == notSealedType:
			cause = pb.DenyCause_DENY_CAUSE_NOT_SEALED
		case temporal.IsCanceledError(err):
			cause = pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED
		}
	}
	// A cancelled run denies and tears down on a disconnected context, and closes as cancelled.
	cancelled := func() error { return nil }
	if workflow.GetVersion(ctx, cancelChange, workflow.DefaultVersion, 1) > workflow.DefaultVersion {
		cancelled = ctx.Err
		ctx, _ = workflow.NewDisconnectedContext(ctx)
	}
	if len(resources) == 0 {
		p.denyQueued(ctx, cause, reason)
		return cmp.Or(err, cancelled())
	}

	if len(holders) > 0 && (cancelled() != nil || gone != "") && workflow.GetVersion(ctx, holdersChange, workflow.DefaultVersion, 1) > workflow.DefaultVersion {
		told := make([]workflow.Future, len(holders))
		for i, h := range holders {
			told[i] = answerAsync(ctx, h.GetWorkflowId(), pb.SandboxLeaseDenySignalName, &pb.SandboxLeaseDenyInput{SandboxId: p.input.GetSandboxId(), Reason: reason, Cause: cause})
		}
		for i, f := range told {
			if err := f.Get(ctx, nil); err != nil {
				workflow.GetLogger(ctx).Warn("holder not told", "holder", holders[i].GetWorkflowId(), "error", err)
			}
		}
	}

	// Unless the run was cancelled or its pod is gone, nothing is in flight by
	// now: any lease has been expired for the whole grace period. Its pods'
	// termination grace period covers the sidecar. The pods go first, and the
	// rest, its policies among them, only once they are gone, so a sealed
	// sandbox stays sealed while it stops. A run that deleted before
	// teardownChange deletes all at once.
	first, rest := splitPods(resources)
	if len(first) == 0 || len(rest) == 0 || workflow.GetVersion(ctx, teardownChange, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		first, rest = resources, nil
	}
	// Started first so denying queued requests cannot delay it.
	deleted := kubev1.DeleteAsync(ctx, &kubev1.DeleteInput{Resources: first},
		kubev1.NewDeleteActivityOptions().WithTaskQueue(infraQueue))
	for _, w := range waiting {
		deny(ctx, w, p.input.GetSandboxId(), cause, reason)
	}
	p.denyQueued(ctx, cause, reason)
	_, deleteErr := deleted.Get(ctx)
	if deleteErr == nil && len(rest) > 0 {
		deleteErr = deleteOnceGone(ctx, first, rest)
	}
	if deleteErr != nil && len(rest) > 0 {
		var kept []string
		for _, r := range rest {
			kept = append(kept, r.GetKind()+"/"+r.GetName())
		}
		workflow.GetLogger(ctx).Error("policies and Service kept while a pod may still run", "sandbox", p.input.GetSandboxId(), "kept", kept, "error", deleteErr)
	}
	p.denyQueued(ctx, cause, reason)
	if err = cmp.Or(err, cancelled()); err == nil {
		return deleteErr
	}
	if deleteErr != nil {
		workflow.GetLogger(ctx).Error("pod not deleted", "sandbox", p.input.GetSandboxId(), "error", deleteErr)
	}
	return err
}

func splitPods(resources []*kubev1.ResourceIdentifier) (pods, rest []*kubev1.ResourceIdentifier) {
	for _, r := range resources {
		if r.GetApiVersion() == "v1" && r.GetKind() == "Pod" {
			pods = append(pods, r)
		} else {
			rest = append(rest, r)
		}
	}
	return pods, rest
}

func deleteOnceGone(ctx workflow.Context, deleted, rest []*kubev1.ResourceIdentifier) error {
	// A run that waited before stuckChange waits unwarned.
	warn := workflow.GetVersion(ctx, stuckChange, workflow.DefaultVersion, 1) > workflow.DefaultVersion
	// Gone fails until each is gone; the retry policy is the wait, uncapped,
	// so the rest goes once the pods do, however long they last.
	gone := kubev1.GoneAsync(ctx, &kubev1.GoneInput{Resources: deleted},
		kubev1.NewGoneActivityOptions().WithTaskQueue(infraQueue).
			WithRetryPolicy(&temporal.RetryPolicy{InitialInterval: 2 * time.Second, MaximumInterval: 10 * time.Second}))
	if warn {
		timerCtx, cancelTimer := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		gone.Select(sel, func(*kubev1.GoneFuture) {})
		sel.AddFuture(workflow.NewTimer(timerCtx, podTimeout), func(workflow.Future) {
			var pods []string
			for _, d := range deleted {
				pods = append(pods, d.GetName())
			}
			workflow.GetLogger(ctx).Warn("pod still present after podTimeout; policies and Service wait for it", "pods", pods, "podTimeout", podTimeout)
		})
		sel.Select(ctx)
		cancelTimer()
	}
	if _, err := gone.Get(ctx); err != nil {
		return err
	}
	_, err := kubev1.Delete(ctx, &kubev1.DeleteInput{Resources: rest},
		kubev1.NewDeleteActivityOptions().WithTaskQueue(infraQueue))
	return err
}

// createPod returns what to delete when the sandbox is done, even when it fails.
func (p pod) createPod(ctx workflow.Context) ([]*kubev1.ResourceIdentifier, error) {
	id := p.input.GetSandboxId()
	values, err := chartValues(id, p.typeName, p.pods, p.typ)
	if err != nil {
		return nil, err
	}
	rendered, err := helmv1.RenderChart(ctx, &helmv1.RenderChartInput{Chart: p.typ.chart, ReleaseName: "sandbox-" + id, ValuesYaml: values})
	if err != nil {
		return nil, err
	}
	created, err := kubev1.Create(ctx, &kubev1.CreateInput{Resources: rendered.GetResources()},
		kubev1.NewCreateActivityOptions().WithTaskQueue(infraQueue).WithScheduleToCloseTimeout(podTimeout))
	if err != nil {
		// Create can fail after reaching the cluster.
		return identifiers(rendered.GetResources()), err
	}
	// Ready fails until every resource is current; the retry policy is the wait.
	_, err = kubev1.Ready(ctx, &kubev1.ReadyInput{Resources: created.GetResources()},
		kubev1.NewReadyActivityOptions().WithTaskQueue(infraQueue).
			WithScheduleToCloseTimeout(podTimeout).
			WithRetryPolicy(&temporal.RetryPolicy{InitialInterval: 2 * time.Second, MaximumInterval: 10 * time.Second}))
	// A run readied before sealChange is not probed.
	if err != nil || p.typ.chart != sealedChart || workflow.GetVersion(ctx, sealChange, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return created.GetResources(), err
	}
	return created.GetResources(), probeSeal(ctx, id)
}

func probeSeal(ctx workflow.Context, id string) error {
	exit, err := handle.Run(ctx, &pb.Handle{SandboxId: id, TaskQueue: TaskQueue(id)}, sealProbe, sealProbeTimeout)
	if err != nil {
		return fmt.Errorf("seal probe: %w", err)
	}
	attempts := sealProbeLine.FindAllStringSubmatch(exit.Output, -1)
	if exit.State.GetExit() != 0 || len(attempts) == 0 {
		return fmt.Errorf("seal probe did not run: %s", exit.Output)
	}
	var out, failed []string
	for _, a := range attempts {
		switch {
		case a[2] == "out":
			out = append(out, a[1])
		case a[2] != "blocked":
			failed = append(failed, a[0])
		}
	}
	switch {
	case len(out) > 0:
		return temporal.NewNonRetryableApplicationError("sandbox not sealed: "+strings.Join(out, ", ")+" got out", notSealedType, nil)
	case len(failed) > 0:
		return fmt.Errorf("seal probe could not try %s", strings.Join(failed, "; "))
	}
	return nil
}

// podGone reads the pods' status before a grant and says why the run must
// end: a pod deleted, terminating or failed, or unreadLimit reads in a row
// failing. A read that fails grants; one the run's cancel cuts short says
// nothing, and its caller grants nothing. A run begun before goneChange reads
// none.
func (p *pod) podGone(ctx workflow.Context, pods []*kubev1.ResourceIdentifier) string {
	if len(pods) == 0 || workflow.GetVersion(ctx, goneChange, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return ""
	}
	out, err := kubev1.Status(ctx, &kubev1.StatusInput{Resources: pods},
		kubev1.NewStatusActivityOptions().WithTaskQueue(infraQueue).
			WithStartToCloseTimeout(30*time.Second).WithScheduleToCloseTimeout(time.Minute).
			WithRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: 1}))
	if ctx.Err() != nil {
		return ""
	}
	statuses := out.GetResources()
	if err == nil && len(statuses) != len(pods) {
		err, statuses = fmt.Errorf("%d statuses for %d pods", len(statuses), len(pods)), nil
	}
	for i, s := range statuses {
		name := pods[i].GetName()
		switch s.GetCondition() {
		case kubev1.Condition_CONDITION_NOT_FOUND:
			return "pod " + name + " is deleted"
		case kubev1.Condition_CONDITION_TERMINATING:
			return "pod " + name + " is terminating"
		// Failed also reads a crash-looping container, and a pod unschedulable
		// while Pending. The read runs only once the pods were Ready, and a
		// sandbox's own container never restarts, so what is left is a
		// restarting sidecar, which fails every tool call: the run ends.
		case kubev1.Condition_CONDITION_FAILED:
			return "pod " + name + " is failed: " + s.GetMessage()
		case kubev1.Condition_CONDITION_UNSPECIFIED:
			err = fmt.Errorf("pod %s has no condition", name)
		}
	}
	if err == nil {
		p.unread = 0
		return ""
	}
	if p.unread++; p.unread >= unreadLimit {
		return fmt.Sprintf("pod %s status unreadable: %v", pods[0].GetName(), err)
	}
	workflow.GetLogger(ctx).Warn("pod status unreadable; granting", "sandbox", p.input.GetSandboxId(), "unread", p.unread, "error", err)
	return ""
}

func (p pod) denyQueued(ctx workflow.Context, cause pb.DenyCause, reason string) {
	for r := p.requests.ReceiveAsync(); r != nil; r = p.requests.ReceiveAsync() {
		deny(ctx, r.GetRequester(), p.input.GetSandboxId(), cause, reason)
	}
}

func deny(ctx workflow.Context, requester *pb.Identity, sandboxID string, cause pb.DenyCause, reason string) {
	if err := answer(ctx, requester.GetWorkflowId(), pb.SandboxLeaseDenySignalName, &pb.SandboxLeaseDenyInput{SandboxId: sandboxID, Reason: reason, Cause: cause}); err != nil {
		workflow.GetLogger(ctx).Warn("requester not denied", "requester", requester.GetWorkflowId(), "reason", reason, "error", err)
	}
}

// answer signals a holder. A run that answered before the holder's signals
// moved to sandbox.v1 answers on agent.v1's, as its history holds.
func answer(ctx workflow.Context, holder, signal string, in proto.Message) error {
	return answerAsync(ctx, holder, signal, in).Get(ctx, nil)
}

func answerAsync(ctx workflow.Context, holder, signal string, in proto.Message) workflow.Future {
	if workflow.GetVersion(ctx, answersChange, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		signal = strings.Replace(signal, "sandbox.v1.Sandboxes.", "agent.v1.Agents.", 1)
	}
	return workflow.SignalExternalWorkflow(ctx, holder, "", signal, in)
}

func (p pod) grant(ctx workflow.Context, to *pb.Identity, mode pb.Mode) *pb.Lease {
	id := p.input.GetSandboxId()
	lease := &pb.Lease{
		SandboxId:   id,
		Owner:       to,
		Expiry:      timestamppb.New(workflow.Now(ctx).Add(leaseDuration)),
		RenewBefore: durationpb.New(renewBefore),
		TaskQueue:   TaskQueue(id),
		Mode:        mode,
	}
	// Failing here would leak the sandbox's pods.
	if err := answer(ctx, to.GetWorkflowId(), pb.SandboxLeaseGrantSignalName, &pb.SandboxLeaseGrantInput{Lease: lease}); err != nil {
		workflow.GetLogger(ctx).Warn("requester not granted", "requester", to.GetWorkflowId(), "sandbox", id, "error", err)
		return nil
	}
	return lease
}

func owns(lease *pb.Lease, requester *pb.Identity) bool {
	return lease != nil && lease.GetOwner().GetWorkflowId() == requester.GetWorkflowId()
}

type sandbox struct {
	pod
	lease   *pb.Lease
	waiting []*pb.Identity // only a cancelled run's
}

func (s *sandbox) Execute(ctx workflow.Context) error {
	return s.run(ctx, s.serve)
}

func (s *sandbox) GetLease() (*pb.GetLeaseOutput, error) {
	return &pb.GetLeaseOutput{Lease: s.lease}, nil
}

func (s *sandbox) serve(ctx workflow.Context, pods []*kubev1.ResourceIdentifier) (waiting, holders []*pb.Identity, gone string) {
	deadline := workflow.Now(ctx).Add(grace)
	for ctx.Err() == nil && s.gone == "" {
		if s.lease != nil {
			deadline = s.lease.GetExpiry().AsTime().Add(grace)
		}
		now := workflow.Now(ctx)
		if !now.Before(deadline) {
			break
		}
		timerCtx, cancelTimer := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		s.requests.Select(sel, func(r *pb.LeaseRequestInput) { s.request(ctx, r.GetRequester(), pods) })
		s.releases.Select(sel, func(r *pb.LeaseReleaseInput) {
			if owns(s.lease, r.GetRequester()) {
				s.lease = nil
			}
		})
		sel.AddFuture(workflow.NewTimer(timerCtx, deadline.Sub(now)), func(workflow.Future) {})
		sel.Select(ctx)
		cancelTimer()
	}
	if s.lease != nil && workflow.Now(ctx).Before(s.lease.GetExpiry().AsTime()) {
		holders = []*pb.Identity{s.lease.GetOwner()}
	}
	return s.waiting, holders, s.gone
}

func (s *sandbox) request(ctx workflow.Context, requester *pb.Identity, pods []*kubev1.ResourceIdentifier) {
	if ctx.Err() == nil && s.lease != nil && !owns(s.lease, requester) && workflow.Now(ctx).Before(s.lease.GetExpiry().AsTime()) {
		deny(ctx, requester, s.input.GetSandboxId(), pb.DenyCause_DENY_CAUSE_LEASED, "leased to another holder")
		return
	}
	if ctx.Err() == nil {
		s.gone = s.podGone(ctx, pods)
	}
	switch {
	case ctx.Err() != nil:
		s.waiting = append(s.waiting, requester)
	case s.gone != "":
		s.lease = nil
		deny(ctx, requester, s.input.GetSandboxId(), pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, s.gone)
	default:
		if lease := s.grant(ctx, requester, pb.Mode_MODE_WRITE); lease != nil {
			s.lease = lease
		}
	}
}

type readWriteSandbox struct {
	pod
	leases  []*pb.Lease // reads, or one write
	waiting []*pb.LeaseRequestInput
}

func (r *readWriteSandbox) Execute(ctx workflow.Context) error {
	return r.run(ctx, r.serve)
}

func (r *readWriteSandbox) GetLeases() (*pb.GetLeasesOutput, error) {
	return &pb.GetLeasesOutput{Leases: r.leases}, nil
}

func (r *readWriteSandbox) serve(ctx workflow.Context, pods []*kubev1.ResourceIdentifier) (waiting, holders []*pb.Identity, gone string) {
	deadline := workflow.Now(ctx).Add(grace)
	for ctx.Err() == nil && r.gone == "" {
		r.leases = slices.DeleteFunc(r.leases, func(l *pb.Lease) bool { return !workflow.Now(ctx).Before(l.GetExpiry().AsTime()) })
		if r.grantWaiting(ctx, pods); r.gone != "" {
			break
		}
		wake := deadline
		if len(r.leases) > 0 {
			if latest := slices.MaxFunc(r.leases, byExpiry).GetExpiry().AsTime().Add(grace); latest.After(deadline) {
				deadline = latest
			}
			wake = slices.MinFunc(r.leases, byExpiry).GetExpiry().AsTime()
		}
		now := workflow.Now(ctx)
		if !now.Before(deadline) {
			break
		}
		timerCtx, cancelTimer := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		r.requests.Select(sel, func(req *pb.LeaseRequestInput) { r.request(ctx, req, pods) })
		r.releases.Select(sel, func(req *pb.LeaseReleaseInput) {
			r.leases = slices.DeleteFunc(r.leases, func(l *pb.Lease) bool { return owns(l, req.GetRequester()) })
		})
		sel.AddFuture(workflow.NewTimer(timerCtx, wake.Sub(now)), func(workflow.Future) {})
		sel.Select(ctx)
		cancelTimer()
	}
	for _, w := range r.waiting {
		waiting = append(waiting, w.GetRequester())
	}
	for _, l := range r.leases {
		if workflow.Now(ctx).Before(l.GetExpiry().AsTime()) {
			holders = append(holders, l.GetOwner())
		}
	}
	return waiting, holders, r.gone
}

func (r *readWriteSandbox) grantWaiting(ctx workflow.Context, pods []*kubev1.ResourceIdentifier) {
	for len(r.waiting) > 0 && (len(r.leases) == 0 || r.waiting[0].GetMode() == pb.Mode_MODE_READ && r.leases[0].GetMode() == pb.Mode_MODE_READ) {
		next := r.waiting[0]
		if r.gone = r.podGone(ctx, pods); ctx.Err() != nil {
			return
		}
		r.waiting = r.waiting[1:]
		if r.gone != "" {
			deny(ctx, next.GetRequester(), r.input.GetSandboxId(), pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, r.gone)
			return
		}
		if lease := r.grant(ctx, next.GetRequester(), next.GetMode()); lease != nil {
			r.leases = append(r.leases, lease)
		}
	}
}

// A renewal reads the pods' status first; a new request reads at its grant.
func (r *readWriteSandbox) request(ctx workflow.Context, req *pb.LeaseRequestInput, pods []*kubev1.ResourceIdentifier) {
	held := slices.IndexFunc(r.leases, func(l *pb.Lease) bool { return owns(l, req.GetRequester()) })
	if held >= 0 && ctx.Err() == nil {
		r.gone = r.podGone(ctx, pods)
	}
	if held < 0 || ctx.Err() != nil {
		req.Mode = cmp.Or(req.GetMode(), pb.Mode_MODE_WRITE)
		r.waiting = append(r.waiting, req)
		return
	}
	if r.gone != "" {
		r.leases = slices.Delete(r.leases, held, held+1)
		deny(ctx, req.GetRequester(), r.input.GetSandboxId(), pb.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, r.gone)
		return
	}
	if lease := r.grant(ctx, req.GetRequester(), r.leases[held].GetMode()); lease != nil {
		r.leases[held] = lease
	}
}

func byExpiry(a, b *pb.Lease) int {
	return a.GetExpiry().AsTime().Compare(b.GetExpiry().AsTime())
}

func identifiers(rendered []*kubev1.Resource) []*kubev1.ResourceIdentifier {
	var ids []*kubev1.ResourceIdentifier
	for _, r := range rendered {
		var head struct {
			APIVersion string `json:"apiVersion"`
			Kind       string `json:"kind"`
			Metadata   struct {
				Name      string `json:"name"`
				Namespace string `json:"namespace"`
			} `json:"metadata"`
		}
		_ = yaml.Unmarshal(r.GetManifestYaml(), &head) //nolint:errcheck // RenderChart parsed each manifest already
		ids = append(ids, &kubev1.ResourceIdentifier{Id: r.GetId(), ApiVersion: head.APIVersion, Kind: head.Kind, Name: head.Metadata.Name, Namespace: head.Metadata.Namespace})
	}
	return ids
}
