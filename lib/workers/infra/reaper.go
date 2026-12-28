package infra

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/cludden/protoc-gen-go-temporal/pkg/expression"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.uber.org/fx"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

const (
	reapEvery = 10 * time.Minute
	// closeGrace outlasts a Create still in flight when its run was
	// terminated: twice its schedule_to_close.
	closeGrace = 10 * time.Minute
	// Every pod, policy and Service of a sandbox carries it.
	idLabel = "agents.metacensus.org/sandbox-id"
)

// reaper deletes what a sandbox's teardown left once its workflow has been
// closed for closeGrace. A run that failed, timed out or was terminated leaves
// it for good, and nothing else deletes it.
type reaper struct {
	kube      kubernetes.Interface
	workflows describer
	namespace string
	now       func() time.Time
	shutdown  fx.Shutdowner
	log       *slog.Logger
}

type describer interface {
	DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
}

func newReaper(kube kubernetes.Interface, workflows describer, shutdown fx.Shutdowner, log *slog.Logger) *reaper {
	return &reaper{kube: kube, workflows: workflows, namespace: sandbox.PodNamespace(), now: time.Now, shutdown: shutdown, log: log}
}

func (r *reaper) run(ctx context.Context) {
	for {
		err := r.reapAll(ctx)
		if apierrors.IsForbidden(err) {
			r.log.ErrorContext(ctx, "fatal", "err", err)
			_ = r.shutdown.Shutdown(fx.ExitCode(1)) //nolint:errcheck // the fault is logged above; a refused Shutdown has nothing to add
			return
		}
		if err != nil && ctx.Err() == nil {
			r.log.WarnContext(ctx, "reap", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(reapEvery):
		}
	}
}

type kept struct {
	delete func(context.Context, string, metav1.DeleteOptions) error
	name   string
	uid    types.UID
}

// group is what a sandbox left: its pods, and its policies and Service.
type group struct {
	pods, objects []kept
}

// reapAll makes one pass. A sandbox it cannot read is left for the next.
func (r *reaper) reapAll(ctx context.Context) error {
	bySandbox := map[string]*group{}
	of := func(id string) *group {
		if bySandbox[id] == nil {
			bySandbox[id] = &group{}
		}
		return bySandbox[id]
	}
	var errs []error
	pods := r.kube.CoreV1().Pods(r.namespace)
	if list, err := pods.List(ctx, metav1.ListOptions{LabelSelector: idLabel}); err != nil {
		errs = append(errs, fmt.Errorf("list pods: %w", err))
	} else {
		for _, p := range list.Items {
			if id := sandboxOf(p.Name, p.Labels); id != "" && metav1.GetControllerOf(&p) == nil {
				of(id).pods = append(of(id).pods, kept{pods.Delete, p.Name, p.UID})
			}
		}
	}
	policies := r.kube.NetworkingV1().NetworkPolicies(r.namespace)
	if list, err := policies.List(ctx, metav1.ListOptions{}); err != nil {
		errs = append(errs, fmt.Errorf("list policies: %w", err))
	} else {
		for _, p := range list.Items {
			if id := sandboxOf(p.Name, p.Spec.PodSelector.MatchLabels); id != "" {
				of(id).objects = append(of(id).objects, kept{policies.Delete, p.Name, p.UID})
			}
		}
	}
	services := r.kube.CoreV1().Services(r.namespace)
	if list, err := services.List(ctx, metav1.ListOptions{}); err != nil {
		errs = append(errs, fmt.Errorf("list services: %w", err))
	} else {
		for _, s := range list.Items {
			if id := sandboxOf(s.Name, s.Spec.Selector); id != "" {
				of(id).objects = append(of(id).objects, kept{services.Delete, s.Name, s.UID})
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(bySandbox)) {
		if err := r.reap(ctx, id, bySandbox[id]); err != nil {
			errs = append(errs, fmt.Errorf("sandbox %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

func sandboxOf(name string, selector map[string]string) string {
	id := selector[idLabel]
	if id == "" || !strings.HasPrefix(name, "sandbox-"+id) {
		return ""
	}
	return id
}

func (r *reaper) reap(ctx context.Context, id string, g *group) error {
	if ended, err := r.ended(ctx, id); err != nil || !ended {
		return err
	}
	// Policies wait for a later pass, so a sealed pod stays sealed while it stops.
	if len(g.pods) > 0 {
		return deleteAll(ctx, g.pods)
	}
	// The check current at the moment of the delete, not the pass's list.
	left, err := r.kube.CoreV1().Pods(r.namespace).List(ctx, metav1.ListOptions{LabelSelector: idLabel + "=" + id, Limit: 1})
	if err != nil || len(left.Items) > 0 {
		return err
	}
	return deleteAll(ctx, g.objects)
}

func deleteAll(ctx context.Context, objects []kept) error {
	var errs []error
	for _, o := range objects {
		// The UID pins the object listed, never one a reset run made since.
		err := o.delete(ctx, o.name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &o.uid}})
		if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			errs = append(errs, fmt.Errorf("delete %s: %w", o.name, err))
		}
	}
	return errors.Join(errs...)
}

// ended reports whether the sandbox's workflow closed more than closeGrace
// ago; one past its retention has.
func (r *reaper) ended(ctx context.Context, id string) (bool, error) {
	workflowID, err := expression.EvalExpression(pb.SandboxIdexpression, (&pb.SandboxInput{SandboxId: id}).ProtoReflect())
	if err != nil {
		return false, err
	}
	resp, err := r.workflows.DescribeWorkflowExecution(ctx, workflowID, "")
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	info := resp.GetWorkflowExecutionInfo()
	return info.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING &&
		info.GetCloseTime() != nil && r.now().Sub(info.GetCloseTime().AsTime()) > closeGrace, nil
}
