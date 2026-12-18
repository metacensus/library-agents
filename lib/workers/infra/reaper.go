package infra

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/cludden/protoc-gen-go-temporal/pkg/expression"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

const (
	reapEvery = 10 * time.Minute
	// idLabel is on every sandbox pod, and every policy and Service selects on it.
	idLabel = "agents.metacensus.org/sandbox-id"
)

// reaper deletes what a sandbox's teardown kept because a pod might still
// run: its NetworkPolicies and Service, once its workflow is not running and
// no pod of it is left. A run that failed, timed out or was terminated keeps
// them for good, and nothing else deletes them.
type reaper struct {
	kube      kubernetes.Interface
	workflows describer
	namespace string
}

// describer is the Temporal client's one call the reaper makes.
type describer interface {
	DescribeWorkflowExecution(ctx context.Context, workflowID, runID string) (*workflowservice.DescribeWorkflowExecutionResponse, error)
}

// newReaper reaps in SANDBOX_NAMESPACE, where the sandboxes worker puts pods.
func newReaper(kube kubernetes.Interface, workflows describer) *reaper {
	return &reaper{kube: kube, workflows: workflows, namespace: sandbox.PodNamespace()}
}

// run reaps at once and then every reapEvery, until ctx ends.
func (r *reaper) run(ctx context.Context) {
	for {
		if err := r.reapAll(ctx); err != nil && ctx.Err() == nil {
			log.Println("reap:", err)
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

// reapAll makes one pass. A sandbox it cannot read is left for the next.
func (r *reaper) reapAll(ctx context.Context) error {
	bySandbox := map[string][]kept{}
	policies := r.kube.NetworkingV1().NetworkPolicies(r.namespace)
	list, err := policies.List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list policies: %w", err)
	}
	for _, p := range list.Items {
		if id := sandboxOf(p.Name, p.Spec.PodSelector.MatchLabels); id != "" {
			bySandbox[id] = append(bySandbox[id], kept{policies.Delete, p.Name, p.UID})
		}
	}
	services := r.kube.CoreV1().Services(r.namespace)
	svcs, err := services.List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("list services: %w", err)
	}
	for _, s := range svcs.Items {
		if id := sandboxOf(s.Name, s.Spec.Selector); id != "" {
			bySandbox[id] = append(bySandbox[id], kept{services.Delete, s.Name, s.UID})
		}
	}
	var errs []error
	for _, id := range slices.Sorted(maps.Keys(bySandbox)) {
		if err := r.reap(ctx, id, bySandbox[id]); err != nil {
			errs = append(errs, fmt.Errorf("sandbox %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// sandboxOf is the sandbox an object was rendered for: the one its selector
// names, where its name is that sandbox's.
func sandboxOf(name string, selector map[string]string) string {
	id := selector[idLabel]
	if id == "" || !strings.HasPrefix(name, "sandbox-"+id) {
		return ""
	}
	return id
}

func (r *reaper) reap(ctx context.Context, id string, objects []kept) error {
	if live, err := r.running(ctx, id); err != nil || live {
		return err
	}
	pods, err := r.kube.CoreV1().Pods(r.namespace).List(ctx, metav1.ListOptions{LabelSelector: idLabel + "=" + id, Limit: 1})
	if err != nil || len(pods.Items) > 0 {
		return err
	}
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

// running reports whether the sandbox's workflow is running; one past its
// retention is not.
func (r *reaper) running(ctx context.Context, id string) (bool, error) {
	workflowID, err := expression.EvalExpression(pb.SandboxIdexpression, (&pb.SandboxInput{SandboxId: id}).ProtoReflect())
	if err != nil {
		return false, err
	}
	resp, err := r.workflows.DescribeWorkflowExecution(ctx, workflowID, "")
	var notFound *serviceerror.NotFound
	if errors.As(err, &notFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return resp.GetWorkflowExecutionInfo().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING, nil
}
