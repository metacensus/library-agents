package infra

import (
	"context"
	"errors"
	"slices"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	ns       = "sandboxes"
	sandboxA = "6f1c2d3e-0000-4000-8000-00000000000a"
	sandboxB = "6f1c2d3e-0000-4000-8000-00000000000b"
)

var (
	errTemporalUnavailable = errors.New("temporal unavailable")
	errKubeUnavailable     = errors.New("kube unavailable")
)

// workflowsAt answers Describe from a status per workflow id; an id it lacks
// is past retention.
type workflowsAt map[string]any

func (w workflowsAt) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	switch v := w[workflowID].(type) {
	case enumspb.WorkflowExecutionStatus:
		return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: v}}, nil
	case error:
		return nil, v
	}
	return nil, serviceerror.NewNotFound("workflow not found")
}

func selector(id string) map[string]string {
	return map[string]string{"app.kubernetes.io/component": "sandbox", idLabel: id}
}

func policy(name, id string) *networkingv1.NetworkPolicy {
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID("uid-" + name)},
		Spec:       networkingv1.NetworkPolicySpec{PodSelector: metav1.LabelSelector{MatchLabels: selector(id)}},
	}
}

func service(name, id string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID("uid-" + name)},
		Spec:       corev1.ServiceSpec{ClusterIP: "None", Selector: selector(id)},
	}
}

// sealed is what chart sealed renders beside its pods: what a teardown keeps.
func sealed(id string) []runtime.Object {
	return []runtime.Object{policy("sandbox-"+id, id), policy("sandbox-"+id+"-sidecar", id), service("sandbox-"+id, id)}
}

func sealedNames(id string) []string {
	return []string{"sandbox-" + id, "sandbox-" + id + "-sidecar", "sandbox-" + id}
}

func pod(id string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "sandbox-" + id, Namespace: ns, Labels: map[string]string{idLabel: id}}}
}

func TestReaper_ReapAll(t *testing.T) {
	tests := []struct {
		name      string
		objects   []runtime.Object
		workflows workflowsAt
		listErr   error
		wantKept  []string
		wantErr   error
	}{
		{
			name:      "success - a failed run's kept policies and Service go once its pods are gone",
			objects:   sealed(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED},
		},
		{
			name:      "success - a terminated run's go",
			objects:   sealed(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED},
		},
		{
			name:      "success - a run that timed out waiting on its pods has its kept objects go",
			objects:   sealed(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_TIMED_OUT},
		},
		{
			name:    "success - a run past retention has its kept objects go",
			objects: sealed(sandboxA),
		},
		{
			name:      "success - a live sandbox keeps its objects, its pods gone or not yet made",
			objects:   sealed(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
			wantKept:  sealedNames(sandboxA),
		},
		{
			name:      "success - a live sandbox keeps its objects beside its pods",
			objects:   append(sealed(sandboxA), pod(sandboxA)),
			workflows: workflowsAt{"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
			wantKept:  sealedNames(sandboxA),
		},
		{
			name:      "success - a closed run whose pod outlasts it stays sealed",
			objects:   append(sealed(sandboxA), pod(sandboxA)),
			workflows: workflowsAt{"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED},
			wantKept:  sealedNames(sandboxA),
		},
		{
			name:    "success - only the ended sandbox's objects go",
			objects: append(sealed(sandboxA), append(sealed(sandboxB), pod(sandboxB))...),
			workflows: workflowsAt{
				"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				"sandbox/" + sandboxB: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			},
			wantKept: sealedNames(sandboxB),
		},
		{
			name: "success - objects no sandbox rendered are left",
			objects: []runtime.Object{
				service("app", ""),
				policy("default-deny", ""),
				policy("other-"+sandboxA, sandboxA),
			},
			wantKept: []string{"app", "default-deny", "other-" + sandboxA},
		},
		{
			name:     "error - a list that fails reaps nothing",
			objects:  sealed(sandboxA),
			listErr:  errKubeUnavailable,
			wantKept: sealedNames(sandboxA),
			wantErr:  errKubeUnavailable,
		},
		{
			name:    "error - a sandbox whose run cannot be read is left, and the rest still reaped",
			objects: append(sealed(sandboxA), sealed(sandboxB)...),
			workflows: workflowsAt{
				"sandbox/" + sandboxA: errTemporalUnavailable,
				"sandbox/" + sandboxB: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
			},
			wantKept: sealedNames(sandboxA),
			wantErr:  errTemporalUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kube := fake.NewClientset(tt.objects...)
			if tt.listErr != nil {
				kube.PrependReactor("list", "networkpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, tt.listErr
				})
			}
			r := &reaper{kube: kube, workflows: tt.workflows, namespace: ns}

			err := r.reapAll(t.Context())

			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("reapAll() error = %v, want %v", err, tt.wantErr)
			}
			if got := remaining(t, kube); !slices.Equal(got, slices.Sorted(slices.Values(tt.wantKept))) {
				t.Errorf("kept %v, want %v", got, tt.wantKept)
			}
			for _, a := range kube.Actions() {
				if d, ok := a.(k8stesting.DeleteAction); ok {
					uid := d.GetDeleteOptions().Preconditions.UID
					if uid == nil || *uid != types.UID("uid-"+d.GetName()) {
						t.Errorf("delete %s pinned to %v, want the UID listed", d.GetName(), uid)
					}
				}
			}
		})
	}
}

// remaining names every policy and Service left in ns, sorted.
func remaining(t *testing.T, kube *fake.Clientset) []string {
	t.Helper()
	var names []string
	policies, err := kube.Tracker().List(networkingv1.SchemeGroupVersion.WithResource("networkpolicies"), networkingv1.SchemeGroupVersion.WithKind("NetworkPolicy"), ns)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range policies.(*networkingv1.NetworkPolicyList).Items {
		names = append(names, p.Name)
	}
	services, err := kube.Tracker().List(corev1.SchemeGroupVersion.WithResource("services"), corev1.SchemeGroupVersion.WithKind("Service"), ns)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range services.(*corev1.ServiceList).Items {
		names = append(names, s.Name)
	}
	slices.Sort(names)
	return names
}
