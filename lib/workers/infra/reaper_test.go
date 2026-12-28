package infra

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.uber.org/fx"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	ns       = "sandboxes"
	sandboxA = "6f1c2d3e-0000-4000-8000-00000000000a"
	sandboxB = "6f1c2d3e-0000-4000-8000-00000000000b"
)

var now = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

var (
	errTemporalUnavailable = errors.New("temporal unavailable")
	errKubeUnavailable     = errors.New("kube unavailable")
)

// workflowsAt answers Describe per workflow id: RUNNING, a closedAgo, or an
// error. An id it lacks is past retention.
type workflowsAt map[string]any

type closedAgo time.Duration

func (w workflowsAt) DescribeWorkflowExecution(_ context.Context, workflowID, _ string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	switch v := w[workflowID].(type) {
	case enumspb.WorkflowExecutionStatus:
		return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{Status: v}}, nil
	case closedAgo:
		return &workflowservice.DescribeWorkflowExecutionResponse{WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Status:    enumspb.WORKFLOW_EXECUTION_STATUS_FAILED,
			CloseTime: timestamppb.New(now.Add(-time.Duration(v))),
		}}, nil
	case error:
		return nil, v
	}
	return nil, serviceerror.NewNotFound("workflow not found")
}

// shutdowns counts the worker's shutdowns.
type shutdowns int

func (s *shutdowns) Shutdown(...fx.ShutdownOption) error {
	*s++
	return nil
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

func pod(name, id string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID("uid-" + name), Labels: map[string]string{idLabel: id}}}
}

// owned gives p a controller, as a Deployment's ReplicaSet would.
func owned(p *corev1.Pod) *corev1.Pod {
	controller := true
	p.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs", UID: "uid-rs", Controller: &controller}}
	return p
}

// sealedPods are chart sealed's sandbox pod and sidecar pod.
func sealedPods(id string) []runtime.Object {
	return []runtime.Object{pod("sandbox-"+id, id), pod("sandbox-"+id+"-sidecar", id)}
}

func sealedPodNames(id string) []string {
	return []string{"pod/sandbox-" + id, "pod/sandbox-" + id + "-sidecar"}
}

func TestReaper_ReapAll(t *testing.T) {
	ended, recent := closedAgo(closeGrace+time.Minute), closedAgo(closeGrace-time.Minute)
	tests := []struct {
		name      string
		objects   []runtime.Object
		workflows workflowsAt
		failList  string
		// wantKept holds what is left after each pass, one pass per entry.
		wantKept [][]string
		wantErr  error
	}{
		{
			name:      "success - a run closed past the grace has its kept policies and Service go once its pods are gone",
			objects:   sealed(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: ended},
			wantKept:  [][]string{nil},
		},
		{
			name:      "success - a run closed within the grace keeps its objects, for a Create still in flight",
			objects:   sealed(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: recent},
			wantKept:  [][]string{sealedNames(sandboxA)},
		},
		{
			name:     "success - a run past retention has its kept objects go",
			objects:  sealed(sandboxA),
			wantKept: [][]string{nil},
		},
		{
			name:      "success - a live sandbox keeps its objects, its pods gone or not yet made",
			objects:   sealed(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING},
			wantKept:  [][]string{sealedNames(sandboxA)},
		},
		{
			name:    "success - a live sandbox and a run within the grace keep their pods",
			objects: slices.Concat(sealed(sandboxA), sealedPods(sandboxA), sealed(sandboxB), sealedPods(sandboxB)),
			workflows: workflowsAt{
				"sandbox/" + sandboxA: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
				"sandbox/" + sandboxB: recent,
			},
			wantKept: [][]string{
				slices.Concat(sealedNames(sandboxA), sealedPodNames(sandboxA), sealedNames(sandboxB), sealedPodNames(sandboxB)),
				slices.Concat(sealedNames(sandboxA), sealedPodNames(sandboxA), sealedNames(sandboxB), sealedPodNames(sandboxB)),
			},
		},
		{
			name:      "success - an ended run's pods go on one pass, and its policies and Service on the next",
			objects:   slices.Concat(sealed(sandboxA), sealedPods(sandboxA)),
			workflows: workflowsAt{"sandbox/" + sandboxA: ended},
			wantKept:  [][]string{sealedNames(sandboxA), nil},
		},
		{
			name:      "success - an ended run with pods and no policies has its pods go",
			objects:   sealedPods(sandboxA),
			workflows: workflowsAt{"sandbox/" + sandboxA: ended},
			wantKept:  [][]string{nil},
		},
		{
			name:     "success - a run past retention has its pods go",
			objects:  slices.Concat(sealed(sandboxA), sealedPods(sandboxA)),
			wantKept: [][]string{sealedNames(sandboxA)},
		},
		{
			name:      "success - a pod a controller owns is left, and its sandbox stays sealed",
			objects:   append(sealed(sandboxA), owned(pod("sandbox-"+sandboxA, sandboxA))),
			workflows: workflowsAt{"sandbox/" + sandboxA: ended},
			wantKept: [][]string{
				append(sealedNames(sandboxA), "pod/sandbox-"+sandboxA),
				append(sealedNames(sandboxA), "pod/sandbox-"+sandboxA),
			},
		},
		{
			name:    "success - only the ended sandbox's objects go",
			objects: slices.Concat(sealed(sandboxA), sealed(sandboxB), sealedPods(sandboxB)),
			workflows: workflowsAt{
				"sandbox/" + sandboxA: ended,
				"sandbox/" + sandboxB: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			},
			wantKept: [][]string{slices.Concat(sealedNames(sandboxB), sealedPodNames(sandboxB))},
		},
		{
			name: "success - objects no sandbox rendered are left",
			objects: []runtime.Object{
				service("app", ""),
				policy("default-deny", ""),
				policy("other-"+sandboxA, sandboxA),
				pod("other-"+sandboxA, sandboxA),
			},
			wantKept: [][]string{{"app", "default-deny", "other-" + sandboxA, "pod/other-" + sandboxA}},
		},
		{
			name:      "error - a failed pod list leaves every sandbox sealed",
			objects:   slices.Concat(sealed(sandboxA), sealedPods(sandboxA)),
			workflows: workflowsAt{"sandbox/" + sandboxA: ended},
			failList:  "pods",
			wantKept:  [][]string{slices.Concat(sealedNames(sandboxA), sealedPodNames(sandboxA))},
			wantErr:   errKubeUnavailable,
		},
		{
			name:     "error - a failed policy list still reaps the Services",
			objects:  sealed(sandboxA),
			failList: "networkpolicies",
			wantKept: [][]string{{"sandbox-" + sandboxA, "sandbox-" + sandboxA + "-sidecar"}},
			wantErr:  errKubeUnavailable,
		},
		{
			name:     "error - a failed Service list still reaps the policies",
			objects:  sealed(sandboxA),
			failList: "services",
			wantKept: [][]string{{"sandbox-" + sandboxA}},
			wantErr:  errKubeUnavailable,
		},
		{
			name:    "error - a sandbox whose run cannot be read is left, and the rest still reaped",
			objects: append(sealed(sandboxA), sealed(sandboxB)...),
			workflows: workflowsAt{
				"sandbox/" + sandboxA: errTemporalUnavailable,
				"sandbox/" + sandboxB: ended,
			},
			wantKept: [][]string{sealedNames(sandboxA)},
			wantErr:  errTemporalUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kube := fake.NewClientset(tt.objects...)
			if tt.failList != "" {
				kube.PrependReactor("list", tt.failList, func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, errKubeUnavailable
				})
			}
			r := &reaper{kube: kube, workflows: tt.workflows, namespace: ns, now: func() time.Time { return now }}

			for pass, want := range tt.wantKept {
				err := r.reapAll(t.Context())

				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("pass %d: reapAll() error = %v, want %v", pass+1, err, tt.wantErr)
				}
				if got := remaining(t, kube); !slices.Equal(got, slices.Sorted(slices.Values(want))) {
					t.Errorf("pass %d: kept %v, want %v", pass+1, got, want)
				}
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

func TestReaper_Run(t *testing.T) {
	tests := []struct {
		name          string
		listErr       error
		wantShutdowns shutdowns
	}{
		{
			name:          "error - a forbidden list shuts the worker down",
			listErr:       apierrors.NewForbidden(schema.GroupResource{Group: "networking.k8s.io", Resource: "networkpolicies"}, "", errKubeUnavailable),
			wantShutdowns: 1,
		},
		{
			name:    "error - any other failure is retried on the next pass",
			listErr: errKubeUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kube := fake.NewClientset()
			kube.PrependReactor("list", "networkpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, tt.listErr
			})
			var got shutdowns
			r := &reaper{kube: kube, workflows: workflowsAt{}, namespace: ns, now: func() time.Time { return now }, shutdown: &got, log: slog.New(slog.DiscardHandler)}
			// Bounded, so a shutdown that never comes fails rather than hangs.
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			if tt.wantShutdowns == 0 {
				cancel()
			}
			defer cancel()

			r.run(ctx)

			if got != tt.wantShutdowns {
				t.Errorf("shutdowns = %d, want %d", got, tt.wantShutdowns)
			}
		})
	}
}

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
	pods, err := kube.Tracker().List(corev1.SchemeGroupVersion.WithResource("pods"), corev1.SchemeGroupVersion.WithKind("Pod"), ns)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pods.(*corev1.PodList).Items {
		names = append(names, "pod/"+p.Name)
	}
	slices.Sort(names)
	return names
}
