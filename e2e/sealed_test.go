//go:build integration

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go/exec"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/converter"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/metacensus/library-agents/e2e/harness"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

const restricted = "sealed-restricted"

// probes prints each destination's exit status, 0 where it was reached; each
// of temporal and node is host:port.
func probes(temporal, node string) string {
	return fmt.Sprintf(`timeout 5 nslookup kubernetes.default.svc.cluster.local >/dev/null 2>&1; echo "dns $?"
timeout 5 bash -c 'exec 3<>/dev/tcp/%s' 2>/dev/null; echo "temporal $?"
timeout 5 bash -c 'exec 3<>/dev/tcp/%s' 2>/dev/null; echo "node $?"
timeout 5 bash -c 'exec 3<>/dev/tcp/1.1.1.1/443' 2>/dev/null; echo "outside $?"
`, strings.Replace(temporal, ":", "/", 1), strings.Replace(node, ":", "/", 1))
}

func TestSealed(t *testing.T) {
	t.Parallel()
	onNode(t, "sh", "-c", "kubectl create namespace "+restricted+" && kubectl label namespace "+restricted+" pod-security.kubernetes.io/enforce=restricted")
	t.Cleanup(func() { onNode(t, "kubectl", "delete", "namespace", restricted, "--wait=false") })

	s := harness.New(t)
	sealed := s.Sandbox("sealed", harness.Sh("echo reached"), harness.Done())
	got, status := harness.Cut(sealed.ToolOutputs()[0])
	id := sealed.SandboxID()
	temporal := onNode(t, "kubectl", "get", "pod", "-n", env.Namespace, "sandbox-"+id+"-sidecar",
		"-o", `jsonpath={.spec.containers[0].env[?(@.name=="TEMPORAL_ADDRESS")].value}`)
	node := onNode(t, "kubectl", "get", "node", "-o", `jsonpath={.items[0].status.addresses[?(@.type=="InternalIP")].address}`) + ":6443"
	reached := s.Exec(id, "sandbox", probes(temporal, node))
	containerID := s.Agent(harness.Sh("echo reached"), harness.Done()).SandboxID()
	control := s.Exec(containerID, "sandbox", probes(temporal, node))
	refused := refusals(t, "sandbox-"+id, "sandbox-"+id+"-sidecar", "sandbox-"+containerID)
	probed, controlProbed := sealProbe(t, s, id), sealProbe(t, s, containerID)
	t.Logf("the sealed sandbox's seal probe printed %q", probed)

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - its sidecar is Ready and runs a command in it", got == "reached\n" && strings.HasPrefix(status, "[exited 0 ")},
		{"success - its seal probe ran before its lease, and neither DNS nor TCP got out", strings.Contains(probed, "dns ") && strings.Contains(probed, "tcp ") && !strings.Contains(probed, "dns 0\n") && !strings.Contains(probed, "tcp 0\n")},
		{"success - a container sandbox runs no seal probe", controlProbed == ""},
		{"success - it reaches neither DNS, Temporal, the node nor an outside address", strings.Contains(reached, "dns ") && !strings.Contains(reached, "dns 0\n") && !strings.Contains(reached, "temporal 0\n") && !strings.Contains(reached, "node 0\n") && !strings.Contains(reached, "outside 0\n")},
		{"success - a container sandbox reaches DNS, Temporal, the node and an outside address by the same probes", strings.Contains(control, "dns 0\n") && strings.Contains(control, "temporal 0\n") && strings.Contains(control, "node 0\n") && strings.Contains(control, "outside 0\n")},
		{"success - Pod Security restricted admits both its pods", refused["sandbox-"+id] == "" && refused["sandbox-"+id+"-sidecar"] == ""},
		{"success - Pod Security restricted refuses a container sandbox's pod", strings.Contains(refused["sandbox-"+containerID], `violates PodSecurity "restricted`)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold: the sealed sandbox's seal probe printed %q and a container sandbox's %q; its command printed %q then %q; dialing Temporal at %q and the node at %q, the sealed sandbox printed %q and a container sandbox %q; restricted refused %q", probed, controlProbed, got, status, temporal, node, reached, control, refused)
			}
		})
	}
}

// sealProbe returns what the sandbox's first Run printed, as its history
// holds it, or "" where it ran none.
func sealProbe(t *testing.T, s *harness.Scenario, sandboxID string) string {
	t.Helper()
	runs := map[int64]bool{}
	history := s.Temporal().GetWorkflowHistory(t.Context(), "sandbox/"+sandboxID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		e, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			runs[e.GetEventId()] = a.GetActivityType().GetName() == sandboxv1.RunActivityName
		} else if a := e.GetActivityTaskCompletedEventAttributes(); a != nil && runs[a.GetScheduledEventId()] {
			var r sandboxv1.RunResult
			if err := converter.GetDefaultDataConverter().FromPayloads(a.GetResult(), &r); err != nil {
				t.Fatal(err)
			}
			return r.GetOutput()
		}
	}
	return ""
}

// refusals dry-runs each live pod, as the sandboxes worker created it, in namespace restricted.
func refusals(t *testing.T, pods ...string) map[string]string {
	t.Helper()
	refused := map[string]string{}
	for _, name := range pods {
		var live corev1.Pod
		// Exec puts any stderr after stdout, past the one JSON value Decode reads.
		if err := json.NewDecoder(strings.NewReader(onNode(t, "kubectl", "get", "pod", "-n", env.Namespace, name, "-o", "json"))).Decode(&live); err != nil {
			t.Fatal(err)
		}
		pod := corev1.Pod{
			TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: restricted, Labels: live.Labels},
			Spec:       live.Spec,
		}
		manifest, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		if code, out := run(t, "sh", "-c", "kubectl create --dry-run=server -f - <<'EOF'\n"+string(manifest)+"\nEOF"); code != 0 {
			refused[name] = out
		}
	}
	return refused
}

func onNode(t *testing.T, argv ...string) string {
	t.Helper()
	code, out := run(t, argv...)
	if code != 0 {
		t.Fatalf("%q exited %d:\n%s", argv, code, out)
	}
	return out
}

func run(t *testing.T, argv ...string) (int, string) {
	t.Helper()
	// Not the test's context, which a Cleanup finds cancelled.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), harness.WaitLimit)
	defer cancel()
	code, reader, err := env.Cluster.Exec(ctx, argv, exec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return code, string(out)
}
