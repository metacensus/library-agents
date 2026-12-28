//go:build integration

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/exec"
	corev1 "k8s.io/api/core/v1"

	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

// Exec runs script with sh -c in a container of the sandbox's pod, failing the
// test unless it exits 0, and returns what it printed.
func (s *Scenario) Exec(sandboxID, container, script string) string {
	s.t.Helper()
	return s.onNode("kubectl", "exec", "-n", sandboxNamespace, "sandbox-"+sandboxID, "-c", container, "--", "sh", "-c", script)
}

// Offline cuts every sandbox's network but its way to Temporal, until the test
// ends. The policy covers every sandbox, so the test is not parallel, and it
// names one policy, so a test calls Offline once.
func (s *Scenario) Offline() {
	s.t.Helper()
	s.onNode("sh", "-c", `kubectl apply -f - <<'EOF'
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: offline
  namespace: `+sandboxNamespace+`
spec:
  podSelector:
    matchLabels:
      app.kubernetes.io/name: sandbox
  policyTypes: [Egress]
  egress:
    - to:
        - ipBlock:
            cidr: `+temporalPod+`/32
      ports:
        - port: 7233
EOF`)
	s.t.Cleanup(func() {
		s.onNode("kubectl", "delete", "networkpolicy", "-n", sandboxNamespace, "offline")
		// The deletion reaches the network plugin later; a pod the policy would
		// select reaches the kube API again once it has.
		s.onNode("sh", "-c", `until kubectl run offline-probe -n `+sandboxNamespace+` --rm -i --quiet --restart=Never \
  --image=`+sandbox.BaseImage+` --image-pull-policy=IfNotPresent -l app.kubernetes.io/name=sandbox \
  --command -- curl -sk -m 3 -o /dev/null https://kubernetes.default.svc; do sleep 1; done`)
	})
}

// Crash kills the sandbox's sidecar and waits for it to restart and the pod to
// be Ready again. The SIGKILL comes from the node, since the container's PID 1
// ignores one sent from within.
func (s *Scenario) Crash(sandboxID string) {
	s.t.Helper()
	_, before := s.sidecarStatus(sandboxID)
	id := strings.TrimPrefix(before.ContainerID, "containerd://")
	s.onNode("sh", "-c", `kill -KILL "$(crictl inspect -o go-template --template '{{.info.pid}}' `+id+`)"`)
	for deadline := time.Now().Add(WaitLimit); time.Now().Before(deadline); time.Sleep(time.Second) {
		if ready, now := s.sidecarStatus(sandboxID); ready && now.RestartCount > before.RestartCount {
			return
		}
	}
	s.t.Fatalf("the sidecar did not restart into a Ready pod within %s", WaitLimit)
}

func (s *Scenario) sidecarStatus(sandboxID string) (ready bool, status corev1.ContainerStatus) {
	s.t.Helper()
	var pod corev1.Pod
	out := s.onNode("kubectl", "get", "pod", "-n", sandboxNamespace, "sandbox-"+sandboxID, "-o", "json")
	if err := json.NewDecoder(strings.NewReader(out)).Decode(&pod); err != nil {
		s.t.Fatal(err)
	}
	i := slices.IndexFunc(pod.Status.InitContainerStatuses, func(c corev1.ContainerStatus) bool { return c.Name == "sidecar" })
	if i < 0 {
		s.t.Fatalf("sandbox-%s has no sidecar", sandboxID)
	}
	ready = slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
	return ready, pod.Status.InitContainerStatuses[i]
}

// MustHaveKataFC skips the test unless the cluster offers the kata-fc runtime
// class, and fails it instead under REQUIRE_KATA_FC.
func (s *Scenario) MustHaveKataFC() {
	s.t.Helper()
	if whyNoKataFC == "" {
		return
	}
	if os.Getenv("REQUIRE_KATA_FC") != "" {
		s.t.Fatal(whyNoKataFC)
	}
	s.t.Skip(whyNoKataFC)
}

func (s *Scenario) NodeKernel() string {
	s.t.Helper()
	return strings.TrimSpace(s.onNode("uname", "-r"))
}

// WorkspaceBytes returns the bytes allocated to the sandbox's workspace
// emptyDir on the node, as kubelet counts them.
func (s *Scenario) WorkspaceBytes(sandboxID string) int {
	s.t.Helper()
	uid := s.onNode("kubectl", "get", "pod", "-n", sandboxNamespace, "sandbox-"+sandboxID, "-o", "jsonpath={.metadata.uid}")
	var bytes int
	if _, err := fmt.Sscan(s.onNode("du", "-s", "-B1", "/var/lib/kubelet/pods/"+uid+"/volumes/kubernetes.io~empty-dir/workspace"), &bytes); err != nil {
		s.t.Fatal(err)
	}
	return bytes
}

// Execd returns the host:port a microVM sandbox's sidecar dials.
func (s *Scenario) Execd(sandboxID string) string {
	s.t.Helper()
	address := s.onNode("kubectl", "get", "pod", "-n", sandboxNamespace, "sandbox-"+sandboxID+"-sidecar",
		"-o", `jsonpath={.spec.containers[0].env[?(@.name=="EXECD_ADDRESS")].value}`)
	return strings.TrimPrefix(address, "tcp:")
}

func (s *Scenario) onNode(argv ...string) string {
	s.t.Helper()
	return Env{Cluster: node}.OnNode(s.t, argv...)
}

// OnNode runs argv on the node, failing the test unless it exits 0, and
// returns what it printed, any stderr after stdout.
func (e Env) OnNode(t testing.TB, argv ...string) string {
	t.Helper()
	// Not the test's context, which a Cleanup finds cancelled.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), WaitLimit)
	defer cancel()
	code, reader, err := e.Cluster.Exec(ctx, argv, exec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(reader) //nolint:forbidigo // a command the test runs on its own node, under WaitLimit
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("%q exited %d:\n%s", argv, code, out)
	}
	return string(out)
}
