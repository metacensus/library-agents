package sandbox

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"maps"
	"net"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	helmv1 "github.com/metacensus/library-temporal-kube/gen/helm/v1"
	kubev1 "github.com/metacensus/library-temporal-kube/gen/kube/v1"
	helm "github.com/metacensus/library-temporal-kube/lib/helm/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	charts "github.com/metacensus/library-agents/helm"
	"github.com/metacensus/library-agents/lib/workers/config"
)

func renderChart(t *testing.T, typ sandboxType, id string, pods Pods) []*kubev1.Resource {
	t.Helper()
	return renderType(t, config.DefaultSandboxType, typ, id, pods)
}

func renderType(t *testing.T, name string, typ sandboxType, id string, pods Pods) []*kubev1.Resource {
	t.Helper()
	values, err := chartValues(id, name, pods, typ)
	if err != nil {
		t.Fatal(err)
	}
	out, err := helm.NewActivities(charts.FS).RenderChart(context.Background(), &helmv1.RenderChartInput{
		Chart: typ.chart, ReleaseName: "sandbox-" + id, ValuesYaml: values,
	})
	if err != nil {
		t.Fatal(err)
	}
	return out.GetResources()
}

func TestChartValues(t *testing.T) {
	pods := Pods{Namespace: "ns-1", SidecarImage: "sidecar:1", TemporalAddress: "temporal-1:7233", TemporalNamespace: "tns-1"}
	for chart := range chartSpecs {
		t.Run(chart, func(t *testing.T) {
			typ := sandboxType{chart: chart, image: BaseImage}
			resources := renderChart(t, typ, "sb-1", pods)
			var manifests string
			containers := map[string]corev1.Container{}
			var pulls []corev1.PullPolicy
			podOf := map[string]corev1.PodSpec{}
			for _, r := range resources {
				manifests += string(r.GetManifestYaml())
				var pod corev1.Pod
				if err := yaml.Unmarshal(r.GetManifestYaml(), &pod); err != nil {
					t.Fatal(err)
				}
				for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
					containers[c.Name] = c
					pulls = append(pulls, c.ImagePullPolicy)
					podOf[c.Name] = pod.Spec
				}
			}
			sandbox, sidecar := containers["sandbox"], containers["sidecar"]

			tests := []struct {
				name  string
				holds bool
			}{
				{"success - each resource renders in the configured namespace", !slices.ContainsFunc(identifiers(resources), func(id *kubev1.ResourceIdentifier) bool { return id.GetNamespace() != pods.Namespace })},
				{"success - the sidecar runs the configured image", strings.Contains(manifests, "image: "+pods.SidecarImage+"\n")},
				{"success - the sidecar runs its type's own image, where it names one", typeSidecar(t, typ, pods)},
				{"success - the sidecar reaches the configured Temporal", strings.Contains(manifests, `value: "`+pods.TemporalAddress+"\"\n") && strings.Contains(manifests, `value: "`+pods.TemporalNamespace+"\"\n")},
				{"success - the sandbox runs its type's image", sandbox.Image == typ.image},
				{"success - every container pulls by pullPolicy", slices.Equal(slices.Compact(pulls), []corev1.PullPolicy{pullPolicy})},
				{"success - commands run as sandboxUID and the sidecar as sidecarUID", *sandbox.SecurityContext.RunAsUser == sandboxUID && *sidecar.SecurityContext.RunAsUser == sidecarUID},
				{"success - the sidecar's pod grants it terminationGraceSeconds", *podOf["sidecar"].TerminationGracePeriodSeconds == terminationGraceSeconds},
				{"success - the sandbox's requests and limits are its resource constants alone", maps.Equal(quantities(sandbox.Resources.Requests), map[corev1.ResourceName]string{corev1.ResourceCPU: sandboxCPURequest, corev1.ResourceMemory: sandboxMemoryRequest, corev1.ResourceEphemeralStorage: sandboxStorageRequest}) && maps.Equal(quantities(sandbox.Resources.Limits), map[corev1.ResourceName]string{corev1.ResourceCPU: sandboxCPULimit, corev1.ResourceMemory: sandboxMemoryLimit, corev1.ResourceEphemeralStorage: sandboxStorageLimit})},
				{"success - the sandbox's workspace has sizeLimit workspaceSizeLimit", slices.ContainsFunc(podOf["sandbox"].Volumes, func(v corev1.Volume) bool {
					return v.Name == "workspace" && v.EmptyDir.SizeLimit.String() == workspaceSizeLimit
				})},
				{"success - the sidecar's data volume, where its chart has one, has sizeLimit dataSizeLimit", slices.ContainsFunc(podOf["sidecar"].Volumes, func(v corev1.Volume) bool {
					return v.Name == "data" && v.EmptyDir.SizeLimit.String() == dataSizeLimit
				}) == (chart == defaultChart || chart == sealedChart)},
			}
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					if !tt.holds {
						t.Errorf("does not hold in:\n%s", manifests)
					}
				})
			}
		})
	}
}

// Relative Put and Get paths are under /workspace only while every chart's
// sandbox container runs there.
func TestCharts_SandboxRunsInWorkspace(t *testing.T) {
	for chart := range chartSpecs {
		t.Run(chart, func(t *testing.T) {
			var dirs []string
			for _, r := range renderChart(t, sandboxType{chart: chart, image: BaseImage}, "sb-1", Pods{}) {
				var pod corev1.Pod
				if err := yaml.Unmarshal(r.GetManifestYaml(), &pod); err != nil {
					t.Fatal(err)
				}
				for _, c := range pod.Spec.Containers {
					if c.Name == "sandbox" {
						dirs = append(dirs, c.WorkingDir)
					}
				}
			}
			if !slices.Equal(dirs, []string{"/workspace"}) {
				t.Errorf("sandbox workingDirs are %q, want [/workspace]", dirs)
			}
		})
	}
}

// The sidecar's health address and its readiness probe are one port, or Ready
// never means polling.
func TestCharts_SidecarHealthAddressIsItsReadinessPort(t *testing.T) {
	for chart := range chartSpecs {
		t.Run(chart, func(t *testing.T) {
			var sidecar *corev1.Container
			for _, r := range renderChart(t, sandboxType{chart: chart, image: BaseImage}, "sb-1", Pods{}) {
				var pod corev1.Pod
				if err := yaml.Unmarshal(r.GetManifestYaml(), &pod); err != nil {
					t.Fatal(err)
				}
				for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
					if c.Name == "sidecar" {
						sidecar = &c
					}
				}
			}
			if sidecar == nil || sidecar.ReadinessProbe == nil || sidecar.ReadinessProbe.HTTPGet == nil {
				t.Fatalf("no sidecar with an HTTP readiness probe in the %s chart", chart)
			}
			var address string
			for _, e := range sidecar.Env {
				if e.Name == "HEALTH_CHECK_ADDRESS" {
					address = e.Value
				}
			}
			_, port, err := net.SplitHostPort(address)
			if err != nil {
				t.Fatalf("HEALTH_CHECK_ADDRESS is %q: %v", address, err)
			}
			if p, err := strconv.Atoi(port); err != nil || p <= 0 {
				t.Errorf("HEALTH_CHECK_ADDRESS port is %q, want one above 0", port)
			}
			if probe := sidecar.ReadinessProbe.HTTPGet.Port.String(); probe != port {
				t.Errorf("HEALTH_CHECK_ADDRESS port is %s, the readiness probe's is %s", port, probe)
			}
		})
	}
}

const sandboxHome = "/home/sandbox"

func TestCharts_SandboxWritesOnlyItsVolumes(t *testing.T) {
	for chart := range chartSpecs {
		t.Run(chart, func(t *testing.T) {
			var readOnly bool
			var writable []string
			for _, r := range renderChart(t, sandboxType{chart: chart, image: BaseImage}, "sb-1", Pods{}) {
				var pod corev1.Pod
				if err := yaml.Unmarshal(r.GetManifestYaml(), &pod); err != nil {
					t.Fatal(err)
				}
				for _, c := range pod.Spec.Containers {
					if c.Name != "sandbox" {
						continue
					}
					readOnly = c.SecurityContext != nil && c.SecurityContext.ReadOnlyRootFilesystem != nil && *c.SecurityContext.ReadOnlyRootFilesystem
					for _, m := range c.VolumeMounts {
						if slices.ContainsFunc(pod.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == m.Name && v.EmptyDir != nil }) && !m.ReadOnly {
							writable = append(writable, m.MountPath)
						}
					}
				}
			}
			if !readOnly {
				t.Error("the sandbox's root is not read-only")
			}
			for _, p := range []string{sandboxHome, "/tmp", "/workspace"} {
				if !slices.Contains(writable, p) {
					t.Errorf("%s is not an emptyDir the sandbox writes; it writes %q", p, writable)
				}
			}
		})
	}
}

// An operator's policy selects one type's pods by agents.metacensus.org/sandbox-type.
func TestCharts_TypeLabel(t *testing.T) {
	tests := []struct {
		name     string
		typeName string
		typ      sandboxType
	}{
		{"success - built-in container, on chart sandbox", "container", builtinTypes["container"]},
		{"success - built-in microvm, on chart microvm", "microvm", builtinTypes["microvm"]},
		{"success - a configured type on chart sandbox", "app", sandboxType{chart: defaultChart, image: "app:1"}},
		{"success - a configured type on chart microvm", "vm", sandboxType{chart: "microvm", image: "vm:1"}},
		{"success - a configured type on chart sealed", "my.sealed_1", sandboxType{chart: sealedChart, image: "sealed:1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			labels := map[string]string{}
			for _, r := range renderType(t, tt.typeName, tt.typ, "sb-1", Pods{}) {
				var pod corev1.Pod
				if err := yaml.Unmarshal(r.GetManifestYaml(), &pod); err != nil {
					t.Fatal(err)
				}
				if pod.Kind == "Pod" {
					labels[pod.Name] = pod.Labels["agents.metacensus.org/sandbox-type"]
				}
			}
			if len(labels) == 0 || slices.ContainsFunc(slices.Collect(maps.Values(labels)), func(v string) bool { return v != tt.typeName }) {
				t.Errorf("pods' sandbox-type labels are %v, want %q on each", labels, tt.typeName)
			}
		})
	}
}

// typeSidecar holds when typ, given a sidecar image of its own, renders it in
// every place pods' would be.
func typeSidecar(t *testing.T, typ sandboxType, pods Pods) bool {
	t.Helper()
	typ.sidecarImage = "type-sidecar:1"
	var manifests string
	for _, r := range renderChart(t, typ, "sb-1", pods) {
		manifests += string(r.GetManifestYaml())
	}
	return strings.Contains(manifests, "image: "+typ.sidecarImage+"\n") && !strings.Contains(manifests, "image: "+pods.SidecarImage+"\n")
}

func quantities(list corev1.ResourceList) map[corev1.ResourceName]string {
	printed := map[corev1.ResourceName]string{}
	for name, q := range list {
		printed[name] = q.String()
	}
	return printed
}

func TestImages_MatchDockerfiles(t *testing.T) {
	raw, err := os.ReadFile("Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if want := "docker.io/metacensus/sandbox-base:" + hex.EncodeToString(sum[:])[:12]; BaseImage != want {
		t.Errorf("BaseImage is %q; Dockerfile's digest wants %q, so retag it in this PR", BaseImage, want)
	}
}

func TestDockerfiles_HoldWhatTheChartAssumes(t *testing.T) {
	tests := []struct {
		name       string
		dockerfile string
		want       string
		holds      func(raw, want string) bool
	}{
		{"success - the sandbox image adds sandboxUID, which runs the commands", "Dockerfile", "-u " + strconv.Itoa(sandboxUID) + " ", strings.Contains},
		{"success - the sandbox image's HOME is the volume the charts mount there", "Dockerfile", "\nENV HOME=" + sandboxHome + "\n", strings.Contains},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := os.ReadFile(tt.dockerfile)
			if err != nil {
				t.Fatal(err)
			}
			if !tt.holds(string(raw), tt.want) {
				t.Errorf("%s lacks %q", tt.dockerfile, tt.want)
			}
		})
	}
}

func leaves(prefix string, values any, into map[string]any) {
	m, ok := values.(map[string]any)
	if !ok {
		into[prefix] = values
		return
	}
	for k, v := range m {
		leaves(prefix+"."+k, v, into)
	}
}

func TestChartValues_Defaults(t *testing.T) {
	for chart := range chartSpecs {
		t.Run(chart, func(t *testing.T) {
			typ := sandboxType{chart: chart, image: BaseImage}
			raw, err := fs.ReadFile(charts.FS, typ.chart+"/values.yaml")
			if err != nil {
				t.Fatal(err)
			}
			set, err := chartValues("sb-1", config.DefaultSandboxType, Pods{}, typ)
			if err != nil {
				t.Fatal(err)
			}
			var declared, worker any
			if err := errors.Join(yaml.Unmarshal(raw, &declared), yaml.Unmarshal([]byte(set), &worker)); err != nil {
				t.Fatal(err)
			}
			defaults, values := map[string]any{}, map[string]any{}
			leaves("", declared, defaults)
			leaves("", worker, values)

			tests := []struct {
				name  string
				holds bool
			}{
				{"success - the worker sets every key the chart declares, and no other", slices.Equal(slices.Sorted(maps.Keys(defaults)), slices.Sorted(maps.Keys(values)))},
				{"success - every value the chart declares is empty", !slices.ContainsFunc(slices.Collect(maps.Values(defaults)), func(v any) bool { return v != nil && v != "" && !reflect.DeepEqual(v, []any{}) })},
			}
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					if !tt.holds {
						t.Errorf("does not hold: values.yaml %v, worker %v", defaults, values)
					}
				})
			}
		})
	}
}

func TestSandboxChart_Sidecar(t *testing.T) {
	resources := renderChart(t, builtinTypes["container"], "sb-1", Pods{})
	var pod corev1.Pod
	if err := yaml.Unmarshal(resources[0].GetManifestYaml(), &pod); err != nil {
		t.Fatal(err)
	}
	containers := map[string]corev1.Container{}
	for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		containers[c.Name] = c
	}
	sandbox, sidecar := containers["sandbox"], containers["sidecar"]
	var shared []string
	for _, m := range sandbox.VolumeMounts {
		if slices.ContainsFunc(sidecar.VolumeMounts, func(s corev1.VolumeMount) bool { return s.Name == m.Name }) {
			shared = append(shared, m.Name)
		}
	}
	address := sandbox.Command[slices.Index(sandbox.Command, "-address")+1]

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - the containers share no PID namespace", pod.Spec.ShareProcessNamespace == nil || !*pod.Spec.ShareProcessNamespace},
		{"success - commands run as a UID other than the sidecar's", *sandbox.SecurityContext.RunAsUser != *sidecar.SecurityContext.RunAsUser},
		{"success - commands cannot gain another UID", !*sandbox.SecurityContext.AllowPrivilegeEscalation},
		{"success - execd listens at containerExecdAddress, a unix: address the sidecar dials", address == containerExecdAddress && strings.HasPrefix(address, "unix:") && slices.Contains(sidecar.Env, corev1.EnvVar{Name: "EXECD_ADDRESS", Value: address})},
		{"success - execd answers the sidecar's UID", sandbox.Command[slices.Index(sandbox.Command, "-client-uid")+1] == strconv.FormatInt(*sidecar.SecurityContext.RunAsUser, 10)},
		{"success - the containers share only execd's volume", slices.Equal(shared, []string{"execd"})},
		{"success - the sidecar mounts the emptyDir data at /data", slices.ContainsFunc(sidecar.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "data" && m.MountPath == "/data" }) &&
			slices.ContainsFunc(pod.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == "data" && v.EmptyDir != nil })},
		{"success - the sandbox takes no env", sandbox.Env == nil},
		{"success - the sidecar restarts though the pod does not", sidecar.RestartPolicy != nil && *sidecar.RestartPolicy == corev1.ContainerRestartPolicyAlways && pod.Spec.RestartPolicy == corev1.RestartPolicyNever},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold in:\n%s", resources[0].GetManifestYaml())
			}
		})
	}
}

type podPair struct {
	sandbox, sidecar corev1.Pod
	service          corev1.Service
	policies         map[string]networkingv1.NetworkPolicySpec
	order            []string
}

// pairPods reach Temporal by a name, and a sealed sidecar the store at one address.
var pairPods = Pods{TemporalAddress: "temporal-1:7233", StoreCIDRs: []string{"10.0.0.5/32"}, StorePort: 9000}

func renderPodPair(t *testing.T, chart, id string) podPair {
	t.Helper()
	return renderPodPairOn(t, chart, id, pairPods)
}

func renderPodPairOn(t *testing.T, chart, id string, pods Pods) podPair {
	t.Helper()
	p := podPair{policies: map[string]networkingv1.NetworkPolicySpec{}}
	into := map[string]any{
		"pod-sandbox-" + id:              &p.sandbox,
		"pod-sandbox-" + id + "-sidecar": &p.sidecar,
		"service-sandbox-" + id:          &p.service,
	}
	for _, r := range renderChart(t, sandboxType{chart: chart, image: BaseImage}, id, pods) {
		p.order = append(p.order, r.GetId())
		if name, ok := strings.CutPrefix(r.GetId(), "networkpolicy-"); ok {
			var policy networkingv1.NetworkPolicy
			if err := yaml.Unmarshal(r.GetManifestYaml(), &policy); err != nil {
				t.Fatal(err)
			}
			p.policies[name] = policy.Spec
			continue
		}
		target, ok := into[r.GetId()]
		if !ok {
			t.Fatalf("unexpected resource %s", r.GetId())
		}
		if err := yaml.Unmarshal(r.GetManifestYaml(), target); err != nil {
			t.Fatal(err)
		}
	}
	if len(p.order) != len(into)+len(p.policies) {
		t.Fatalf("rendered %v", p.order)
	}
	return p
}

func selects(selector map[string]string, pod corev1.Pod) bool {
	for k, v := range selector {
		if pod.Labels[k] != v {
			return false
		}
	}
	return true
}

func execdPort(sandbox corev1.Pod) string {
	c := sandbox.Spec.Containers[0].Command
	port, _ := strings.CutPrefix(c[slices.Index(c, "-address")+1], "tcp::")
	return port
}

// guards holds when policy applies to pod, by labels alone.
func guards(policy networkingv1.NetworkPolicySpec, pod corev1.Pod) bool {
	return len(policy.PodSelector.MatchExpressions) == 0 && selects(policy.PodSelector.MatchLabels, pod)
}

// admits holds when any of policy's ingress rules could let pod in.
func admits(policy networkingv1.NetworkPolicySpec, pod corev1.Pod) bool {
	for _, rule := range policy.Ingress {
		if len(rule.From) == 0 {
			return true
		}
		for _, peer := range rule.From {
			if peer.NamespaceSelector != nil || peer.IPBlock != nil || peer.PodSelector == nil || len(peer.PodSelector.MatchExpressions) > 0 || selects(peer.PodSelector.MatchLabels, pod) {
				return true
			}
		}
	}
	return false
}

// egressTo writes each of policy's egress rules as its peers, then its ports:
// "pod k=v,…" for a pod in the policy's namespace, "any-namespace pod k=v,…",
// "namespace k=v,… pod k=v,…", a CIDR, or "anywhere" for a rule with none.
func egressTo(policy networkingv1.NetworkPolicySpec) []string {
	labeled := func(s *metav1.LabelSelector) string {
		labels := slices.Sorted(maps.Keys(s.MatchLabels))
		for i, k := range labels {
			labels[i] = k + "=" + s.MatchLabels[k]
		}
		return strings.Join(labels, ",")
	}
	var rules []string
	for _, rule := range policy.Egress {
		var peers, ports []string
		for _, peer := range rule.To {
			switch ns := peer.NamespaceSelector; {
			case peer.IPBlock != nil:
				peers = append(peers, peer.IPBlock.CIDR)
			case peer.PodSelector == nil || len(peer.PodSelector.MatchExpressions) > 0 || ns != nil && len(ns.MatchExpressions) > 0:
				peers = append(peers, "unread peer")
			case ns == nil:
				peers = append(peers, "pod "+labeled(peer.PodSelector))
			case len(ns.MatchLabels) == 0:
				peers = append(peers, "any-namespace pod "+labeled(peer.PodSelector))
			default:
				peers = append(peers, "namespace "+labeled(ns)+" pod "+labeled(peer.PodSelector))
			}
		}
		if len(peers) == 0 {
			peers = []string{"anywhere"}
		}
		for _, port := range rule.Ports {
			ports = append(ports, string(cmp.Or(ptrValue(port.Protocol), corev1.ProtocolTCP))+"/"+port.Port.String())
		}
		rules = append(rules, strings.Join(peers, " ")+" at "+strings.Join(ports, " "))
	}
	return rules
}

func ptrValue[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

func atPortAlone(policy networkingv1.NetworkPolicySpec, port string) bool {
	return !slices.ContainsFunc(policy.Ingress, func(rule networkingv1.NetworkPolicyIngressRule) bool {
		return len(rule.Ports) != 1 || rule.Ports[0].Port.String() != port
	})
}

func TestMicroVMChart_Pods(t *testing.T) {
	m := renderPodPair(t, "microvm", "sb-1")
	sandbox, sidecar := m.sandbox.Spec.Containers[0], m.sidecar.Spec.Containers[0]
	port := execdPort(m.sandbox)

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - the sandbox pod names microVMRuntimeClass", m.sandbox.Spec.RuntimeClassName != nil && *m.sandbox.Spec.RuntimeClassName == microVMRuntimeClass},
		{"success - the sidecar pod names none, so runs under runc", m.sidecar.Spec.RuntimeClassName == nil},
		{"success - execd listens on every interface at podExecdPort, which the sidecar dials", port == strconv.Itoa(podExecdPort) && slices.Contains(sidecar.Env, corev1.EnvVar{Name: "EXECD_ADDRESS", Value: "tcp:" + m.service.Name + ":" + port}) && strconv.Itoa(int(m.service.Spec.Ports[0].Port)) == port},
		{"success - the sidecar's lookup names the sandbox pod alone", m.service.Spec.ClusterIP == corev1.ClusterIPNone && selects(m.service.Spec.Selector, m.sandbox) && !selects(m.service.Spec.Selector, m.sidecar)},
		{"success - execd names the sidecar's UID", sandbox.Command[slices.Index(sandbox.Command, "-client-uid")+1] == strconv.FormatInt(*sidecar.SecurityContext.RunAsUser, 10)},
		{"success - commands cannot gain another UID", !*sandbox.SecurityContext.AllowPrivilegeEscalation},
		{"success - the sandbox pod's fsGroup is sandboxUID", *m.sandbox.Spec.SecurityContext.FSGroup == sandboxUID},
		{"success - neither pod gets a cluster identity", !*m.sandbox.Spec.AutomountServiceAccountToken && !*m.sidecar.Spec.AutomountServiceAccountToken},
		{"success - the sidecar restarts when it exits and the sandbox does not", m.sidecar.Spec.RestartPolicy == corev1.RestartPolicyAlways && m.sandbox.Spec.RestartPolicy == corev1.RestartPolicyNever},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold in %+v", m)
			}
		})
	}
}

func TestMicroVMChart_Policy(t *testing.T) {
	own, other := renderPodPair(t, "microvm", "sb-1"), renderPodPair(t, "microvm", "sb-2")
	policy := own.policies["sandbox-sb-1"]

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - its sandbox pod is guarded, its sidecar pod not", guards(policy, own.sandbox) && !guards(policy, own.sidecar)},
		{"success - its sidecar pod is admitted", admits(policy, own.sidecar)},
		{"success - no other pod is admitted", !admits(policy, own.sandbox) && !admits(policy, other.sandbox) && !admits(policy, other.sidecar)},
		{"success - it admits at execd's port alone", atPortAlone(policy, execdPort(own.sandbox))},
		{"success - it is created before either pod", own.order[0] == "networkpolicy-sandbox-sb-1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold for %+v, created in order %v", policy, own.order)
			}
		})
	}
}

func TestSealedChart_Pods(t *testing.T) {
	s := renderPodPair(t, "sealed", "sb-1")
	sandbox, sidecar := s.sandbox.Spec.Containers[0], s.sidecar.Spec.Containers[0]
	port := execdPort(s.sandbox)

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - neither pod names a runtime class, so both run on the default", s.sandbox.Spec.RuntimeClassName == nil && s.sidecar.Spec.RuntimeClassName == nil},
		{"success - execd listens on every interface at podExecdPort, which the sidecar dials", port == strconv.Itoa(podExecdPort) && slices.Contains(sidecar.Env, corev1.EnvVar{Name: "EXECD_ADDRESS", Value: "tcp:" + s.service.Name + ":" + port}) && strconv.Itoa(int(s.service.Spec.Ports[0].Port)) == port},
		{"success - the sidecar's lookup names the sandbox pod alone", s.service.Spec.ClusterIP == corev1.ClusterIPNone && selects(s.service.Spec.Selector, s.sandbox) && !selects(s.service.Spec.Selector, s.sidecar)},
		{"success - execd names the sidecar's UID", sandbox.Command[slices.Index(sandbox.Command, "-client-uid")+1] == strconv.FormatInt(*sidecar.SecurityContext.RunAsUser, 10)},
		{"success - each pod carries its role labels", selects(map[string]string{"app.kubernetes.io/name": "sandbox", "app.kubernetes.io/component": "sandbox"}, s.sandbox) && selects(map[string]string{"app.kubernetes.io/name": "sandbox", "app.kubernetes.io/component": "sidecar"}, s.sidecar)},
		{"success - the sidecar mounts the emptyDir data at /data", slices.ContainsFunc(sidecar.VolumeMounts, func(m corev1.VolumeMount) bool { return m.Name == "data" && m.MountPath == "/data" }) &&
			slices.ContainsFunc(s.sidecar.Spec.Volumes, func(v corev1.Volume) bool { return v.Name == "data" && v.EmptyDir != nil })},
		{"success - neither pod gets a cluster identity", !*s.sandbox.Spec.AutomountServiceAccountToken && !*s.sidecar.Spec.AutomountServiceAccountToken},
		{"success - the sidecar restarts when it exits and the sandbox does not", s.sidecar.Spec.RestartPolicy == corev1.RestartPolicyAlways && s.sandbox.Spec.RestartPolicy == corev1.RestartPolicyNever},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold in %+v", s)
			}
		})
	}
}

func TestSealedChart_Policies(t *testing.T) {
	own, other := renderPodPair(t, "sealed", "sb-1"), renderPodPair(t, "sealed", "sb-2")
	storeless := renderPodPairOn(t, "sealed", "sb-1", Pods{TemporalAddress: pairPods.TemporalAddress})
	sandbox, sidecar := own.policies["sandbox-sb-1"], own.policies["sandbox-sb-1-sidecar"]
	// sidecarNeeds is what the sidecar's policy lets out, Temporal's port at temporal.
	sidecarNeeds := func(temporal string) []string {
		return []string{
			"any-namespace pod k8s-app=kube-dns at UDP/53 TCP/53",
			"pod agents.metacensus.org/sandbox-id=sb-1,app.kubernetes.io/component=sandbox at TCP/" + execdPort(own.sandbox),
			temporal + " at TCP/7233",
		}
	}
	const store = "10.0.0.5/32 at TCP/9000"
	// peered is the sidecar's egress where SANDBOX_TEMPORAL_PEER is peer.
	peered := func(peer string) []string {
		pods := pairPods
		var err error
		if pods.TemporalPeers, err = parseTemporalPeer(peer); err != nil {
			t.Fatal(err)
		}
		return egressTo(renderPodPairOn(t, "sealed", "sb-1", pods).policies["sandbox-sb-1-sidecar"])
	}
	stored := func(address string) []string {
		pods := pairPods
		var err error
		if pods.StoreCIDRs, pods.StorePort, err = parseStore(address); err != nil {
			t.Fatal(err)
		}
		return egressTo(renderPodPairOn(t, "sealed", "sb-1", pods).policies["sandbox-sb-1-sidecar"])
	}
	everyPod := []corev1.Pod{own.sandbox, own.sidecar, other.sandbox, other.sidecar}
	admitsAny := func(policy networkingv1.NetworkPolicySpec, pods ...corev1.Pod) bool {
		return slices.ContainsFunc(pods, func(pod corev1.Pod) bool { return admits(policy, pod) })
	}

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - it renders the two policies alone", len(own.policies) == 2},
		{"success - sandbox-<id> guards its sandbox pod alone", guards(sandbox, own.sandbox) && !guards(sandbox, own.sidecar) && !guards(sandbox, other.sandbox)},
		{"success - sandbox-<id> governs Ingress and Egress", slices.Equal(sandbox.PolicyTypes, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress})},
		{"success - sandbox-<id> admits its sidecar pod and no other", admits(sandbox, own.sidecar) && !admitsAny(sandbox, own.sandbox, other.sandbox, other.sidecar)},
		{"success - sandbox-<id> admits at execd's port alone", atPortAlone(sandbox, execdPort(own.sandbox))},
		{"success - sandbox-<id> lets nothing out, DNS included", len(sandbox.Egress) == 0},
		{"success - sandbox-<id>-sidecar guards its sidecar pod alone", guards(sidecar, own.sidecar) && !guards(sidecar, own.sandbox) && !guards(sidecar, other.sidecar)},
		{"success - sandbox-<id>-sidecar governs Ingress and Egress", slices.Equal(sidecar.PolicyTypes, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress, networkingv1.PolicyTypeEgress})},
		{"success - sandbox-<id>-sidecar lets out cluster DNS, its own sandbox at execd's port, Temporal's port to any address where no peer is configured, and the store alone", slices.Equal(egressTo(sidecar), append(sidecarNeeds("anywhere"), store))},
		{"success - sandbox-<id>-sidecar lets out Temporal at its IP or CIDR alone where one is configured", slices.Equal(peered("10.0.1.0/24"), append(sidecarNeeds("10.0.1.0/24"), store))},
		{"success - sandbox-<id>-sidecar lets out Temporal at the pods its labels select in its namespace alone where they are configured", slices.Equal(peered("temporal/app.kubernetes.io/component=frontend"), append(sidecarNeeds("namespace kubernetes.io/metadata.name=temporal pod app.kubernetes.io/component=frontend"), store))},
		{"success - sandbox-<id>-sidecar lets out the store at each of its addresses, an ipBlock apiece, at its one port", slices.Equal(stored("10.0.0.5,10.0.1.0/24:9000"), append(sidecarNeeds("anywhere"), "10.0.0.5/32 10.0.1.0/24 at TCP/9000"))},
		{"success - sandbox-<id>-sidecar lets out a store's IPv6 addresses, bracketed together, each masked", slices.Equal(stored("[fd00::1,fd00::2/64]:443"), append(sidecarNeeds("anywhere"), "fd00::1/128 fd00::/64 at TCP/443"))},
		{"success - sandbox-<id>-sidecar lets out no store where none is configured", slices.Equal(egressTo(storeless.policies["sandbox-sb-1-sidecar"]), sidecarNeeds("anywhere"))},
		{"success - sandbox-<id>-sidecar admits nothing", len(sidecar.Ingress) == 0 && !admitsAny(sidecar, everyPod...)},
		{"success - both policies are created before either pod", strings.HasPrefix(own.order[0], "networkpolicy-") && strings.HasPrefix(own.order[1], "networkpolicy-")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !tt.holds {
				t.Errorf("does not hold for %+v, created in order %v", own.policies, own.order)
			}
		})
	}
}

func TestSealedChart_Restricted(t *testing.T) {
	s := renderPodPair(t, "sealed", "sb-1")
	for _, pod := range []corev1.Pod{s.sandbox, s.sidecar} {
		podContext := cmp.Or(pod.Spec.SecurityContext, &corev1.PodSecurityContext{})
		for _, c := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
			t.Run(pod.Name+"/"+c.Name, func(t *testing.T) {
				sc := cmp.Or(c.SecurityContext, &corev1.SecurityContext{})
				nonRoot := cmp.Or(sc.RunAsNonRoot, podContext.RunAsNonRoot)
				uid := cmp.Or(sc.RunAsUser, podContext.RunAsUser)
				seccomp := cmp.Or(sc.SeccompProfile, podContext.SeccompProfile)

				tests := []struct {
					name  string
					holds bool
				}{
					{"success - it runs as non-root", nonRoot != nil && *nonRoot},
					{"success - it names a numeric UID other than root", uid != nil && *uid > 0},
					{"success - it cannot gain privileges", sc.AllowPrivilegeEscalation != nil && !*sc.AllowPrivilegeEscalation},
					{"success - it drops every capability and adds none", sc.Capabilities != nil && slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) && len(sc.Capabilities.Add) == 0},
					{"success - its seccomp profile is RuntimeDefault", seccomp != nil && seccomp.Type == corev1.SeccompProfileTypeRuntimeDefault},
				}
				for _, tt := range tests {
					t.Run(tt.name, func(t *testing.T) {
						if !tt.holds {
							t.Errorf("does not hold for %+v in a pod with %+v", sc, podContext)
						}
					})
				}
			})
		}
	}
}
