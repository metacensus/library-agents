package sandbox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"maps"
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
	"sigs.k8s.io/yaml"

	charts "github.com/metacensus/library-agents/helm"
)

func renderChart(t *testing.T, typ sandboxType, id string, pods Pods) []*kubev1.Resource {
	t.Helper()
	values, err := chartValues(id, pods, typ)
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
	for name, typ := range builtinTypes {
		t.Run(name, func(t *testing.T) {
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
				{"success - the sandbox runs its type's image", sandbox.Image == sandboxImage},
				{"success - every container pulls by pullPolicy", slices.Equal(slices.Compact(pulls), []corev1.PullPolicy{pullPolicy})},
				{"success - commands run as sandboxUID and the sidecar as sidecarUID", *sandbox.SecurityContext.RunAsUser == sandboxUID && *sidecar.SecurityContext.RunAsUser == sidecarUID},
				{"success - the sidecar's pod grants it terminationGraceSeconds", *podOf["sidecar"].TerminationGracePeriodSeconds == terminationGraceSeconds},
				{"success - the sandbox's requests and limits are its resource constants alone", maps.Equal(quantities(sandbox.Resources.Requests), map[corev1.ResourceName]string{corev1.ResourceCPU: sandboxCPURequest, corev1.ResourceMemory: sandboxMemoryRequest, corev1.ResourceEphemeralStorage: sandboxStorageRequest}) && maps.Equal(quantities(sandbox.Resources.Limits), map[corev1.ResourceName]string{corev1.ResourceCPU: sandboxCPULimit, corev1.ResourceMemory: sandboxMemoryLimit, corev1.ResourceEphemeralStorage: sandboxStorageLimit})},
				{"success - the sandbox's workspace has sizeLimit workspaceSizeLimit", slices.ContainsFunc(podOf["sandbox"].Volumes, func(v corev1.Volume) bool {
					return v.Name == "workspace" && v.EmptyDir.SizeLimit.String() == workspaceSizeLimit
				})},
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

// A relative Put or Get path is under /workspace only while every chart runs
// the sandbox container there.
func TestCharts_SandboxRunsInWorkspace(t *testing.T) {
	entries, err := fs.ReadDir(charts.FS, ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		t.Run(e.Name(), func(t *testing.T) {
			var dirs []string
			for _, r := range renderChart(t, sandboxType{chart: e.Name(), image: sandboxImage}, "sb-1", Pods{}) {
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
				t.Errorf("the sandbox container's workingDir is %q, want one /workspace", dirs)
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
	tests := []struct {
		name       string
		dockerfile string
		repository string
		image      string
	}{
		{"success - the sandbox image", "Dockerfile", "docker.io/metacensus/sandbox-base", sandboxImage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := os.ReadFile(tt.dockerfile)
			if err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(raw)
			if want := tt.repository + ":" + hex.EncodeToString(sum[:])[:12]; tt.image != want {
				t.Errorf("the image is %q; %s's digest wants %q", tt.image, tt.dockerfile, want)
			}
		})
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
			typ := sandboxType{chart: chart, image: sandboxImage}
			raw, err := fs.ReadFile(charts.FS, typ.chart+"/values.yaml")
			if err != nil {
				t.Fatal(err)
			}
			set, err := chartValues("sb-1", Pods{}, typ)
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

type microVM struct {
	sandbox, sidecar corev1.Pod
	service          corev1.Service
	policy           networkingv1.NetworkPolicy
	order            []string
}

func renderMicroVM(t *testing.T, id string) microVM {
	t.Helper()
	var m microVM
	into := map[string]any{
		"pod-sandbox-" + id:              &m.sandbox,
		"pod-sandbox-" + id + "-sidecar": &m.sidecar,
		"service-sandbox-" + id:          &m.service,
		"networkpolicy-sandbox-" + id:    &m.policy,
	}
	for _, r := range renderChart(t, builtinTypes["microvm"], id, Pods{}) {
		target, ok := into[r.GetId()]
		if !ok {
			t.Fatalf("unexpected resource %s", r.GetId())
		}
		if err := yaml.Unmarshal(r.GetManifestYaml(), target); err != nil {
			t.Fatal(err)
		}
		m.order = append(m.order, r.GetId())
	}
	if len(m.order) != len(into) {
		t.Fatalf("rendered %v", m.order)
	}
	return m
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

func TestMicroVMChart_Pods(t *testing.T) {
	m := renderMicroVM(t, "sb-1")
	sandbox, sidecar := m.sandbox.Spec.Containers[0], m.sidecar.Spec.Containers[0]
	port := execdPort(m.sandbox)

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - the sandbox pod names microVMRuntimeClass", m.sandbox.Spec.RuntimeClassName != nil && *m.sandbox.Spec.RuntimeClassName == microVMRuntimeClass},
		{"success - the sidecar pod names none, so runs under runc", m.sidecar.Spec.RuntimeClassName == nil},
		{"success - execd listens on every interface at microVMExecdPort, which the sidecar dials", port == strconv.Itoa(microVMExecdPort) && slices.Contains(sidecar.Env, corev1.EnvVar{Name: "EXECD_ADDRESS", Value: "tcp:" + m.service.Name + ":" + port}) && strconv.Itoa(int(m.service.Spec.Ports[0].Port)) == port},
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
	own, other := renderMicroVM(t, "sb-1"), renderMicroVM(t, "sb-2")
	policy := own.policy.Spec
	guards := func(pod corev1.Pod) bool {
		return len(policy.PodSelector.MatchExpressions) == 0 && selects(policy.PodSelector.MatchLabels, pod)
	}
	admits := func(pod corev1.Pod) bool {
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
	atExecdAlone := !slices.ContainsFunc(policy.Ingress, func(rule networkingv1.NetworkPolicyIngressRule) bool {
		return len(rule.Ports) != 1 || rule.Ports[0].Port.String() != execdPort(own.sandbox)
	})

	tests := []struct {
		name  string
		holds bool
	}{
		{"success - its sandbox pod is guarded, its sidecar pod not", guards(own.sandbox) && !guards(own.sidecar)},
		{"success - its sidecar pod is admitted", admits(own.sidecar)},
		{"success - no other pod is admitted", !admits(own.sandbox) && !admits(other.sandbox) && !admits(other.sidecar)},
		{"success - it admits at execd's port alone", atExecdAlone},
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
