package sandbox

import (
	"cmp"
	"maps"

	"sigs.k8s.io/yaml"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

const (
	// sandboxImage runs the commands, tagged with Dockerfile's digest; execd
	// comes from the sidecar's image.
	sandboxImage = "docker.io/metacensus/sandbox-base:c4d57141ceb9"
	// pullPolicy keeps the kubelet from looking on Docker Hub for the images
	// a test loads into the cluster node.
	pullPolicy = "IfNotPresent"
	// sandboxUID runs the commands, and sidecarUID the sidecar, the one UID a
	// unix: execd answers.
	sandboxUID = 1000
	sidecarUID = 1001
	// terminationGraceSeconds bounds the sidecar's shutdown once its pod is deleted.
	terminationGraceSeconds = 60
	// The sandbox container requests what an agent holds between commands and is
	// limited to one build.
	sandboxCPURequest     = "50m"
	sandboxCPULimit       = "2"
	sandboxMemoryRequest  = "256Mi"
	sandboxMemoryLimit    = "4Gi"
	sandboxStorageRequest = "1Gi"
	// sandboxStorageLimit counts the workspace; what workspaceSizeLimit leaves
	// holds $HOME's caches.
	sandboxStorageLimit = "8Gi"
	workspaceSizeLimit  = "4Gi"

	// containerExecdAddress is on the volume a container's sandbox and sidecar share.
	containerExecdAddress = "unix:/execd/execd.sock"

	// microVMRuntimeClass runs a microVM's sandbox pod, not its sidecar's.
	microVMRuntimeClass = "kata-fc"
	// microVMExecdPort is the one port a microVM's sidecar reaches its sandbox at.
	microVMExecdPort = 7070

	// defaultType is the type an unset name asks for, and defaultChart the
	// chart a configured type renders unless it names one.
	defaultType  = "container"
	defaultChart = "sandbox"
)

// defaultToolsets are what the library's sidecar serves: a built-in type's,
// and a configured type's unless it names its own.
var defaultToolsets = []string{"command", "filesystem"}

// sandboxType is a type's chart in helm/, the image its sandbox runs, the
// image its sidecar runs, Pods.SidecarImage if empty, and the toolsets its
// sidecar serves.
type sandboxType struct {
	chart        string
	image        string
	sidecarImage string
	toolsets     []string
}

func (t sandboxType) spec() *pb.TypeSpec {
	return &pb.TypeSpec{Chart: t.chart, Image: t.image, SidecarImage: t.sidecarImage, Toolsets: t.toolsets}
}

func typeOf(spec *pb.TypeSpec) sandboxType {
	return sandboxType{chart: spec.GetChart(), image: spec.GetImage(), sidecarImage: spec.GetSidecarImage(), toolsets: spec.GetToolsets()}
}

var chartSpecs = map[string]map[string]any{
	defaultChart: {"execdAddress": containerExecdAddress},
	"microvm":    {"runtimeClassName": microVMRuntimeClass, "execdPort": microVMExecdPort},
}

var builtinTypes = map[string]sandboxType{
	defaultType: {chart: defaultChart, image: sandboxImage, toolsets: defaultToolsets},
	"microvm":   {chart: "microvm", image: sandboxImage, toolsets: defaultToolsets},
}

func chartValues(id string, pods Pods, typ sandboxType) (string, error) {
	values := map[string]any{
		"sandboxId":                     id,
		"taskQueue":                     TaskQueue(id),
		"namespace":                     pods.Namespace,
		"images":                        map[string]any{"sandbox": typ.image, "sidecar": cmp.Or(typ.sidecarImage, pods.SidecarImage), "pullPolicy": pullPolicy},
		"temporal":                      map[string]any{"address": pods.TemporalAddress, "namespace": pods.TemporalNamespace},
		"uids":                          map[string]any{"sandbox": sandboxUID, "sidecar": sidecarUID},
		"workspaceSizeLimit":            workspaceSizeLimit,
		"terminationGracePeriodSeconds": terminationGraceSeconds,
		"resources": map[string]any{"sandbox": map[string]any{
			"requests": map[string]any{"cpu": sandboxCPURequest, "memory": sandboxMemoryRequest, "ephemeral-storage": sandboxStorageRequest},
			"limits":   map[string]any{"cpu": sandboxCPULimit, "memory": sandboxMemoryLimit, "ephemeral-storage": sandboxStorageLimit},
		}},
	}
	maps.Copy(values, chartSpecs[typ.chart])
	out, err := yaml.Marshal(values)
	return string(out), err
}
