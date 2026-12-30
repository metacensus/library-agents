package sandbox

import (
	"cmp"
	"maps"

	"sigs.k8s.io/yaml"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

const (
	// BaseImage is the image the built-in sandbox types run commands in,
	// tagged with its Dockerfile's digest; execd comes from the sidecar's image.
	BaseImage = "docker.io/metacensus/sandbox-base:f07dabe9efd9"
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
	// sandboxStorageLimit bounds the pod's emptyDirs together: workspace,
	// home and tmp, and in chart sandbox the sidecar's data.
	sandboxStorageLimit = "8Gi"
	workspaceSizeLimit  = "4Gi"
	// dataSizeLimit bounds the sidecar's data volume, in charts sandbox and sealed.
	dataSizeLimit = "1Gi"

	// containerExecdAddress is on the volume a container's sandbox and sidecar share.
	containerExecdAddress = "unix:/execd/execd.sock"

	// microVMRuntimeClass runs a microVM's sandbox pod, not its sidecar's.
	microVMRuntimeClass = "kata-fc"
	// healthPort is where the sidecar serves /ready, and its readiness probe asks.
	healthPort = 8080
	// podExecdPort is the one port a sidecar in a pod of its own reaches its sandbox at.
	podExecdPort = 7070

	defaultType  = config.DefaultSandboxType
	defaultChart = "sandbox"
	sealedChart  = "sealed"
	// sealedExecd is where chart sealed's init container copies execd.
	sealedExecd = "/execd/execd"
)

// sandboxType is a TypeSpec as this worker holds it.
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
	"microvm":    {"runtimeClassName": microVMRuntimeClass, "execdPort": podExecdPort},
	sealedChart:  {"execdPort": podExecdPort},
}

var defaultToolsets = []string{"command", "filesystem"}

var builtinTypes = map[string]sandboxType{
	defaultType: {chart: defaultChart, image: BaseImage, toolsets: defaultToolsets},
	"microvm":   {chart: "microvm", image: BaseImage, toolsets: defaultToolsets},
}

func chartValues(id, typeName string, pods Pods, typ sandboxType) (string, error) {
	temporal := map[string]any{"address": pods.TemporalAddress, "namespace": pods.TemporalNamespace}
	values := map[string]any{
		"sandboxId":                     id,
		"typeName":                      typeName,
		"taskQueue":                     TaskQueue(id),
		"namespace":                     pods.Namespace,
		"images":                        map[string]any{"sandbox": typ.image, "sidecar": cmp.Or(typ.sidecarImage, pods.SidecarImage), "pullPolicy": pullPolicy},
		"temporal":                      temporal,
		"uids":                          map[string]any{"sandbox": sandboxUID, "sidecar": sidecarUID},
		"workspaceSizeLimit":            workspaceSizeLimit,
		"dataSizeLimit":                 dataSizeLimit,
		"terminationGracePeriodSeconds": terminationGraceSeconds,
		"healthPort":                    healthPort,
		"resources": map[string]any{"sandbox": map[string]any{
			"requests": map[string]any{"cpu": sandboxCPURequest, "memory": sandboxMemoryRequest, "ephemeral-storage": sandboxStorageRequest},
			"limits":   map[string]any{"cpu": sandboxCPULimit, "memory": sandboxMemoryLimit, "ephemeral-storage": sandboxStorageLimit},
		}},
	}
	maps.Copy(values, chartSpecs[typ.chart])
	if typ.chart == sealedChart {
		temporal["peers"] = pods.TemporalPeers
		values["store"] = map[string]any{"cidrs": pods.StoreCIDRs, "port": pods.StorePort}
	}
	out, err := yaml.Marshal(values)
	return string(out), err
}
