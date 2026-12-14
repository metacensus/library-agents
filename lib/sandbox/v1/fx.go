package sandbox

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"strings"

	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

var Module = fx.Module("sandbox",
	fx.Provide(NewActivities, NewWorkflows),
)

// NewWorkflows reads SANDBOX_*. By default a pod reaches Temporal as this
// worker does, which holds wherever the two share a network.
func NewWorkflows(cfg *config.Config) (Workflows, error) {
	pods := Pods{
		Namespace:         cmp.Or(os.Getenv("SANDBOX_NAMESPACE"), "default"),
		SidecarImage:      os.Getenv("SANDBOX_SIDECAR_IMAGE"),
		TemporalAddress:   cmp.Or(os.Getenv("SANDBOX_TEMPORAL_ADDRESS"), cfg.TemporalAddress),
		TemporalNamespace: cfg.TemporalNamespace,
	}
	if pods.SidecarImage == "" {
		return Workflows{}, errors.New("SANDBOX_SIDECAR_IMAGE is required")
	}
	types, err := parseTypes(cmp.Or(os.Getenv("SANDBOX_TYPES"), defaultType))
	if err != nil {
		return Workflows{}, err
	}
	return Workflows{pods: pods, types: types}, nil
}

// A name is a built-in, or the image SANDBOX_TYPE_<NAME>_IMAGE names on
// SANDBOX_TYPE_<NAME>_CHART, sandbox by default, beside
// SANDBOX_TYPE_<NAME>_SIDECAR_IMAGE, SANDBOX_SIDECAR_IMAGE by default, serving
// the comma-separated SANDBOX_TYPE_<NAME>_TOOLSETS, command and filesystem by
// default.
func parseTypes(list string) (map[string]sandboxType, error) {
	types := map[string]sandboxType{}
	for _, name := range split(list) {
		typ, ok := builtinTypes[name]
		if !ok {
			key := "SANDBOX_TYPE_" + strings.ToUpper(name)
			typ = sandboxType{chart: cmp.Or(os.Getenv(key+"_CHART"), defaultChart), image: os.Getenv(key + "_IMAGE"), sidecarImage: os.Getenv(key + "_SIDECAR_IMAGE"), toolsets: defaultToolsets}
			if toolsets := os.Getenv(key + "_TOOLSETS"); toolsets != "" {
				typ.toolsets = split(toolsets)
			}
			if typ.image == "" {
				return nil, fmt.Errorf("SANDBOX_TYPES: %q is not built in and %s_IMAGE is unset", name, key)
			}
			if _, ok := chartSpecs[typ.chart]; !ok {
				return nil, fmt.Errorf("%s_CHART: %q is not a chart this worker renders", key, typ.chart)
			}
		}
		types[name] = typ
	}
	return types, nil
}

func split(list string) []string {
	names := strings.Split(list, ",")
	for i := range names {
		names[i] = strings.TrimSpace(names[i])
	}
	return names
}

func RegisterWorkflows(w worker.Worker, workflows Workflows) {
	pb.RegisterSandboxesWorkflows(w, workflows)
}

func RegisterActivities(w worker.Worker, activities *Activities) {
	pb.RegisterCommandsActivities(w, activities)
	pb.RegisterReadActivity(w, activities.Read)
	pb.RegisterListActivity(w, activities.List)
	pb.RegisterSearchActivity(w, activities.Search)
	pb.RegisterWriteActivity(w, activities.Write)
	pb.RegisterEditActivity(w, activities.Edit)
}
