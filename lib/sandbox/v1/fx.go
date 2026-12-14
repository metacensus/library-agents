package sandbox

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"
	"k8s.io/apimachinery/pkg/util/validation"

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
		Namespace:             cmp.Or(os.Getenv("SANDBOX_NAMESPACE"), "default"),
		SidecarImage:          os.Getenv("SANDBOX_SIDECAR_IMAGE"),
		TemporalAddress:       cmp.Or(os.Getenv("SANDBOX_TEMPORAL_ADDRESS"), cfg.TemporalAddress),
		TemporalNamespace:     cfg.TemporalNamespace,
		TemporalTLSSecret:     os.Getenv("SANDBOX_TEMPORAL_TLS_SECRET"),
		TemporalTLSServerName: os.Getenv("SANDBOX_TEMPORAL_TLS_SERVER_NAME"),
	}
	if pods.SidecarImage == "" {
		return Workflows{}, errors.New("SANDBOX_SIDECAR_IMAGE is required")
	}
	if pods.TemporalTLSServerName != "" && pods.TemporalTLSSecret == "" {
		return Workflows{}, errors.New("SANDBOX_TEMPORAL_TLS_SERVER_NAME needs SANDBOX_TEMPORAL_TLS_SECRET")
	}
	var err error
	if pods.Labels, err = parseLabels(os.Getenv("SANDBOX_POD_LABELS")); err != nil {
		return Workflows{}, err
	}
	types, err := parseTypes(cmp.Or(os.Getenv("SANDBOX_TYPES"), defaultType))
	if err != nil {
		return Workflows{}, err
	}
	return Workflows{pods: pods, types: types}, nil
}

// A name is a built-in, or the image SANDBOX_TYPE_<NAME>_IMAGE names on
// SANDBOX_TYPE_<NAME>_CHART, sandbox by default, beside
// SANDBOX_TYPE_<NAME>_SIDECAR_IMAGE, SANDBOX_SIDECAR_IMAGE by default.
func parseTypes(list string) (map[string]sandboxType, error) {
	types := map[string]sandboxType{}
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		typ, ok := builtinTypes[name]
		if !ok {
			key := "SANDBOX_TYPE_" + strings.ToUpper(name)
			typ = sandboxType{chart: cmp.Or(os.Getenv(key+"_CHART"), defaultChart), image: os.Getenv(key + "_IMAGE"), sidecarImage: os.Getenv(key + "_SIDECAR_IMAGE")}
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

// ownLabels prefix the keys the charts set themselves.
var ownLabels = []string{"app.kubernetes.io/", "agents.metacensus.org/"}

// parseLabels reads comma-separated key=value pairs, refusing a key the charts
// set and any pair Kubernetes would.
func parseLabels(list string) (map[string]string, error) {
	if strings.TrimSpace(list) == "" {
		return nil, nil
	}
	labels := map[string]string{}
	for _, pair := range strings.Split(list, ",") {
		key, value, ok := strings.Cut(strings.TrimSpace(pair), "=")
		invalid := slices.Concat(validation.IsQualifiedName(key), validation.IsValidLabelValue(value))
		_, repeated := labels[key]
		switch {
		case !ok || len(invalid) > 0:
			return nil, fmt.Errorf("SANDBOX_POD_LABELS: %q is not a key=value label: %s", pair, strings.Join(invalid, "; "))
		case slices.ContainsFunc(ownLabels, func(prefix string) bool { return strings.HasPrefix(key, prefix) }):
			return nil, fmt.Errorf("SANDBOX_POD_LABELS: %q is a key the charts set", key)
		case repeated:
			return nil, fmt.Errorf("SANDBOX_POD_LABELS: %q is given twice", key)
		}
		labels[key] = value
	}
	return labels, nil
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
