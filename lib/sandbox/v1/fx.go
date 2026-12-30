package sandbox

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"regexp"
	"strconv"
	"strings"

	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/toolset"
	"github.com/metacensus/library-agents/lib/workers/config"
)

var Module = fx.Module("sandbox",
	fx.Provide(NewActivities, NewWorkflows),
)

// NewWorkflows reads SANDBOX_*. By default a pod reaches Temporal as this
// worker does, which holds wherever the two share a network.
func NewWorkflows(cfg *config.Config) (Workflows, error) {
	pods := Pods{
		Namespace:         PodNamespace(),
		SidecarImage:      os.Getenv("SANDBOX_SIDECAR_IMAGE"),
		TemporalAddress:   cmp.Or(os.Getenv("SANDBOX_TEMPORAL_ADDRESS"), cfg.TemporalAddress),
		TemporalNamespace: cfg.TemporalNamespace,
	}
	if pods.SidecarImage == "" {
		return Workflows{}, errors.New("SANDBOX_SIDECAR_IMAGE is required")
	}
	// The sandbox NetworkPolicy admits Temporal only at this port, so it must parse.
	if _, _, err := hostPort("SANDBOX_TEMPORAL_ADDRESS", pods.TemporalAddress); err != nil {
		return Workflows{}, err
	}
	var err error
	if pods.StoreCIDRs, pods.StorePort, err = parseStore(os.Getenv("SANDBOX_STORE_ADDRESS")); err != nil {
		return Workflows{}, err
	}
	if pods.TemporalPeers, err = parseTemporalPeer(os.Getenv("SANDBOX_TEMPORAL_PEER")); err != nil {
		return Workflows{}, err
	}
	types, err := parseTypes(cmp.Or(os.Getenv("SANDBOX_TYPES"), defaultType))
	if err != nil {
		return Workflows{}, err
	}
	return Workflows{pods: pods, types: types}, nil
}

// parseStore reads host,…:port, each host an IP or a CIDR, as NetworkPolicy
// matches addresses and no names; empty is no store.
func parseStore(address string) ([]string, int, error) {
	if address == "" {
		return nil, 0, nil
	}
	hosts, port, err := hostPort("SANDBOX_STORE_ADDRESS", address)
	if err != nil {
		return nil, 0, err
	}
	var cidrs []string
	for host := range strings.SplitSeq(hosts, ",") {
		cidr, ok := cidrOf(host)
		if !ok {
			return nil, 0, fmt.Errorf("SANDBOX_STORE_ADDRESS: %q is neither an IP nor a CIDR, which is all NetworkPolicy matches", host)
		}
		cidrs = append(cidrs, cidr)
	}
	return cidrs, port, nil
}

// parseTemporalPeer reads where a sealed sidecar reaches Temporal, as the
// NetworkPolicy peers that match it: an IP or a CIDR, or
// <namespace>/<label>=<value>,…, the pods those labels select in that
// namespace; empty is any address.
func parseTemporalPeer(peer string) ([]map[string]any, error) {
	if peer == "" {
		return nil, nil
	}
	if cidr, ok := cidrOf(peer); ok {
		return []map[string]any{{"ipBlock": map[string]any{"cidr": cidr}}}, nil
	}
	invalid := fmt.Errorf("SANDBOX_TEMPORAL_PEER: %q is not an IP, a CIDR or <namespace>/<label>=<value>,…", peer)
	namespace, selector, _ := strings.Cut(peer, "/")
	if !namespaceName.MatchString(namespace) {
		return nil, invalid
	}
	pods := map[string]string{}
	for pair := range strings.SplitSeq(selector, ",") {
		key, value, _ := strings.Cut(pair, "=")
		if !labelKey.MatchString(key) || !typeLabel.MatchString(value) {
			return nil, invalid
		}
		pods[key] = value
	}
	return []map[string]any{{
		"namespaceSelector": map[string]any{"matchLabels": map[string]string{"kubernetes.io/metadata.name": namespace}},
		"podSelector":       map[string]any{"matchLabels": pods},
	}}, nil
}

// cidrOf reads an IP or a CIDR as the masked CIDR a policy's ipBlock takes.
func cidrOf(host string) (string, bool) {
	prefix, err := netip.ParsePrefix(host)
	if err != nil {
		ip, ipErr := netip.ParseAddr(host)
		if ipErr != nil {
			return "", false
		}
		prefix = netip.PrefixFrom(ip, ip.BitLen())
	}
	return prefix.Masked().String(), true
}

// hostPort splits the address variable name holds, its port 1 to 65535.
func hostPort(name, address string) (string, int, error) {
	host, rawPort, err := net.SplitHostPort(address)
	if err != nil {
		return "", 0, fmt.Errorf("%s: %w", name, err)
	}
	port, err := strconv.ParseUint(rawPort, 10, 16)
	if err != nil || port == 0 {
		return "", 0, fmt.Errorf("%s: port %q is not 1 to 65535", name, rawPort)
	}
	return host, int(port), nil
}

// PodNamespace is where sandbox pods run.
func PodNamespace() string {
	return cmp.Or(os.Getenv("SANDBOX_NAMESPACE"), "default")
}

// typeLabel is what a type's name matches: a label value, which every pod of
// the type carries as agents.metacensus.org/sandbox-type.
var typeLabel = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`)

// namespaceName is what a namespace's name matches, and labelKey a label's
// key: a name, with an optional DNS-subdomain prefix.
var (
	namespaceName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	labelKey      = regexp.MustCompile(`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`)
)

// A name is a built-in, or the image SANDBOX_TYPE_<NAME>_IMAGE names on
// SANDBOX_TYPE_<NAME>_CHART, sandbox by default, beside
// SANDBOX_TYPE_<NAME>_SIDECAR_IMAGE, SANDBOX_SIDECAR_IMAGE by default,
// serving the toolsets SANDBOX_TYPE_<NAME>_TOOLSETS lists, defaultToolsets by
// default. <NAME> is the name upper-cased with "-" as "_", and no two names
// share one.
//
// A type is safe to drop only once the orchestrator has continued as new past
// sandbox-type-spec, and every sandbox it started before then has ended.
func parseTypes(list string) (map[string]sandboxType, error) {
	types := map[string]sandboxType{}
	names := map[string]string{}
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		if !typeLabel.MatchString(name) {
			return nil, fmt.Errorf("SANDBOX_TYPES: %q is not a label value: at most 63 characters of [A-Za-z0-9._-], alphanumeric at each end", name)
		}
		key := "SANDBOX_TYPE_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
		if other, ok := names[key]; ok && other != name {
			return nil, fmt.Errorf("SANDBOX_TYPES: %q and %q both read %s_*", other, name, key)
		}
		names[key] = name
		typ, ok := builtinTypes[name]
		if !ok {
			typ = sandboxType{chart: cmp.Or(os.Getenv(key+"_CHART"), defaultChart), image: os.Getenv(key + "_IMAGE"), sidecarImage: os.Getenv(key + "_SIDECAR_IMAGE")}
			if typ.image == "" {
				return nil, fmt.Errorf("SANDBOX_TYPES: %q is not built in and %s_IMAGE is unset", name, key)
			}
			if _, ok := chartSpecs[typ.chart]; !ok {
				return nil, fmt.Errorf("%s_CHART: %q is not a chart this worker renders", key, typ.chart)
			}
			for set := range strings.SplitSeq(cmp.Or(os.Getenv(key+"_TOOLSETS"), strings.Join(defaultToolsets, ",")), ",") {
				set = strings.TrimSpace(set)
				if err := toolset.CheckName(set); err != nil {
					return nil, fmt.Errorf("%s_TOOLSETS: %w", key, err)
				}
				typ.toolsets = append(typ.toolsets, set)
			}
		}
		types[name] = typ
	}
	return types, nil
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
