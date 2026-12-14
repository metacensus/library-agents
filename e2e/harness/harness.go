//go:build integration

// Package harness runs Operants through every worker against Temporal and a
// cluster in containers, with a scripted model served as a provider.
package harness

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/k3s"
	"github.com/testcontainers/testcontainers-go/wait"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/workers"
	"github.com/metacensus/library-agents/lib/workers/config"
	"github.com/metacensus/library-agents/lib/workers/infra"
	"github.com/metacensus/library-agents/lib/workers/operant"
	"github.com/metacensus/library-agents/lib/workers/sandboxes"
)

const (
	// Must match what CI pulls ahead of the test.
	temporalImage      = "temporalio/temporal:1.5.1"
	proxyImage         = "nginx:1.30.9-alpine"
	namespace          = "default"
	mutualTLSNamespace = "mtls"
)

const sandboxNamespace = "default"

var (
	server client.Client
	node   *k3s.K3sContainer
	model  = &stub{key: rand.Text(), scripts: map[string][]Reply{}, contexts: map[string]*agentv1.Context{}}

	mutualTLS client.Client

	temporalPod string

	whyNoKataFC string
)

type App struct {
	Operants func(worker.WorkflowRegistry) // required
	// Types starts what the app's sandbox types need beside the cluster, and
	// returns them.
	Types func(context.Context, Env) ([]Type, error)
}

// Env is the cluster, its network up and its workers not yet started.
type Env struct {
	// Cluster is the node sandbox pods run on, which holds kubectl.
	Cluster *k3s.K3sContainer
	// Namespace is the one sandbox pods run in.
	Namespace string
	// Dir lasts until the tests end.
	Dir string
}

// Type is a sandbox type beyond the built-ins; an empty Chart is sandbox, and
// an empty SidecarImage the built-ins' sidecar image.
type Type struct {
	Name, Chart, Image, SidecarImage string
}

func Main(m *testing.M, app App) {
	code, err := runTests(m, app)
	if err != nil {
		fmt.Fprintln(os.Stderr, "set up:", err)
	}
	os.Exit(code)
}

func runTests(m *testing.M, app App) (code int, err error) {
	sidecarImage, sandboxImage, nodeImage := os.Getenv("SIDECAR_IMAGE"), os.Getenv("SANDBOX_IMAGE"), os.Getenv("NODE_IMAGE")
	if sidecarImage == "" || sandboxImage == "" || nodeImage == "" {
		return 1, errors.New("SIDECAR_IMAGE, SANDBOX_IMAGE or NODE_IMAGE is unset; make test-integration builds and sets each")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	temporal, err := testcontainers.Run(ctx, temporalImage,
		testcontainers.WithCmd("server", "start-dev", "--ip", "0.0.0.0", "--namespace", namespace, "--namespace", mutualTLSNamespace),
		testcontainers.WithExposedPorts("7233/tcp"),
		testcontainers.WithWaitStrategy(wait.ForExec([]string{"temporal", "operator", "cluster", "health", "--address", "localhost:7233"})),
	)
	defer stop(temporal, &code)
	if err != nil {
		return 1, err
	}
	var wiring []testcontainers.ContainerCustomizer
	wiring, whyNoKataFC = kataFC()
	cluster, err := k3s.Run(ctx, nodeImage, wiring...)
	defer stop(cluster, &code)
	if err != nil {
		return 1, err
	}

	address, err := temporal.PortEndpoint(ctx, "7233/tcp", "")
	if err != nil {
		return 1, err
	}
	// Pods leave the cluster's container by its address, so they reach
	// Temporal at its own rather than at the port published to this host.
	temporalPod, err = temporal.ContainerIP(ctx)
	if err != nil {
		return 1, err
	}
	kubeconfig, err := cluster.GetKubeConfig(ctx)
	if err != nil {
		return 1, err
	}
	dir, err := os.MkdirTemp("", "e2e")
	if err != nil {
		return 1, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	kubeconfigPath := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(kubeconfigPath, kubeconfig, 0o600); err != nil {
		return 1, err
	}
	certs, err := newCredentials(dir)
	if err != nil {
		return 1, err
	}
	proxy, err := testcontainers.Run(ctx, proxyImage,
		testcontainers.WithFiles(certs.proxyFiles(temporalPod)...),
		testcontainers.WithExposedPorts("7233/tcp"),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("7233/tcp")),
	)
	defer stop(proxy, &code)
	if err != nil {
		return 1, err
	}
	proxyAddress, err := proxy.PortEndpoint(ctx, "7233/tcp", "")
	if err != nil {
		return 1, err
	}
	proxyPod, err := proxy.ContainerIP(ctx)
	if err != nil {
		return 1, err
	}
	if err := certs.createSecret(ctx, cluster); err != nil {
		return 1, err
	}

	var appTypes []Type
	if app.Types != nil {
		if appTypes, err = app.Types(ctx, Env{Cluster: cluster, Namespace: sandboxNamespace, Dir: dir}); err != nil {
			return 1, err
		}
	}
	images, types := []string{sidecarImage, sandboxImage}, []string{"container"}
	for _, typ := range appTypes {
		if typ.Image == "" {
			return 1, fmt.Errorf("sandbox type %q has no image", typ.Name)
		}
		key := "SANDBOX_TYPE_" + strings.ToUpper(typ.Name)
		if err := errors.Join(os.Setenv(key+"_IMAGE", typ.Image), os.Setenv(key+"_CHART", typ.Chart), os.Setenv(key+"_SIDECAR_IMAGE", typ.SidecarImage)); err != nil {
			return 1, err
		}
		images, types = append(images, typ.Image), append(types, typ.Name)
		if typ.SidecarImage != "" {
			images = append(images, typ.SidecarImage)
		}
	}
	if err := cluster.LoadImages(ctx, images...); err != nil {
		return 1, err
	}
	modelKeyFile := filepath.Join(dir, "model-key")
	if err := os.WriteFile(modelKeyFile, []byte(model.key+"\n"), 0o600); err != nil {
		return 1, err
	}
	if whyNoKataFC == "" {
		types = append(types, "microvm")
	}
	for key, value := range map[string]string{
		"KUBECONFIG":                       kubeconfigPath,
		"MODEL_PROVIDERS":                  model.Name(),
		"MODEL_PROVIDER_SCRIPTED_KEY_FILE": modelKeyFile,
		"SANDBOX_NAMESPACE":                sandboxNamespace,
		"SANDBOX_SIDECAR_IMAGE":            sidecarImage,
		"SANDBOX_TYPES":                    strings.Join(types, ","),
	} {
		if err := os.Setenv(key, value); err != nil {
			return 1, err
		}
	}
	// A sandboxes worker reads SANDBOX_* as it starts.
	var clients []client.Client
	for _, mode := range []struct {
		address, namespace string
		tls                *config.TLS
		env                map[string]string
	}{
		{address: address, namespace: namespace, env: map[string]string{
			"SANDBOX_TEMPORAL_ADDRESS":         temporalPod + ":7233",
			"SANDBOX_TEMPORAL_TLS_SECRET":      "",
			"SANDBOX_TEMPORAL_TLS_SERVER_NAME": "",
			"SANDBOX_POD_LABELS":               "",
		}},
		{address: proxyAddress, namespace: mutualTLSNamespace, tls: certs.client, env: map[string]string{
			"SANDBOX_TEMPORAL_ADDRESS":         proxyPod + ":7233",
			"SANDBOX_TEMPORAL_TLS_SECRET":      tlsSecret,
			"SANDBOX_TEMPORAL_TLS_SERVER_NAME": tlsServerName,
			"SANDBOX_POD_LABELS":               MutualTLSLabel + "=true",
		}},
	} {
		for key, value := range mode.env {
			if err := os.Setenv(key, value); err != nil {
				return 1, err
			}
		}
		for queue, module := range map[string]fx.Option{
			"operant":   fx.Options(operant.Module, fx.Supply(fx.Annotate(model, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))), fx.Invoke(registerOperants(appTypes), app.Operants)),
			"sandboxes": sandboxes.Module,
			"infra":     infra.Module,
		} {
			running := fx.New(workers.Module, module, fx.NopLogger, fx.Replace(&config.Config{
				TemporalAddress: mode.address, TemporalNamespace: mode.namespace, TaskQueue: queue, HealthAddress: "127.0.0.1:0", TLS: mode.tls,
			}))
			if err := running.Start(ctx); err != nil {
				return 1, err
			}
			defer func() { _ = running.Stop(context.Background()) }()
		}
		c, err := client.Dial(client.Options{HostPort: mode.address, Namespace: mode.namespace, ConnectionOptions: client.ConnectionOptions{TLS: mode.tls.Config()}})
		if err != nil {
			return 1, err
		}
		defer c.Close()
		if _, err := sandboxv1.NewSandboxesClient(c).SandboxOrchestratorAsync(ctx); err != nil {
			return 1, err
		}
		clients = append(clients, c)
	}
	server, mutualTLS, node = clients[0], clients[1], cluster
	return m.Run(), nil
}

func kataFC() (wiring []testcontainers.ContainerCustomizer, whyNot string) {
	if _, err := os.Stat("/dev/kvm"); err != nil {
		return nil, "this host has no /dev/kvm"
	}
	if _, err := os.Stat("/dev/mapper/kata-pool"); err != nil {
		return nil, "this host has no kata-pool; make kata-fc makes one"
	}
	return []testcontainers.ContainerCustomizer{
		testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
			module := req.HostConfigModifier
			req.HostConfigModifier = func(hc *container.HostConfig) {
				module(hc)
				hc.Binds = append(hc.Binds, "/opt/kata:/opt/kata:ro")
			}
			return nil
		}),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: strings.NewReader(kataFCContainerd), ContainerFilePath: "/var/lib/rancher/k3s/agent/etc/containerd/config-v3.toml.tmpl", FileMode: 0o644},
			testcontainers.ContainerFile{Reader: strings.NewReader(kataFCRuntimeClass), ContainerFilePath: "/var/lib/rancher/k3s/server/manifests/kata-fc.yaml", FileMode: 0o644},
		),
	}, ""
}

// Only where kata-pool exists: containerd told of a pool it cannot find fails
// whole, runc pods too.
const kataFCContainerd = `{{ template "base" . }}

[plugins.'io.containerd.snapshotter.v1.devmapper']
  pool_name = 'kata-pool'
  base_image_size = '4096MB'

[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.kata-fc]
  runtime_type = 'io.containerd.kata-fc.v2'
  runtime_path = '/opt/kata/bin/containerd-shim-kata-v2'
  snapshotter = 'devmapper'
  [plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.kata-fc.options]
    ConfigPath = '/opt/kata/share/defaults/kata-containers/configuration-fc.toml'
`

const kataFCRuntimeClass = `apiVersion: node.k8s.io/v1
kind: RuntimeClass
metadata:
  name: kata-fc
handler: kata-fc
`

func stop(c testcontainers.Container, code *int) {
	// Run returns a typed nil when it could not create the container.
	if *code != 0 && !reflect.ValueOf(c).IsNil() {
		printLogs(c)
	}
	_ = testcontainers.TerminateContainer(c)
}

func printLogs(c testcontainers.Container) {
	logs, err := c.Logs(context.Background())
	if err != nil {
		return
	}
	defer func() { _ = logs.Close() }()
	out, _ := io.ReadAll(logs)
	fmt.Fprintf(os.Stderr, "%s logs, last 16 KiB:\n%s\n", c.GetContainerID(), out[max(0, len(out)-16*1024):])
}
