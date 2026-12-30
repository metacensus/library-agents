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
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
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
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
	"github.com/metacensus/library-agents/lib/workers"

	"github.com/metacensus/library-agents/lib/workers/config"
	"github.com/metacensus/library-agents/lib/workers/config/configtest"
	"github.com/metacensus/library-agents/lib/workers/infra"
	"github.com/metacensus/library-agents/lib/workers/operant"
	"github.com/metacensus/library-agents/lib/workers/sandboxes"
)

const (
	// build.yml reads this line with sed and pulls it ahead of the test, so it stays one line.
	temporalImage = "temporalio/temporal:1.5.1@sha256:597a5dbbcc6e7716b326dde4a51622d5ea0879eb0cf06ff8a94381361d0a987d"
	namespace     = "default"
	// MinIO publishes no images of its own; this is its maintained fork. build.yml reads this line too.
	objectStoreImage = "pgsty/silo:RELEASE.2026-11-12T00-00-00Z@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329"
	// Dev-only test values of a container that lasts the test run.
	objectStoreUser, objectStorePassword = "minioadmin", "minioadmin"
)

// objectStoreBuckets are created before any test starts.
var objectStoreBuckets = []string{"transcripts", "data"}

const sandboxNamespace = "default"

var (
	server  client.Client
	address string
	node    *k3s.K3sContainer
	model   = &stub{key: rand.Text(), scripts: map[string][]Reply{}, calls: map[string]*agentv1.CallModelInput{}}

	temporalPod string
	objects     ObjectStore

	whyNoKataFC string
)

type App struct {
	// Operants registers the app's Operants, required. MODEL_PROVIDERS is
	// scripted, so each Operant's Def.Provider is scripted too.
	Operants func(worker.WorkflowRegistry, *config.Config)
	// Activities registers the app's activities on the worker its Operants
	// run on; nil registers none.
	Activities func(worker.ActivityRegistry)
	// Types starts what the app's sandbox types need beside the cluster, and
	// returns them.
	Types func(context.Context, Env) ([]Type, error)
}

// Env is the cluster, its network up and its workers not yet started. An app
// keeps the one App.Types receives, to call OnNode from its tests.
type Env struct {
	// Cluster is the node sandbox pods run on, which holds kubectl.
	Cluster *k3s.K3sContainer
	// Namespace is the one sandbox pods run in.
	Namespace string
	// Dir lasts until the tests end.
	Dir string
}

// Type is a sandbox type beyond the built-ins; an empty Chart is sandbox, an
// empty SidecarImage the built-ins' sidecar image, and no Toolsets theirs.
type Type struct {
	Name, Chart, Image, SidecarImage string
	Toolsets                         []string
}

func Main(m *testing.M, app App) {
	code, err := runTests(m, app)
	if err != nil {
		fmt.Fprintln(os.Stderr, "set up:", err)
	}
	os.Exit(code)
}

func runTests(m *testing.M, app App) (code int, err error) {
	if app.Operants == nil {
		return 1, errors.New("App.Operants is required")
	}
	if v := os.Getenv("E2E_WAIT_LIMIT"); v != "" {
		limit, err := time.ParseDuration(v)
		if err != nil || limit <= 0 {
			return 1, fmt.Errorf("E2E_WAIT_LIMIT %q is not a positive Go duration such as 2m", v)
		}
		WaitLimit = limit
	}
	sidecarImage, nodeImage := os.Getenv("SIDECAR_IMAGE"), os.Getenv("NODE_IMAGE")
	if sidecarImage == "" || nodeImage == "" {
		return 1, errors.New("SIDECAR_IMAGE or NODE_IMAGE is unset; make test-integration builds and sets each")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Temporal, the object store and the cluster start side by side, each in
	// its own goroutine; the first failure cancels the others' starts and the
	// first error is returned. Every
	// container Run returned, a typed nil included, is stopped on return.
	var (
		temporal *testcontainers.DockerContainer
		store    *testcontainers.DockerContainer
		cluster  *k3s.K3sContainer
	)
	defer func() { stop(temporal, &code) }()
	defer func() { stop(store, &code) }()
	defer func() { stop(cluster, &code) }()
	var kata []testcontainers.ContainerCustomizer
	kata, whyNoKataFC = kataFC()
	wiring := append([]testcontainers.ContainerCustomizer{kubeletConfig()}, kata...)

	startCtx, abort := context.WithCancel(ctx)
	defer abort()
	var (
		wg    sync.WaitGroup
		first sync.Once
		fail  error
	)
	start := func(run func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := run(); err != nil {
				first.Do(func() { fail = err })
				abort()
			}
		}()
	}
	start(func() (err error) {
		temporal, err = testcontainers.Run(startCtx, temporalImage,
			testcontainers.WithCmd("server", "start-dev", "--ip", "0.0.0.0", "--namespace", namespace),
			testcontainers.WithExposedPorts("7233/tcp"),
			testcontainers.WithWaitStrategy(wait.ForExec([]string{"temporal", "operator", "cluster", "health", "--address", "localhost:7233"})),
		)
		return err
	})
	start(func() (err error) {
		store, err = testcontainers.Run(startCtx, objectStoreImage,
			testcontainers.WithCmd("silo", "server", "/data"),
			testcontainers.WithEnv(map[string]string{"MINIO_ROOT_USER": objectStoreUser, "MINIO_ROOT_PASSWORD": objectStorePassword}),
			testcontainers.WithExposedPorts("9000/tcp"),
			testcontainers.WithWaitStrategy(wait.ForHTTP("/minio/health/ready").WithPort("9000/tcp")),
		)
		if err != nil {
			return err
		}
		endpoint, err := store.PortEndpoint(startCtx, "9000/tcp", "http")
		if err != nil {
			return err
		}
		objects = ObjectStore{Endpoint: endpoint, AccessKeyID: objectStoreUser, SecretAccessKey: objectStorePassword, Buckets: objectStoreBuckets, container: store}
		if _, err := objects.MC(startCtx, "alias", "set", "local", "http://localhost:9000", objectStoreUser, objectStorePassword); err != nil {
			return err
		}
		_, err = objects.MC(startCtx, append([]string{"mb", "--ignore-existing"}, prefixed("local/", objectStoreBuckets)...)...)
		return err
	})
	start(func() (err error) {
		cluster, err = k3s.Run(startCtx, nodeImage, wiring...)
		return err
	})
	wg.Wait()
	if fail != nil {
		return 1, fail
	}

	address, err = temporal.PortEndpoint(ctx, "7233/tcp", "")
	if err != nil {
		return 1, err
	}
	// Pods leave the cluster's container by its address, so they reach
	// Temporal at its own rather than at the port published to this host.
	temporalPod, err = temporal.ContainerIP(ctx)
	if err != nil {
		return 1, err
	}
	// Pods reach the store at its own address too.
	storeIP, err := store.ContainerIP(ctx)
	if err != nil {
		return 1, err
	}
	objects.PodEndpoint = "http://" + storeIP + ":9000"
	kubeconfig, err := cluster.GetKubeConfig(ctx)
	if err != nil {
		return 1, err
	}
	dir, err := os.MkdirTemp("", "e2e")
	if err != nil {
		return 1, err
	}
	defer func() { _ = os.RemoveAll(dir) }() //nolint:errcheck // a scratch directory left behind is the temp dir's to clear
	kubeconfigPath := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(kubeconfigPath, kubeconfig, 0o600); err != nil {
		return 1, err
	}

	var appTypes []Type
	if app.Types != nil {
		if appTypes, err = app.Types(ctx, Env{Cluster: cluster, Namespace: sandboxNamespace, Dir: dir}); err != nil {
			return 1, err
		}
	}
	images, types := []string{sidecarImage, sandbox.BaseImage}, []string{"container"}
	for _, typ := range appTypes {
		if typ.Image == "" {
			return 1, fmt.Errorf("sandbox type %q has no image", typ.Name)
		}
		key := "SANDBOX_TYPE_" + strings.ToUpper(strings.ReplaceAll(typ.Name, "-", "_"))
		if err := errors.Join(os.Setenv(key+"_IMAGE", typ.Image), os.Setenv(key+"_CHART", typ.Chart), os.Setenv(key+"_SIDECAR_IMAGE", typ.SidecarImage), os.Setenv(key+"_TOOLSETS", strings.Join(typ.Toolsets, ","))); err != nil {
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
		"SANDBOX_STORE_ADDRESS":            storeIP + ":9000",
		"SANDBOX_TEMPORAL_ADDRESS":         temporalPod + ":7233",
		"SANDBOX_TEMPORAL_PEER":            temporalPod,
		"SANDBOX_TYPES":                    strings.Join(types, ","),
		"TRANSCRIPT_ENDPOINT":              objects.Endpoint,
		"TRANSCRIPT_BUCKET":                "transcripts",
		"AWS_ACCESS_KEY_ID":                objects.AccessKeyID,
		"AWS_SECRET_ACCESS_KEY":            objects.SecretAccessKey,
	} {
		if err := os.Setenv(key, value); err != nil {
			return 1, err
		}
	}
	for queue, module := range map[string]fx.Option{
		"operant":   operantModule(model, app.registers(types)...),
		"sandboxes": sandboxes.Module,
		"infra":     infra.Module,
	} {
		running, err := startWorker(ctx, queue, module)
		if err != nil {
			return 1, err
		}
		defer func() { _ = running.Stop(context.Background()) }() //nolint:errcheck // the run is over; a worker that stops uncleanly ends with the process
	}

	c, err := client.Dial(client.Options{HostPort: address, Namespace: namespace, DataConverter: codec.Converter()})
	if err != nil {
		return 1, err
	}
	defer c.Close()
	server, node = c, cluster
	return m.Run(), nil
}

func prefixed(prefix string, names []string) []string {
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = prefix + name
	}
	return out
}

// registers is what the operant worker runs to register the built-in
// Operants for types, and the app's Operants and activities.
func (app App) registers(types []string) []any {
	registers := []any{registerOperants(types), app.Operants}
	if app.Activities != nil {
		registers = append(registers, app.Activities)
	}
	return registers
}

// operantModule is the operant worker serving provider p, with what register
// registers on it.
func operantModule(p agent.Provider, register ...any) fx.Option {
	return fx.Options(operant.Module, fx.Supply(fx.Annotate(p, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))), fx.Invoke(register...))
}

// startMu holds the process environment still while a worker reads it as it starts.
var startMu sync.Mutex

func startWorker(ctx context.Context, queue string, module fx.Option) (*fx.App, error) {
	return startWorkerWith(ctx, queue, module, nil)
}

// startWorkerWith starts the worker on queue with env, and the suite's Temporal,
// set in the process environment for as long as it takes to start, which is
// when a worker reads it.
func startWorkerWith(ctx context.Context, queue string, module fx.Option, env map[string]string) (*fx.App, error) {
	startMu.Lock()
	defer startMu.Unlock()
	env = maps.Clone(env)
	if env == nil {
		env = map[string]string{}
	}
	maps.Copy(env, configtest.Required())
	maps.Copy(env, map[string]string{"TEMPORAL_ADDRESS": address, "TEMPORAL_NAMESPACE": namespace, "TEMPORAL_TASK_QUEUE": queue})
	for key, value := range env {
		if before, had := os.LookupEnv(key); had {
			defer os.Setenv(key, before) //nolint:errcheck // the key was set a moment ago
		} else {
			defer os.Unsetenv(key) //nolint:errcheck // the key was set a moment ago
		}
		if err := os.Setenv(key, value); err != nil {
			return nil, err
		}
	}
	running := fx.New(workers.Module, module, fx.NopLogger)
	return running, running.Start(ctx)
}

// The kubelet evicts pods once nodefs or imagefs has under 10% or 15% free. A CI
// runner's disk is about 70% used before any image loads, so the defaults evict
// the cluster's pods. Setting eviction-hard replaces the kubelet's whole default
// set, so the other defaults are restated; only the disk-space floors drop to 1%,
// which keeps eviction for a disk that is truly full.
func kubeletConfig() testcontainers.ContainerCustomizer {
	return testcontainers.WithFiles(testcontainers.ContainerFile{
		Reader:            strings.NewReader("kubelet-arg:\n  - eviction-hard=memory.available<100Mi,nodefs.available<1%,nodefs.inodesFree<5%,imagefs.available<1%,imagefs.inodesFree<5%\n"),
		ContainerFilePath: "/etc/rancher/k3s/config.yaml",
		FileMode:          0o644,
	})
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
	_ = testcontainers.TerminateContainer(c) //nolint:errcheck // a container left running is reaped with the test session
}

func printLogs(c testcontainers.Container) {
	logs, err := c.Logs(context.Background())
	if err != nil {
		return
	}
	defer func() { _ = logs.Close() }() //nolint:errcheck // the logs are read or abandoned; nothing they hold is lost
	out, _ := io.ReadAll(logs)          //nolint:errcheck,forbidigo // the logs print as far as they read, and the last 16 KiB of them
	fmt.Fprintf(os.Stderr, "%s logs, last 16 KiB:\n%s\n", c.GetContainerID(), out[max(0, len(out)-16*1024):])
}
