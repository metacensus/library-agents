// Package config reads a worker's environment once, at startup, through
// library-api's kit/env: the one place in lib/ that touches os.Getenv.
package config

import (
	"cmp"
	"errors"
	"os"
	"strings"

	"github.com/metacensus/library-api/go/kit/env"
)

// DefaultSandboxType is the sandbox type a worker serves where SANDBOX_TYPES is unset.
const DefaultSandboxType = "container"

// Config is what every worker reads from its environment. Temporal, the task
// queue and the health address are required of every worker; each worker's
// module checks the sections it serves.
type Config struct {
	Temporal      env.Temporal
	TaskQueue     string
	HealthAddress string
	// ExecdAddress is EXECD_ADDRESS, where the sidecar reaches execd.
	ExecdAddress string
	// KubeconfigPath is KUBECONFIG; empty means in-cluster credentials.
	KubeconfigPath string
	Sandbox        Sandbox
	Model          Model
	Transcript     Transcript
}

// Sandbox is the SANDBOX_* variables of the sandboxes worker.
type Sandbox struct {
	Namespace       string
	SidecarImage    string
	TemporalAddress string
	StoreAddress    string
	TemporalPeer    string
	Types           []SandboxType
}

// SandboxType is what SANDBOX_TYPE_<NAME>_* holds for one name in SANDBOX_TYPES.
// Key is that prefix, <NAME> being Name upper-cased with "-" as "_".
type SandboxType struct {
	Name, Key                            string
	Chart, Image, SidecarImage, Toolsets string
}

// Model is the MODEL_* variables of the operant worker.
type Model struct {
	// Providers is MODEL_PROVIDERS, each with the key file it names.
	Providers []ModelProvider
	// Config is MODEL_CONFIG, and ConfigFile MODEL_CONFIG_FILE.
	Config, ConfigFile string
}

// ModelProvider is a name in MODEL_PROVIDERS, the variable that names its key file, and the
// variable that caps its calls in flight, empty where unset.
type ModelProvider struct {
	Name, KeyVar, KeyFile, ConcurrencyVar, Concurrency string
}

// Transcript is the TRANSCRIPT_* variables of the operant worker, which writes the transcripts.
type Transcript struct {
	Endpoint, Bucket, Region string
}

// Err refuses a worker with no store to write to.
func (t Transcript) Err() error {
	if t.Endpoint == "" || t.Bucket == "" {
		return errors.New("TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required")
	}
	return nil
}

// TranscriptFromEnv reads the transcript section alone, for a command that
// reaches the store without being a worker.
func TranscriptFromEnv() (Transcript, error) {
	t := readTranscript(env.New(os.Getenv))
	return t, t.Err()
}

func readTranscript(r *env.Reader) Transcript {
	return Transcript{Endpoint: r.Optional("TRANSCRIPT_ENDPOINT"), Bucket: r.Optional("TRANSCRIPT_BUCKET"), Region: r.Optional("TRANSCRIPT_REGION")}
}

// FromEnv reads the process's environment.
func FromEnv() (*Config, error) { return New(os.Getenv) }

// New reads getenv, and names each of Temporal's variables, the task queue and
// the health address it lacks at once.
func New(getenv func(string) string) (*Config, error) {
	r := env.New(getenv)
	c := &Config{
		Temporal:       r.Temporal(),
		TaskQueue:      r.Required("TEMPORAL_TASK_QUEUE"),
		HealthAddress:  r.HealthCheckAddress(),
		ExecdAddress:   r.Optional("EXECD_ADDRESS"),
		KubeconfigPath: r.Optional("KUBECONFIG"),
		Sandbox: Sandbox{
			Namespace:       cmp.Or(r.Optional("SANDBOX_NAMESPACE"), "default"),
			SidecarImage:    r.Optional("SANDBOX_SIDECAR_IMAGE"),
			TemporalAddress: r.Optional("SANDBOX_TEMPORAL_ADDRESS"),
			StoreAddress:    r.Optional("SANDBOX_STORE_ADDRESS"),
			TemporalPeer:    r.Optional("SANDBOX_TEMPORAL_PEER"),
		},
		Model:      Model{Config: r.Optional("MODEL_CONFIG"), ConfigFile: r.Optional("MODEL_CONFIG_FILE")},
		Transcript: readTranscript(r),
	}
	types := r.Optional("SANDBOX_TYPES")
	if types == "" {
		types = DefaultSandboxType
	}
	for name := range strings.SplitSeq(types, ",") {
		name = strings.TrimSpace(name)
		key := "SANDBOX_TYPE_" + upper(name)
		c.Sandbox.Types = append(c.Sandbox.Types, SandboxType{
			Name:         name,
			Key:          key,
			Chart:        r.Optional(key + "_CHART"),
			Image:        r.Optional(key + "_IMAGE"),
			SidecarImage: r.Optional(key + "_SIDECAR_IMAGE"),
			Toolsets:     r.Optional(key + "_TOOLSETS"),
		})
	}
	for name := range strings.SplitSeq(r.Optional("MODEL_PROVIDERS"), ",") {
		if name = strings.TrimSpace(name); name != "" {
			keyVar := "MODEL_PROVIDER_" + upper(name) + "_KEY_FILE"
			capVar := "MODEL_PROVIDER_" + upper(name) + "_CONCURRENCY"
			c.Model.Providers = append(c.Model.Providers, ModelProvider{
				Name: name, KeyVar: keyVar, KeyFile: r.Optional(keyVar), ConcurrencyVar: capVar, Concurrency: r.Optional(capVar),
			})
		}
	}
	if err := r.Err(); err != nil {
		return nil, err
	}
	return c, nil
}

func upper(name string) string {
	return strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}
