package operant

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// registry drops what is registered on it.
type registry struct{ worker.Worker }

func (registry) RegisterActivityWithOptions(any, activity.RegisterOptions) {}

// configured provides the config the worker reads from the test's environment,
// the names every worker requires set beside what the test sets.
func configured(t *testing.T) fx.Option {
	t.Helper()
	for name, value := range map[string]string{"TEMPORAL_ADDRESS": "temporal:7233", "TEMPORAL_NAMESPACE": "default", "TEMPORAL_TASK_QUEUE": "operant", "HEALTH_CHECK_ADDRESS": "127.0.0.1:0"} {
		t.Setenv(name, value)
	}
	return fx.Provide(config.FromEnv)
}

// scripted is an application's provider: it answers with the key it was given.
type scripted struct{}

func (scripted) Name() string { return "scripted" }

func (scripted) CallModel(_ context.Context, key string, _ *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{Role: "assistant", Content: key}}, nil
}

func TestModule_ServesAnApplicationsProvider(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	writeKey := func(key string) {
		if err := os.WriteFile(keyFile, []byte(key+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeKey("first")
	t.Setenv("MODEL_PROVIDERS", "scripted")
	t.Setenv("MODEL_PROVIDER_SCRIPTED_KEY_FILE", keyFile)
	bucket(t, http.StatusOK)

	var models agentv1.AgentsActivities
	fxtest.New(t,
		fx.Supply(fx.Annotate(registry{}, fx.As(new(worker.Worker)))),
		Module,
		configured(t),
		fx.Provide(fx.Annotate(func() scripted { return scripted{} }, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
		fx.Populate(&models),
	).RequireStart().RequireStop()

	for _, want := range []string{"first", "rotated"} {
		writeKey(want)
		out, err := models.CallModel(t.Context(), &agentv1.CallModelInput{Provider: "scripted", Model: "m"})
		if err != nil {
			t.Fatal(err)
		}
		if got := out.GetReply().GetContent(); got != want {
			t.Errorf("the provider was given key %q, want %q", got, want)
		}
	}

	// Built in, anthropic is served only where MODEL_PROVIDERS lists it.
	_, err := models.CallModel(t.Context(), &agentv1.CallModelInput{Model: "m"})
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type() != "ProviderNotServed" || !appErr.NonRetryable() {
		t.Errorf("an unlisted provider failed with %v, want a non-retryable ProviderNotServed", err)
	}
}

// bucket serves an empty bucket at TRANSCRIPT_ENDPOINT, every listing answered
// with status, under credentials from env. It returns the prefix the last
// listing named.
func bucket(t *testing.T, status int) func() string {
	t.Helper()
	var prefix atomic.Value
	prefix.Store("")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		prefix.Store(r.URL.Query().Get("prefix"))
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>transcripts</Name><IsTruncated>false</IsTruncated></ListBucketResult>`) //nolint:errcheck // the client reads what arrives
		}
	}))
	t.Cleanup(s.Close)
	t.Setenv("TRANSCRIPT_ENDPOINT", s.URL)
	t.Setenv("TRANSCRIPT_BUCKET", "transcripts")
	t.Setenv("TRANSCRIPT_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	return func() string { return prefix.Load().(string) }
}

func TestModule_ProbesUnderAPrefixHoldingNoKeys(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODEL_PROVIDERS", "scripted")
	t.Setenv("MODEL_PROVIDER_SCRIPTED_KEY_FILE", keyFile)
	listed := bucket(t, http.StatusOK)

	app := fx.New(
		fx.NopLogger,
		fx.Supply(fx.Annotate(registry{}, fx.As(new(worker.Worker)))),
		Module,
		configured(t),
		fx.Provide(fx.Annotate(func() scripted { return scripted{} }, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
	)
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Stop(context.Background()) }) //nolint:errcheck // the test is over
	if got := listed(); got != probePrefix {
		t.Errorf("the start listed under %q, want %q", got, probePrefix)
	}
}

func TestModule_RefusesToStartOnAStoreItCannotList(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODEL_PROVIDERS", "scripted")
	t.Setenv("MODEL_PROVIDER_SCRIPTED_KEY_FILE", keyFile)
	bucket(t, http.StatusForbidden)

	err := fx.New(
		fx.NopLogger,
		fx.Supply(fx.Annotate(registry{}, fx.As(new(worker.Worker)))),
		Module,
		configured(t),
		fx.Provide(fx.Annotate(func() scripted { return scripted{} }, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
	).Start(t.Context())
	if err == nil || !strings.Contains(err.Error(), "transcript store") {
		t.Errorf("the worker started with %v, want it refused for a store it cannot list", err)
	}
}

func TestModule_RefusesToStartWithoutATranscriptStore(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODEL_PROVIDERS", "scripted")
	t.Setenv("MODEL_PROVIDER_SCRIPTED_KEY_FILE", keyFile)
	t.Setenv("TRANSCRIPT_ENDPOINT", "http://127.0.0.1:9000")
	t.Setenv("TRANSCRIPT_BUCKET", "")

	err := fx.New(
		fx.NopLogger,
		fx.Supply(fx.Annotate(registry{}, fx.As(new(worker.Worker)))),
		Module,
		configured(t),
		fx.Provide(fx.Annotate(func() scripted { return scripted{} }, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
	).Err()
	if err == nil || !strings.Contains(err.Error(), "TRANSCRIPT_BUCKET") {
		t.Errorf("the worker started with %v, want it refused for want of TRANSCRIPT_BUCKET", err)
	}
}

func TestModule_ReadsTheFileModelConfig(t *testing.T) {
	dir := t.TempDir()
	keyFile := filepath.Join(dir, "key")
	configFile := filepath.Join(dir, "models.yaml")
	for file, body := range map[string]string{
		keyFile:    "key\n",
		configFile: "jobs:\n  author:\n    flex: pinned\n    order: [{provider: scripted, model: m}]\n",
	} {
		if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("MODEL_PROVIDERS", "scripted")
	t.Setenv("MODEL_PROVIDER_SCRIPTED_KEY_FILE", keyFile)
	t.Setenv("MODEL_CONFIG", "file")
	t.Setenv("MODEL_CONFIG_FILE", configFile)
	bucket(t, http.StatusOK)

	var models agentv1.AgentsActivities
	fxtest.New(t,
		fx.Supply(fx.Annotate(registry{}, fx.As(new(worker.Worker)))),
		Module,
		configured(t),
		fx.Provide(fx.Annotate(func() scripted { return scripted{} }, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
		fx.Populate(&models),
	).RequireStart().RequireStop()

	choice, err := models.ChooseModel(t.Context(), &agentv1.ChooseModelInput{Operant: "o", Job: "author"})
	if err != nil {
		t.Fatal(err)
	}
	if choice.GetConfig() != "file" || len(choice.GetOrder()) != 1 || choice.GetOrder()[0].GetModel() != "m" || !strings.HasPrefix(choice.GetRevision(), "sha256:") {
		t.Errorf("chose %v", choice)
	}
}

func TestModule_RefusesToStartOnAFileModelConfigWithoutAFile(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODEL_PROVIDERS", "scripted")
	t.Setenv("MODEL_PROVIDER_SCRIPTED_KEY_FILE", keyFile)
	t.Setenv("MODEL_CONFIG", "file")
	t.Setenv("MODEL_CONFIG_FILE", "")
	bucket(t, http.StatusOK)

	err := fx.New(
		fx.NopLogger,
		fx.Supply(fx.Annotate(registry{}, fx.As(new(worker.Worker)))),
		Module,
		configured(t),
		fx.Provide(fx.Annotate(func() scripted { return scripted{} }, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`))),
	).Err()
	if err == nil || !strings.Contains(err.Error(), "MODEL_CONFIG_FILE") {
		t.Errorf("the worker started with %v, want it refused for want of MODEL_CONFIG_FILE", err)
	}
}
