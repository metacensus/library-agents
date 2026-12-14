package operant

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// registry drops what is registered on it.
type registry struct{ worker.Worker }

func (registry) RegisterActivityWithOptions(any, activity.RegisterOptions) {}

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

	var models agentv1.AgentsActivities
	fxtest.New(t,
		fx.Supply(fx.Annotate(registry{}, fx.As(new(worker.Worker)))),
		Module,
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
