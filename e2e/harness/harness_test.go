//go:build integration

package harness

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"
	"go.uber.org/fx/fxtest"

	"github.com/metacensus/library-agents/lib/workers/config"
)

func TestRunTests_RefusesAnAppWithoutOperants(t *testing.T) {
	code, err := runTests(nil, App{})
	if code != 1 || err == nil || err.Error() != "App.Operants is required" {
		t.Errorf("got %d, %v; want 1, App.Operants is required", code, err)
	}
}

func TestRunTests_RefusesAnUnparsableWaitLimit(t *testing.T) {
	for _, v := range []string{"soon", "0s", "-1m"} {
		t.Setenv("E2E_WAIT_LIMIT", v)
		code, err := runTests(nil, App{Operants: func(worker.WorkflowRegistry, *config.Config) {}})
		if code != 1 || err == nil || !strings.Contains(err.Error(), "E2E_WAIT_LIMIT") {
			t.Errorf("E2E_WAIT_LIMIT=%q: got %d, %v; want 1 and an error naming it", v, code, err)
		}
	}
}

func TestScenario_OperantWorkerSaysItExited(t *testing.T) {
	running, _ := (&Scenario{t: t}).OperantWorker("false")
	select {
	case <-running.Done():
	case <-time.After(10 * time.Second):
	}
	if cause := context.Cause(running); cause == nil || cause.Error() != "the worker exited: exit status 1" {
		t.Errorf("a worker that exited 1 ended its context with %v", cause)
	}
}

// registry records the names of the activities registered on it.
type registry struct {
	worker.Worker
	names []string
}

func (r *registry) RegisterActivityWithOptions(_ any, options activity.RegisterOptions) {
	r.names = append(r.names, options.Name)
}

func TestApp_RegistersItsActivitiesOnTheOperantWorker(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte(model.key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"TEMPORAL_ADDRESS": "temporal:7233", "TEMPORAL_NAMESPACE": "default", "TEMPORAL_TASK_QUEUE": "operant", "HEALTH_CHECK_ADDRESS": "127.0.0.1:0"} {
		t.Setenv(name, value)
	}
	t.Setenv("MODEL_PROVIDERS", model.Name())
	t.Setenv("MODEL_PROVIDER_SCRIPTED_KEY_FILE", keyFile)
	// An empty bucket, which the worker lists at start.
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>transcripts</Name><IsTruncated>false</IsTruncated></ListBucketResult>`) //nolint:errcheck // the client reads what arrives
	}))
	defer bucket.Close()
	for key, value := range map[string]string{
		"TRANSCRIPT_ENDPOINT": bucket.URL, "TRANSCRIPT_BUCKET": "transcripts", "TRANSCRIPT_REGION": "us-east-1",
		"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
	} {
		t.Setenv(key, value)
	}
	app := App{
		Operants: func(worker.WorkflowRegistry, *config.Config) {},
		Activities: func(r worker.ActivityRegistry) {
			r.RegisterActivityWithOptions(func(context.Context) error { return nil }, activity.RegisterOptions{Name: "Lookup"})
		},
	}

	w := &registry{}
	fxtest.New(t,
		fx.Supply(fx.Annotate(w, fx.As(new(worker.Worker)), fx.As(new(worker.ActivityRegistry)), fx.As(new(worker.WorkflowRegistry)))),
		operantModule(model, app.registers(nil)...),
		fx.Provide(config.FromEnv),
	).RequireStart().RequireStop()

	if !slices.Contains(w.names, "Lookup") {
		t.Errorf("the operant worker registered activities %q, want Lookup among them", w.names)
	}
}
