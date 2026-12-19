//go:build integration

package e2e

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

// Each case's Operant offers one Def, and is named for the sandbox type it asks for.
func TestPlugin(t *testing.T) {
	t.Parallel()
	binary := filepath.Join(t.TempDir(), "operant")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-C", "plugin", "-o", binary, "./cmd/operant").CombinedOutput(); err != nil {
		t.Fatalf("building the plugin's operant worker: %v\n%s", err, out)
	}
	s := harness.New(t)
	queue := s.OperantWorker(binary)

	tests := []struct {
		name       string
		operant    string
		want       string
		wantDenied string
	}{
		{name: "success - two calls on a type that serves the toolset share its state", operant: "plugin", want: "2 words, 2 so far\n3 words, 5 so far"},
		{name: "error - a type that does not list the toolset is denied", operant: "container", wantDenied: "toolset not served: words"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), harness.WaitLimit)
			defer cancel()
			run, err := s.Temporal().ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: t.Name(), TaskQueue: queue},
				tt.operant, &agentv1.Task{Scope: "one two\nthree four five"})
			if err != nil {
				t.Fatal(err)
			}
			err = run.Get(ctx, nil)
			if tt.wantDenied != "" {
				var appErr *temporal.ApplicationError
				var denied operant.LeaseDenied
				if !errors.As(err, &appErr) || appErr.Type() != operant.LeaseDeniedType || appErr.Details(&denied) != nil ||
					denied.Cause != sandboxv1.DenyCause_DENY_CAUSE_TOOLSET_NOT_SERVED || !strings.HasSuffix(appErr.Message(), tt.wantDenied) {
					t.Fatalf("the Operant ended with %v, cause %v; want it denied with %q", err, denied.Cause, tt.wantDenied)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			result, err := operant.GetResult[*agentv1.Instructions](ctx, s.Temporal(), run.GetID())
			if err != nil {
				t.Fatal(err)
			}
			if got := result.Output.GetText(); got != tt.want {
				t.Errorf("the calls printed %q, want %q", got, tt.want)
			}
		})
	}
}
