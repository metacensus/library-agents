//go:build integration

package e2e

import (
	"context"
	"errors"
	"os"
	"testing"

	"go.temporal.io/sdk/worker"

	"github.com/metacensus/library-agents/e2e/harness"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

var env harness.Env

func TestMain(m *testing.M) {
	harness.Main(m, harness.App{
		Operants: func(w worker.WorkflowRegistry) {
			operant.Register(w, afterOperant())
			operant.Register(w, canariedOperant())
			operant.Register(w, reviewOperant("review", false))
			operant.Register(w, reviewOperant("review-judge", true))
			operant.Register(w, subsLead())
			operant.Register(w, subsWorker())
			operant.Register(w, grantedOperant("granted", "papers-read"))
			operant.Register(w, grantedOperant("granted-outside", "unlisted"))
			operant.Register(w, closingOperant())
		},
		Types: func(_ context.Context, started harness.Env) ([]harness.Type, error) {
			env = started
			pluginImage := os.Getenv("PLUGIN_IMAGE")
			if pluginImage == "" {
				return nil, errors.New("PLUGIN_IMAGE is unset; make test-integration builds and sets it")
			}
			return []harness.Type{
				{Name: "sealed", Chart: "sealed", Image: sandbox.BaseImage, Toolsets: []string{"command", "filesystem", "data"}},
				{Name: "plugin", Image: sandbox.BaseImage, SidecarImage: pluginImage, Toolsets: []string{"command", "filesystem", "count"}},
			}, nil
		},
	})
}
