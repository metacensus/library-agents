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
	"github.com/metacensus/library-agents/lib/workers/config"
)

var env harness.Env

func TestMain(m *testing.M) {
	harness.Main(m, harness.App{
		Operants: func(w worker.WorkflowRegistry, cfg *config.Config) {
			operant.Register(w, cfg, afterOperant())
			operant.Register(w, cfg, canariedOperant())
			operant.Register(w, cfg, reviewOperant("review", false))
			operant.Register(w, cfg, reviewOperant("review-judge", true))
			operant.Register(w, cfg, subsLead())
			operant.Register(w, cfg, subsWorker())
			operant.Register(w, cfg, grantedOperant("granted", "papers-read"))
			operant.Register(w, cfg, grantedOperant("granted-outside", "unlisted"))
			operant.Register(w, cfg, closingOperant())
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
