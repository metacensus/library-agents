package workers_test

import (
	"testing"

	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/workers"
	"github.com/metacensus/library-agents/lib/workers/infra"
	"github.com/metacensus/library-agents/lib/workers/operant"
	"github.com/metacensus/library-agents/lib/workers/sandboxes"
	"github.com/metacensus/library-agents/lib/workers/sidecar"
)

// TestModule builds each worker's graph as its cmd/workers main does, without
// running a constructor, so a missing dependency fails here instead of at startup.
func TestModule(t *testing.T) {
	tests := []struct {
		name   string
		worker fx.Option
	}{
		{name: "success - the infra worker's graph resolves", worker: infra.Module},
		{name: "success - the operant worker's graph resolves", worker: operant.Module},
		{name: "success - the sandboxes worker's graph resolves", worker: sandboxes.Module},
		{name: "success - the sidecar worker's graph resolves", worker: sidecar.Module},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := fx.ValidateApp(workers.Module, tt.worker); err != nil {
				t.Fatal(err)
			}
		})
	}
}
