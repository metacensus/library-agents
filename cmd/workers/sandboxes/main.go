package main

import (
	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/workers"
	"github.com/metacensus/library-agents/lib/workers/sandboxes"
)

func main() {
	fx.New(workers.Module, sandboxes.Module).Run()
}
