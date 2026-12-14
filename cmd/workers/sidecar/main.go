package main

import (
	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/workers"
	"github.com/metacensus/library-agents/lib/workers/sidecar"
)

func main() {
	fx.New(workers.Module, sidecar.Module).Run()
}
