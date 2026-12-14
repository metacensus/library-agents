package main

import (
	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/workers"
	"github.com/metacensus/library-agents/lib/workers/infra"
)

func main() {
	fx.New(workers.Module, infra.Module).Run()
}
