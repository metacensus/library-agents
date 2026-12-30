package sandbox

import (
	"errors"

	"github.com/metacensus/library-agents/lib/workers/config"
)

type Activities struct {
	address string
}

// NewActivities reaches execd at EXECD_ADDRESS.
func NewActivities(cfg *config.Config) (*Activities, error) {
	if cfg.ExecdAddress == "" {
		return nil, errors.New("EXECD_ADDRESS is required")
	}
	return &Activities{address: cfg.ExecdAddress}, nil
}
