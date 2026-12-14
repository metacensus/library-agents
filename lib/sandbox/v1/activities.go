package sandbox

import (
	"errors"
	"os"
)

type Activities struct {
	address string
}

// NewActivities reaches execd at EXECD_ADDRESS.
func NewActivities() (*Activities, error) {
	address := os.Getenv("EXECD_ADDRESS")
	if address == "" {
		return nil, errors.New("EXECD_ADDRESS is required")
	}
	return &Activities{address: address}, nil
}
