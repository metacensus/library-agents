// Package configtest builds a Config for a test from the variables it sets.
package configtest

import (
	"testing"

	"github.com/metacensus/library-agents/lib/workers/config"
)

// New reads vars over the variables every worker requires, which vars may override.
func New(t testing.TB, vars map[string]string) *config.Config {
	t.Helper()
	env := map[string]string{
		"TEMPORAL_ADDRESS":     "temporal:7233",
		"TEMPORAL_NAMESPACE":   "tns",
		"TEMPORAL_TASK_QUEUE":  "queue",
		"HEALTH_CHECK_ADDRESS": "127.0.0.1:0",
	}
	for k, v := range vars {
		env[k] = v
	}
	c, err := config.New(func(k string) string { return env[k] })
	if err != nil {
		t.Fatal(err)
	}
	return c
}
