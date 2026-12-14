//go:build integration

package e2e

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/metacensus/library-agents/e2e/harness"
)

// TestTemporal runs a command through each way the workers and a sidecar
// reach Temporal: in plaintext, and through a proxy requiring mutual TLS.
func TestTemporal(t *testing.T) {
	tests := []struct {
		name      string
		scenario  func(*harness.Scenario) *harness.Scenario
		mutualTLS bool
	}{
		{name: "success - in plaintext", scenario: func(s *harness.Scenario) *harness.Scenario { return s }},
		{name: "success - over mutual TLS", scenario: (*harness.Scenario).MutualTLS, mutualTLS: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := tt.scenario(harness.New(t))
			run := s.Agent(harness.Sh("echo reached"), harness.Done())
			pod := s.Pod(run.SandboxID())
			got, status := harness.Cut(run.ToolOutputs()[0])
			if got != "reached\n" || !strings.HasPrefix(status, "[exited 0 ") {
				t.Errorf("got %q then %q, want %q then an exit 0", got, status, "reached\n")
			}
			i := slices.IndexFunc(pod.Spec.InitContainers, func(c corev1.Container) bool { return c.Name == "sidecar" })
			if i < 0 {
				t.Fatal("the pod has no sidecar")
			}
			tls := slices.ContainsFunc(pod.Spec.InitContainers[i].Env, func(e corev1.EnvVar) bool { return e.Name == "TEMPORAL_TLS_CA_PATH" })
			_, labelled := pod.Labels[harness.MutualTLSLabel]
			if tls != tt.mutualTLS || labelled != tt.mutualTLS {
				t.Errorf("the sidecar names TEMPORAL_TLS_CA_PATH %v and the pod carries %s %v, want both %v", tls, harness.MutualTLSLabel, labelled, tt.mutualTLS)
			}
		})
	}
}
