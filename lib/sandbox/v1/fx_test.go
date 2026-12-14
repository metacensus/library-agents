package sandbox

import (
	"maps"
	"reflect"
	"strings"
	"testing"

	"github.com/metacensus/library-agents/lib/workers/config"
)

func TestNewWorkflows(t *testing.T) {
	worker := &config.Config{TemporalAddress: "temporal:7233", TemporalNamespace: "tns"}
	tests := []struct {
		name      string
		env       map[string]string
		wantPods  Pods
		wantTypes map[string]sandboxType
		wantErr   string
	}{
		{
			name:    "error - no sidecar image",
			env:     map[string]string{},
			wantErr: "SANDBOX_SIDECAR_IMAGE",
		},
		{
			name:    "error - a type neither built in nor given an image",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "vm"},
			wantErr: "SANDBOX_TYPE_VM_IMAGE",
		},
		{
			name:    "error - a type on a chart this worker does not render",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "app", "SANDBOX_TYPE_APP_IMAGE": "app:1", "SANDBOX_TYPE_APP_CHART": "sealed"},
			wantErr: `"sealed"`,
		},
		{
			name:      "success - by default a container pod reaches Temporal as the worker does",
			env:       map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1"},
			wantPods:  Pods{Namespace: "default", SidecarImage: "sidecar:1", TemporalAddress: "temporal:7233", TemporalNamespace: "tns"},
			wantTypes: map[string]sandboxType{"container": builtinTypes["container"]},
		},
		{
			name: "success - SANDBOX_* overrides the defaults",
			env: map[string]string{
				"SANDBOX_SIDECAR_IMAGE":    "sidecar:1",
				"SANDBOX_NAMESPACE":        "ns-1",
				"SANDBOX_TEMPORAL_ADDRESS": "host:7233",
			},
			wantPods:  Pods{Namespace: "ns-1", SidecarImage: "sidecar:1", TemporalAddress: "host:7233", TemporalNamespace: "tns"},
			wantTypes: map[string]sandboxType{"container": builtinTypes["container"]},
		},
		{
			name:    "error - a TLS server name with no Secret",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TEMPORAL_TLS_SERVER_NAME": "temporal.example"},
			wantErr: "SANDBOX_TEMPORAL_TLS_SECRET",
		},
		{
			name:    "error - a pod label with no value",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_POD_LABELS": "team=blue,tier"},
			wantErr: `"tier"`,
		},
		{
			name:    "error - a pod label Kubernetes refuses",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_POD_LABELS": "team=blue sky"},
			wantErr: `"team=blue sky"`,
		},
		{
			name:    "error - a pod label naming app.kubernetes.io/name",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_POD_LABELS": "app.kubernetes.io/name=other"},
			wantErr: `"app.kubernetes.io/name"`,
		},
		{
			name:    "error - a pod label naming app.kubernetes.io/component",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_POD_LABELS": "team=blue,app.kubernetes.io/component=other"},
			wantErr: `"app.kubernetes.io/component"`,
		},
		{
			name:    "error - a pod label under app.kubernetes.io the charts do not set",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_POD_LABELS": "app.kubernetes.io/part-of=other"},
			wantErr: `"app.kubernetes.io/part-of"`,
		},
		{
			name:    "error - a pod label under agents.metacensus.org",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_POD_LABELS": "agents.metacensus.org/sandbox-id=other"},
			wantErr: `"agents.metacensus.org/sandbox-id"`,
		},
		{
			name:    "error - a pod label given twice",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_POD_LABELS": "team=blue,team=red"},
			wantErr: "twice",
		},
		{
			name: "success - the TLS Secret, its server name and the pod labels reach every pod",
			env: map[string]string{
				"SANDBOX_SIDECAR_IMAGE":            "sidecar:1",
				"SANDBOX_TEMPORAL_TLS_SECRET":      "temporal-tls",
				"SANDBOX_TEMPORAL_TLS_SERVER_NAME": "temporal.example",
				"SANDBOX_POD_LABELS":               "team=blue, example.org/tier=edge",
			},
			wantPods: Pods{
				Namespace: "default", SidecarImage: "sidecar:1", TemporalAddress: "temporal:7233", TemporalNamespace: "tns",
				TemporalTLSSecret: "temporal-tls", TemporalTLSServerName: "temporal.example", Labels: map[string]string{"team": "blue", "example.org/tier": "edge"},
			},
			wantTypes: map[string]sandboxType{"container": builtinTypes["container"]},
		},
		{
			name: "success - SANDBOX_TYPES lists built-ins and configured types, a configured chart sandbox by default",
			env: map[string]string{
				"SANDBOX_SIDECAR_IMAGE":          "sidecar:1",
				"SANDBOX_TYPES":                  "container, microvm,app,vm",
				"SANDBOX_TYPE_APP_IMAGE":         "app:1",
				"SANDBOX_TYPE_APP_SIDECAR_IMAGE": "app-sidecar:1",
				"SANDBOX_TYPE_VM_IMAGE":          "vm:1",
				"SANDBOX_TYPE_VM_CHART":          "microvm",
			},
			wantPods: Pods{Namespace: "default", SidecarImage: "sidecar:1", TemporalAddress: "temporal:7233", TemporalNamespace: "tns"},
			wantTypes: map[string]sandboxType{
				"container": builtinTypes["container"],
				"microvm":   builtinTypes["microvm"],
				"app":       {chart: "sandbox", image: "app:1", sidecarImage: "app-sidecar:1"},
				"vm":        {chart: "microvm", image: "vm:1"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, key := range []string{"SANDBOX_SIDECAR_IMAGE", "SANDBOX_NAMESPACE", "SANDBOX_TEMPORAL_ADDRESS", "SANDBOX_TYPES", "SANDBOX_TEMPORAL_TLS_SECRET", "SANDBOX_TEMPORAL_TLS_SERVER_NAME", "SANDBOX_POD_LABELS"} {
				t.Setenv(key, "")
			}
			for key, value := range tt.env {
				t.Setenv(key, value)
			}
			got, err := NewWorkflows(worker)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got.pods, tt.wantPods) || !maps.Equal(got.types, tt.wantTypes) {
				t.Errorf("got %+v serving %v, want %+v serving %v", got.pods, got.types, tt.wantPods, tt.wantTypes)
			}
		})
	}
}
