package sandbox

import (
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
				"app":       {chart: "sandbox", image: "app:1", sidecarImage: "app-sidecar:1", toolsets: defaultToolsets},
				"vm":        {chart: "microvm", image: "vm:1", toolsets: defaultToolsets},
			},
		},
		{
			name: "success - SANDBOX_TYPE_<NAME>_TOOLSETS lists a configured type's toolsets",
			env: map[string]string{
				"SANDBOX_SIDECAR_IMAGE":     "sidecar:1",
				"SANDBOX_TYPES":             "app",
				"SANDBOX_TYPE_APP_IMAGE":    "app:1",
				"SANDBOX_TYPE_APP_TOOLSETS": "command, count",
			},
			wantPods:  Pods{Namespace: "default", SidecarImage: "sidecar:1", TemporalAddress: "temporal:7233", TemporalNamespace: "tns"},
			wantTypes: map[string]sandboxType{"app": {chart: "sandbox", image: "app:1", toolsets: []string{"command", "count"}}},
		},
		{
			name: "success - a built-in type's toolsets are command and filesystem whatever its TOOLSETS",
			env: map[string]string{
				"SANDBOX_SIDECAR_IMAGE":           "sidecar:1",
				"SANDBOX_TYPES":                   "container",
				"SANDBOX_TYPE_CONTAINER_TOOLSETS": "count",
			},
			wantPods:  Pods{Namespace: "default", SidecarImage: "sidecar:1", TemporalAddress: "temporal:7233", TemporalNamespace: "tns"},
			wantTypes: map[string]sandboxType{"container": {chart: "sandbox", image: sandboxImage, toolsets: []string{"command", "filesystem"}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, key := range []string{"SANDBOX_SIDECAR_IMAGE", "SANDBOX_NAMESPACE", "SANDBOX_TEMPORAL_ADDRESS", "SANDBOX_TYPES"} {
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
			if got.pods != tt.wantPods || !reflect.DeepEqual(got.types, tt.wantTypes) {
				t.Errorf("got %+v serving %v, want %+v serving %v", got.pods, got.types, tt.wantPods, tt.wantTypes)
			}
		})
	}
}
