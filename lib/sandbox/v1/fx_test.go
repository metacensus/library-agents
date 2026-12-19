package sandbox

import (
	"reflect"
	"strings"
	"testing"

	agent "github.com/metacensus/library-agents/lib/agent/v1"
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
			name:    "error - a type's name with a character no label value takes",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "team/app"},
			wantErr: `"team/app" is not a label value`,
		},
		{
			name:    "error - a type's name that does not end alphanumeric",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "app-"},
			wantErr: `"app-" is not a label value`,
		},
		{
			name:    "error - an empty type's name",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "container,"},
			wantErr: `"" is not a label value`,
		},
		{
			name:    "error - a type's name longer than 63 characters",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": strings.Repeat("a", 64)},
			wantErr: "is not a label value",
		},
		{
			name:    "error - a type neither built in nor given an image",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "vm"},
			wantErr: "SANDBOX_TYPE_VM_IMAGE",
		},
		{
			name:    "error - a type on a chart this worker does not render",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "app", "SANDBOX_TYPE_APP_IMAGE": "app:1", "SANDBOX_TYPE_APP_CHART": "other"},
			wantErr: `"other"`,
		},
		{
			name:    "error - an empty toolset name",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "my-type", "SANDBOX_TYPE_MY_TYPE_IMAGE": "app:1", "SANDBOX_TYPE_MY_TYPE_TOOLSETS": "command,"},
			wantErr: "SANDBOX_TYPE_MY_TYPE_TOOLSETS: a toolset has no name",
		},
		{
			name:    "error - a toolset name no Def offers",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "app", "SANDBOX_TYPE_APP_IMAGE": "app:1", "SANDBOX_TYPE_APP_TOOLSETS": "Count_2"},
			wantErr: `SANDBOX_TYPE_APP_TOOLSETS: toolset "Count_2" is not named`,
		},
		{
			name:    "error - two names on one key",
			env:     map[string]string{"SANDBOX_SIDECAR_IMAGE": "sidecar:1", "SANDBOX_TYPES": "my-type,my_type", "SANDBOX_TYPE_MY_TYPE_IMAGE": "app:1"},
			wantErr: `"my-type" and "my_type" both read SANDBOX_TYPE_MY_TYPE_*`,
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
			name: "success - SANDBOX_TYPES lists built-ins and configured types, a configured chart sandbox by default, a name's \"-\" read as \"_\" in its key",
			env: map[string]string{
				"SANDBOX_SIDECAR_IMAGE":          "sidecar:1",
				"SANDBOX_TYPES":                  "container, microvm,app,vm,my-sealed",
				"SANDBOX_TYPE_APP_IMAGE":         "app:1",
				"SANDBOX_TYPE_APP_SIDECAR_IMAGE": "app-sidecar:1",
				"SANDBOX_TYPE_VM_IMAGE":          "vm:1",
				"SANDBOX_TYPE_VM_CHART":          "microvm",
				"SANDBOX_TYPE_MY_SEALED_IMAGE":   "sealed:1",
				"SANDBOX_TYPE_MY_SEALED_CHART":   "sealed",
			},
			wantPods: Pods{Namespace: "default", SidecarImage: "sidecar:1", TemporalAddress: "temporal:7233", TemporalNamespace: "tns"},
			wantTypes: map[string]sandboxType{
				"container": builtinTypes["container"],
				"microvm":   builtinTypes["microvm"],
				"app":       {chart: "sandbox", image: "app:1", sidecarImage: "app-sidecar:1", toolsets: defaultToolsets},
				"vm":        {chart: "microvm", image: "vm:1", toolsets: defaultToolsets},
				"my-sealed": {chart: "sealed", image: "sealed:1", toolsets: defaultToolsets},
			},
		},
		{
			name: "success - SANDBOX_TYPE_<NAME>_TOOLSETS lists a configured type's toolsets, and a built-in's stay the default",
			env: map[string]string{
				"SANDBOX_SIDECAR_IMAGE":           "sidecar:1",
				"SANDBOX_TYPES":                   "container,my-app",
				"SANDBOX_TYPE_CONTAINER_TOOLSETS": "count",
				"SANDBOX_TYPE_MY_APP_IMAGE":       "app:1",
				"SANDBOX_TYPE_MY_APP_TOOLSETS":    "command, count",
			},
			wantPods: Pods{Namespace: "default", SidecarImage: "sidecar:1", TemporalAddress: "temporal:7233", TemporalNamespace: "tns"},
			wantTypes: map[string]sandboxType{
				"container": {chart: "sandbox", image: BaseImage, toolsets: []string{agent.Command.Name, agent.Filesystem.Name}},
				"my-app":    {chart: "sandbox", image: "app:1", toolsets: []string{"command", "count"}},
			},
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
