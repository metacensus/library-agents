package config

import (
	"reflect"
	"strings"
	"testing"
)

func required() map[string]string {
	return map[string]string{
		"TEMPORAL_ADDRESS":     "temporal:7233",
		"TEMPORAL_NAMESPACE":   "tns",
		"TEMPORAL_TASK_QUEUE":  "queue",
		"HEALTH_CHECK_ADDRESS": ":8080",
	}
}

func read(vars map[string]string) (*Config, error) {
	return New(func(name string) string { return vars[name] })
}

func TestNew_RequiredNames(t *testing.T) {
	for name := range required() {
		t.Run("error - "+name+" unset", func(t *testing.T) {
			vars := required()
			delete(vars, name)
			if _, err := read(vars); err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("got %v, want an error naming %s", err, name)
			}
		})
	}
	t.Run("error - every missing name is named at once", func(t *testing.T) {
		_, err := read(nil)
		if err == nil {
			t.Fatal("read a config from an empty environment")
		}
		for name := range required() {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("%v does not name %s", err, name)
			}
		}
	})
}

func TestNew_Sections(t *testing.T) {
	vars := required()
	for name, value := range map[string]string{
		"EXECD_ADDRESS":                     "unix:/execd.sock",
		"SANDBOX_TYPES":                     "container, my-app",
		"SANDBOX_TYPE_MY_APP_IMAGE":         "app:1",
		"SANDBOX_TYPE_MY_APP_TOOLSETS":      "command",
		"MODEL_PROVIDERS":                   "anthropic, my-llm,",
		"MODEL_PROVIDER_MY_LLM_KEY_FILE":    "/keys/my-llm",
		"MODEL_PROVIDER_MY_LLM_CONCURRENCY": "4",
		"TRANSCRIPT_BUCKET":                 "transcripts",
	} {
		vars[name] = value
	}
	c, err := read(vars)
	if err != nil {
		t.Fatal(err)
	}
	wantTypes := []SandboxType{
		{Name: "container", Key: "SANDBOX_TYPE_CONTAINER"},
		{Name: "my-app", Key: "SANDBOX_TYPE_MY_APP", Image: "app:1", Toolsets: "command"},
	}
	wantProviders := []ModelProvider{
		{Name: "anthropic", KeyVar: "MODEL_PROVIDER_ANTHROPIC_KEY_FILE", ConcurrencyVar: "MODEL_PROVIDER_ANTHROPIC_CONCURRENCY"},
		{Name: "my-llm", KeyVar: "MODEL_PROVIDER_MY_LLM_KEY_FILE", KeyFile: "/keys/my-llm", ConcurrencyVar: "MODEL_PROVIDER_MY_LLM_CONCURRENCY", Concurrency: "4"},
	}
	if !reflect.DeepEqual(c.Sandbox.Types, wantTypes) || !reflect.DeepEqual(c.Model.Providers, wantProviders) {
		t.Errorf("read types %+v and providers %+v, want %+v and %+v", c.Sandbox.Types, c.Model.Providers, wantTypes, wantProviders)
	}
	if c.ExecdAddress != "unix:/execd.sock" || c.Transcript.Bucket != "transcripts" || c.Temporal.Address != "temporal:7233" {
		t.Errorf("read %+v", c)
	}
}

func TestSandboxTypes_DefaultsToContainer(t *testing.T) {
	c, err := read(required())
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Sandbox.Types) != 1 || c.Sandbox.Types[0].Name != DefaultSandboxType {
		t.Errorf("read %+v", c.Sandbox.Types)
	}
}

func TestTranscript_Err(t *testing.T) {
	if err := (Transcript{Endpoint: "e"}).Err(); err == nil || !strings.Contains(err.Error(), "TRANSCRIPT_BUCKET") {
		t.Errorf("got %v", err)
	}
	if err := (Transcript{Endpoint: "e", Bucket: "b"}).Err(); err != nil {
		t.Error(err)
	}
}
