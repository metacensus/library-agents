package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	"github.com/metacensus/library-agents/lib/workers/config/configtest"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "models.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func fileConfig(t *testing.T, path string) (*FileModelConfig, error) {
	t.Helper()
	return NewFileModelConfig(configtest.New(t, map[string]string{"MODEL_CONFIG": "file", "MODEL_CONFIG_FILE": path}))
}

// opus and sonnet are the routes of testdata/model-config.yaml's author job.
var (
	opus = Route{
		Provider: "anthropic", Model: "claude-opus-5-5", Tier: "frontier", Effort: "high", MaxOutput: 32000,
		Timeout: 5 * time.Minute, Price: Price{Input: 4, CacheWrite: 5, CacheRead: 0.2, Output: 20},
	}
	sonnet = Route{Provider: "anthropic", Model: "claude-sonnet-5-5", Tier: "frontier"}
)

func TestFileModelConfig_Routes(t *testing.T) {
	c, err := fileConfig(t, filepath.Join("testdata", "model-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join("testdata", "model-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	tests := []struct {
		job       string
		want      []Route
		wantFlex  agentv1.Flex
		wantEmpty bool
	}{
		{job: "author", wantFlex: agentv1.Flex_FLEX_SAME_TIER, want: []Route{opus, sonnet}},
		{job: "review", wantFlex: agentv1.Flex_FLEX_ANY_CAPABLE, want: []Route{
			{Provider: "anthropic", Model: "claude-sonnet-5-5"},
			{Provider: "openai", Model: "gpt-5-mini", Endpoint: "https://llm.example.com/v1", ZDR: true},
		}},
		{job: "check", wantFlex: agentv1.Flex_FLEX_PINNED, want: []Route{{Provider: "anthropic", Model: "claude-haiku-5-5"}}},
		{job: "plan", wantFlex: agentv1.Flex_FLEX_SAME_MODEL, want: []Route{opus, {Provider: "openrouter", Model: "claude-opus-5-5", Tier: "frontier", ZDR: true}}},
		{job: "extract", wantFlex: agentv1.Flex_FLEX_ANY_CAPABLE, want: []Route{
			{Provider: "anthropic", Model: "claude-sonnet-5-5", Cleared: []string{"general"}},
			{Provider: "scripted", Model: "claude-sonnet-5-5", Cleared: []string{"general", "confidential"}},
			{Provider: "scripted", Model: "claude-haiku-5-5"},
		}},
		{job: "summarize", wantEmpty: true},
	}
	for _, tt := range tests {
		t.Run(tt.job, func(t *testing.T) {
			got, err := c.Routes(t.Context(), RouteQuery{Job: tt.job})
			if err != nil {
				t.Fatal(err)
			}
			if want := "sha256:" + hex.EncodeToString(sum[:]); got.Revision != want {
				t.Errorf("revision %q, want %q", got.Revision, want)
			}
			if tt.wantEmpty {
				if len(got.Order) != 0 {
					t.Errorf("got routes %v, want none", got.Order)
				}
				return
			}
			if got.Flex != tt.wantFlex || !reflect.DeepEqual(got.Order, tt.want) {
				t.Errorf("answered %v %v, want %v %v", got.Flex, got.Order, tt.wantFlex, tt.want)
			}
		})
	}
}

func TestFileModelConfig_RefusesAtStartAndOnRead(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr string
	}{
		{name: "bad flex", body: "jobs:\n  a:\n    flex: loose\n    order: [{provider: p, model: m}]\n", wantErr: `flex "loose"`},
		{name: "no flex", body: "jobs:\n  a:\n    order: [{provider: p, model: m}]\n", wantErr: `flex ""`},
		{name: "no order", body: "jobs:\n  a:\n    flex: pinned\n", wantErr: "holds no route"},
		{name: "route without model", body: "jobs:\n  a:\n    flex: pinned\n    order: [{provider: p}]\n", wantErr: "needs a provider and a model"},
		{name: "route without provider", body: "jobs:\n  a:\n    flex: pinned\n    order: [{model: m}]\n", wantErr: "needs a provider and a model"},
		{name: "same-tier without a tier", body: "jobs:\n  a:\n    flex: same-tier\n    order: [{provider: p, model: m, tier: t}, {provider: p, model: n2}]\n", wantErr: "route p n2: no tier"},
		{name: "bad cleared class", body: "jobs:\n  a:\n    flex: pinned\n    order: [{provider: p, model: m, cleared: [Not A Class]}]\n", wantErr: "Not A Class"},
		{name: "bad timeout", body: "jobs:\n  a:\n    flex: pinned\n    order: [{provider: p, model: m, timeout: soon}]\n", wantErr: "timeout"},
		{name: "unknown price key", body: "jobs:\n  a:\n    flex: pinned\n    order: [{provider: p, model: m, price: {cost: 1}}]\n", wantErr: "cost"},
		{name: "unknown key", body: "jobs:\n  a:\n    flex: pinned\n    effort: high\n    order: [{provider: p, model: m}]\n", wantErr: "effort"},
		{name: "unknown top key", body: "job: {}\n", wantErr: "job"},
		{name: "not yaml", body: "jobs: [", wantErr: "models.yaml"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := writeConfig(t, tt.body)
			if _, err := fileConfig(t, path); err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("start with %v, want %q", err, tt.wantErr)
			}
			// A valid file edited to this body is refused on the next read.
			c, err := fileConfig(t, writeConfig(t, "jobs: {}\n"))
			if err != nil {
				t.Fatal(err)
			}
			c.path = path
			if _, err := c.Routes(t.Context(), RouteQuery{Job: "a"}); err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("read with %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestFileModelConfig_Start(t *testing.T) {
	t.Run("success - not selected reads nothing", func(t *testing.T) {
		if _, err := NewFileModelConfig(configtest.New(t, map[string]string{"MODEL_CONFIG_FILE": "/does/not/exist"})); err != nil {
			t.Error(err)
		}
	})
	t.Run("error - file selected without a file", func(t *testing.T) {
		if _, err := NewFileModelConfig(configtest.New(t, map[string]string{"MODEL_CONFIG": "file"})); err == nil || !strings.Contains(err.Error(), "MODEL_CONFIG_FILE is required") {
			t.Errorf("got %v", err)
		}
	})
	t.Run("error - file missing", func(t *testing.T) {
		if _, err := fileConfig(t, filepath.Join(t.TempDir(), "none.yaml")); err == nil {
			t.Error("started on a missing file")
		}
	})
}

func TestFileModelConfig_PicksUpAnEdit(t *testing.T) {
	path := writeConfig(t, "jobs:\n  a:\n    flex: pinned\n    order: [{provider: p, model: one}]\n")
	c, err := fileConfig(t, path)
	if err != nil {
		t.Fatal(err)
	}
	first, err := c.Routes(t.Context(), RouteQuery{Job: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("jobs:\n  a:\n    flex: any-capable\n    order: [{provider: p, model: two}]\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	second, err := c.Routes(t.Context(), RouteQuery{Job: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if second.Order[0].Model != "two" || second.Flex != agentv1.Flex_FLEX_ANY_CAPABLE || second.Revision == first.Revision {
		t.Errorf("after the edit: %v then %v", first, second)
	}
}
