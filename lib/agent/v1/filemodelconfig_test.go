package agent

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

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
		{job: "author", wantFlex: agentv1.Flex_FLEX_SAME_TIER, want: []Route{{"anthropic", "claude-opus-5-5"}, {"anthropic", "claude-sonnet-5-5"}}},
		{job: "review", wantFlex: agentv1.Flex_FLEX_ANY_CAPABLE, want: []Route{{"anthropic", "claude-sonnet-5-5"}, {"openai", "gpt-5-mini"}}},
		{job: "check", wantFlex: agentv1.Flex_FLEX_PINNED, want: []Route{{"anthropic", "claude-haiku-5-5"}}},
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
			if got.Flex != tt.wantFlex || !slices.Equal(got.Order, tt.want) {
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
