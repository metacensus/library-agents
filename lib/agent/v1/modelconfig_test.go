package agent

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	"github.com/metacensus/library-agents/lib/workers/config/configtest"
)

// fakeConfig answers every query with routes, or err, and records the query.
type fakeConfig struct {
	name   string
	routes Routes
	err    error
	asked  RouteQuery
}

func (f *fakeConfig) Name() string { return f.name }

func (f *fakeConfig) Routes(_ context.Context, q RouteQuery) (Routes, error) {
	f.asked = q
	return f.routes, f.err
}

func newServing(t *testing.T, env map[string]string, configs ...ModelConfig) (agentv1.AgentsActivities, error) {
	t.Helper()
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{"MODEL_PROVIDERS": "anthropic,scripted", "MODEL_PROVIDER_ANTHROPIC_KEY_FILE": keyFile, "MODEL_PROVIDER_SCRIPTED_KEY_FILE": keyFile}
	maps.Copy(vars, env)
	return NewProviders(ProvidersIn{Providers: []Provider{fake("anthropic"), fake("scripted")}, Configs: configs, Config: configtest.New(t, vars)})
}

func TestNewProviders_ModelConfig(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		configs []ModelConfig
		wantErr string
	}{
		{name: "success - unset reads none", configs: []ModelConfig{&fakeConfig{name: "file"}}},
		{name: "success - a named config", env: map[string]string{"MODEL_CONFIG": "file"}, configs: []ModelConfig{&fakeConfig{name: "file"}}},
		{name: "error - a name the group lacks", env: map[string]string{"MODEL_CONFIG": "dash"}, configs: []ModelConfig{&fakeConfig{name: "file"}}, wantErr: `"dash" is not a model config`},
		{name: "error - none in the group", env: map[string]string{"MODEL_CONFIG": "file"}, wantErr: `"file" is not a model config`},
		{name: "error - a name no one can select", configs: []ModelConfig{&fakeConfig{name: "my file"}}, wantErr: "a name holds only"},
		{name: "error - two configs of one name", env: map[string]string{"MODEL_CONFIG": "file"}, configs: []ModelConfig{&fakeConfig{name: "file"}, &fakeConfig{name: "file"}}, wantErr: `"file" is given twice`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newServing(t, tt.env, tt.configs...)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("got error %v, want one holding %q", err, tt.wantErr)
			}
		})
	}
}

func TestProviders_ChooseModel(t *testing.T) {
	order := []Route{
		{"other", "o1"}, {"anthropic", "a1"}, {"scripted", "s1"}, {"anthropic", "a2"},
	}
	routes := Routes{Revision: "r1", Flex: agentv1.Flex_FLEX_SAME_TIER, Order: order}
	nonRetryable := temporal.NewNonRetryableApplicationError("down", "Down", nil)
	tests := []struct {
		name      string
		config    *fakeConfig
		allow     []string
		want      []*agentv1.Route
		wantErr   string
		wantRetry bool
	}{
		{
			name:   "success - routes the worker serves, in order, when allow is empty",
			config: &fakeConfig{name: "file", routes: routes},
			want:   []*agentv1.Route{{Provider: "anthropic", Model: "a1"}, {Provider: "scripted", Model: "s1"}, {Provider: "anthropic", Model: "a2"}},
		},
		{
			name:   "success - allow narrows them",
			config: &fakeConfig{name: "file", routes: routes},
			allow:  []string{"scripted", "other"},
			want:   []*agentv1.Route{{Provider: "scripted", Model: "s1"}},
		},
		{
			name:    "error - no route is allowed and served",
			config:  &fakeConfig{name: "file", routes: routes},
			allow:   []string{"other"},
			wantErr: NoRouteType,
		},
		{
			name:    "error - an empty answer",
			config:  &fakeConfig{name: "file"},
			wantErr: NoRouteType,
		},
		{
			name:      "error - a config's error retries",
			config:    &fakeConfig{name: "file", err: errors.New("read failed")},
			wantErr:   "ModelConfig",
			wantRetry: true,
		},
		{
			name:    "error - a wrapped non-retryable error stays so",
			config:  &fakeConfig{name: "file", err: fmt.Errorf("read: %w", nonRetryable)},
			wantErr: "Down",
		},
		{
			name:    "error - a config's non-retryable error stays so",
			config:  &fakeConfig{name: "file", err: nonRetryable},
			wantErr: "Down",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := newServing(t, map[string]string{"MODEL_CONFIG": "file"}, tt.config)
			if err != nil {
				t.Fatal(err)
			}
			in := &agentv1.ChooseModelInput{Operant: "report/review/x", Job: "author", Allow: tt.allow}
			got, err := p.ChooseModel(t.Context(), in)
			if tt.wantErr != "" {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != tt.wantErr || appErr.NonRetryable() == tt.wantRetry {
					t.Fatalf("got error %v, want one of type %s, retryable %t", err, tt.wantErr, tt.wantRetry)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := &agentv1.ModelChoice{Job: "author", Flex: agentv1.Flex_FLEX_SAME_TIER, Config: "file", Revision: "r1", Order: tt.want}
			if !proto.Equal(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
			if q := tt.config.asked; q.Operant != "report/review/x" || q.Job != "author" || len(q.Allow) != len(tt.allow) {
				t.Errorf("config asked %+v", q)
			}
		})
	}
}

func TestProviders_ChooseModel_NoConfig(t *testing.T) {
	p, err := newServing(t, nil, &fakeConfig{name: "file"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.ChooseModel(t.Context(), &agentv1.ChooseModelInput{Job: "author"})
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type() != NoModelConfigType || !appErr.NonRetryable() {
		t.Fatalf("got error %v, want non-retryable %s", err, NoModelConfigType)
	}
}
