package agent

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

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

// memoryConfig is a ModelConfig that is no file: it answers from jobs held in memory.
type memoryConfig map[string]Routes

func (memoryConfig) Name() string { return "memory" }

func (m memoryConfig) Routes(_ context.Context, q RouteQuery) (Routes, error) {
	return m[q.Job], nil
}

func newServing(t *testing.T, env map[string]string, configs ...ModelConfig) (agentv1.AgentsActivities, error) {
	t.Helper()
	return newServingProviders(t, env, []string{"anthropic", "scripted"}, configs...)
}

// newServingProviders serves the fake providers called names, each with its own key file variable.
func newServingProviders(t *testing.T, env map[string]string, names []string, configs ...ModelConfig) (agentv1.AgentsActivities, error) {
	t.Helper()
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{"MODEL_PROVIDERS": strings.Join(names, ",")}
	var providers []Provider
	for _, name := range names {
		vars["MODEL_PROVIDER_"+strings.ToUpper(strings.ReplaceAll(name, "-", "_"))+"_KEY_FILE"] = keyFile
		providers = append(providers, fake(name))
	}
	maps.Copy(vars, env)
	return NewProviders(ProvidersIn{Providers: providers, Configs: configs, Config: configtest.New(t, vars)})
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
		{Provider: "other", Model: "o1", Tier: "t"}, {Provider: "anthropic", Model: "a1", Tier: "t"}, {Provider: "scripted", Model: "s1", Tier: "t"}, {Provider: "anthropic", Model: "a2", Tier: "t"},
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
			want:   []*agentv1.Route{{Provider: "anthropic", Model: "a1", Tier: "t"}, {Provider: "scripted", Model: "s1", Tier: "t"}, {Provider: "anthropic", Model: "a2", Tier: "t"}},
		},
		{
			name:   "success - allow narrows them",
			config: &fakeConfig{name: "file", routes: routes},
			allow:  []string{"scripted", "other"},
			want:   []*agentv1.Route{{Provider: "scripted", Model: "s1", Tier: "t"}},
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

// A config that is no file drives choice as the file does: the same jobs, as
// routes in memory and as testdata/model-config.yaml, are chosen alike for
// every kind of input, a model-only pin and every route field included.
func TestProviders_ChooseModel_anyConfig(t *testing.T) {
	memory := memoryConfig{
		"author": {Flex: agentv1.Flex_FLEX_SAME_TIER, Order: []Route{opus, sonnet}},
		"review": {Flex: agentv1.Flex_FLEX_ANY_CAPABLE, Order: []Route{
			{Provider: "anthropic", Model: "claude-sonnet-5-5"},
			{Provider: "openai", Model: "gpt-5-mini", Endpoint: "https://llm.example.com/v1", ZDR: true},
		}},
		"check": {Flex: agentv1.Flex_FLEX_PINNED, Order: []Route{{Provider: "anthropic", Model: "claude-haiku-5-5"}}},
		"extract": {Flex: agentv1.Flex_FLEX_ANY_CAPABLE, Order: []Route{
			{Provider: "anthropic", Model: "claude-sonnet-5-5", Cleared: []string{"general"}},
			{Provider: "scripted", Model: "claude-sonnet-5-5", Cleared: []string{"general", "confidential"}},
			{Provider: "scripted", Model: "claude-haiku-5-5"},
		}},
		"pin": {Flex: agentv1.Flex_FLEX_SAME_MODEL, Order: []Route{
			{Provider: "anthropic", Model: "claude-opus-5-5"}, {Provider: "scripted", Model: "claude-opus-5-5"},
		}},
		"plan": {Flex: agentv1.Flex_FLEX_SAME_MODEL, Order: []Route{opus, {Provider: "openrouter", Model: "claude-opus-5-5", Tier: "frontier", ZDR: true}}},
	}
	file, err := fileConfig(t, filepath.Join("testdata", "model-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		in        *agentv1.ChooseModelInput
		wantFlex  agentv1.Flex
		wantModel []string
		// wantProvider, where set, is each route's provider, beside wantModel.
		wantProvider []string
		wantData     string
	}{
		{name: "success - every field of a route", in: &agentv1.ChooseModelInput{Job: "author"}, wantFlex: agentv1.Flex_FLEX_SAME_TIER, wantModel: []string{"claude-opus-5-5", "claude-sonnet-5-5"}},
		{name: "success - allow narrows the providers", in: &agentv1.ChooseModelInput{Job: "review", Allow: []string{"anthropic"}}, wantFlex: agentv1.Flex_FLEX_ANY_CAPABLE, wantModel: []string{"claude-sonnet-5-5"}},
		{name: "success - a model alone narrows to its routes and flexes by model", in: &agentv1.ChooseModelInput{Job: "author", Model: "claude-sonnet-5-5"}, wantFlex: agentv1.Flex_FLEX_SAME_MODEL, wantModel: []string{"claude-sonnet-5-5"}},
		{name: "success - a model on two providers keeps the ones the worker serves", in: &agentv1.ChooseModelInput{Job: "plan", Model: "claude-opus-5-5"}, wantFlex: agentv1.Flex_FLEX_SAME_MODEL, wantModel: []string{"claude-opus-5-5"}},
		{name: "success - one pinned model kept, in order, on two served providers", in: &agentv1.ChooseModelInput{Job: "pin", Model: "claude-opus-5-5"}, wantFlex: agentv1.Flex_FLEX_SAME_MODEL, wantModel: []string{"claude-opus-5-5", "claude-opus-5-5"}, wantProvider: []string{"anthropic", "scripted"}},
		{name: "success - no data class keeps every route", in: &agentv1.ChooseModelInput{Job: "extract"}, wantFlex: agentv1.Flex_FLEX_ANY_CAPABLE, wantModel: []string{"claude-sonnet-5-5", "claude-sonnet-5-5", "claude-haiku-5-5"}},
		{name: "success - a data class keeps the routes cleared for it", in: &agentv1.ChooseModelInput{Job: "extract", Data: "confidential"}, wantFlex: agentv1.Flex_FLEX_ANY_CAPABLE, wantModel: []string{"claude-sonnet-5-5"}, wantProvider: []string{"scripted"}, wantData: "confidential"},
		{name: "success - a data class and allow keep what both name", in: &agentv1.ChooseModelInput{Job: "extract", Data: "general", Allow: []string{"anthropic"}}, wantFlex: agentv1.Flex_FLEX_ANY_CAPABLE, wantModel: []string{"claude-sonnet-5-5"}, wantProvider: []string{"anthropic"}, wantData: "general"},
		{name: "error - a data class no route is cleared for", in: &agentv1.ChooseModelInput{Job: "extract", Data: "secret"}},
		{name: "error - allow is the outer bound of a cleared route", in: &agentv1.ChooseModelInput{Job: "extract", Data: "confidential", Allow: []string{"anthropic"}}},
		{name: "error - a dated snapshot is not its model", in: &agentv1.ChooseModelInput{Job: "author", Model: "claude-opus-5-5-20261015"}},
		{name: "error - a model the job does not hold", in: &agentv1.ChooseModelInput{Job: "check", Model: "claude-opus-5-5"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var choices []*agentv1.ModelChoice
			for _, c := range []ModelConfig{memory, file} {
				p, err := newServing(t, map[string]string{"MODEL_CONFIG": c.Name()}, c)
				if err != nil {
					t.Fatal(err)
				}
				got, err := p.ChooseModel(t.Context(), tt.in)
				if tt.wantModel == nil {
					var appErr *temporal.ApplicationError
					if !errors.As(err, &appErr) || appErr.Type() != NoRouteType {
						t.Fatalf("%s: got error %v, want %s", c.Name(), err, NoRouteType)
					}
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				got.Config, got.Revision = "", ""
				choices = append(choices, got)
			}
			if tt.wantModel == nil {
				return
			}
			if !proto.Equal(choices[0], choices[1]) {
				t.Errorf("memory chose %v, file chose %v", choices[0], choices[1])
			}
			var models, providers []string
			for _, r := range choices[0].GetOrder() {
				models, providers = append(models, r.GetModel()), append(providers, r.GetProvider())
			}
			if choices[0].GetFlex() != tt.wantFlex || !slices.Equal(models, tt.wantModel) || choices[0].GetData() != tt.wantData {
				t.Errorf("chose %v %v for data %q, want %v %v for %q", choices[0].GetFlex(), models, choices[0].GetData(), tt.wantFlex, tt.wantModel, tt.wantData)
			}
			if tt.wantProvider != nil && !slices.Equal(providers, tt.wantProvider) {
				t.Errorf("chose providers %v, want %v", providers, tt.wantProvider)
			}
		})
	}
}

func TestProviders_ChooseModel_routeFields(t *testing.T) {
	p, err := newServing(t, map[string]string{"MODEL_CONFIG": "memory"}, memoryConfig{"author": {Order: []Route{opus}}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.ChooseModel(t.Context(), &agentv1.ChooseModelInput{Job: "author"})
	if err != nil {
		t.Fatal(err)
	}
	want := &agentv1.Route{
		Provider: "anthropic", Model: "claude-opus-5-5", Tier: "frontier", Effort: "high", MaxOutput: 32000,
		Timeout: durationpb.New(5 * time.Minute), Price: &agentv1.Price{Input: 4, CacheWrite: 5, CacheRead: 0.2, Output: 20},
	}
	if !proto.Equal(got.GetOrder()[0], want) {
		t.Errorf("recorded %v, want %v", got.GetOrder()[0], want)
	}
}

func TestProviders_ChooseModel_refusesEffort(t *testing.T) {
	bad := Route{Provider: "anthropic", Model: "claude-opus-5-5", Effort: "extreme"}
	p, err := newServing(t, map[string]string{"MODEL_CONFIG": "memory"}, memoryConfig{"author": {Order: []Route{bad}}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.ChooseModel(t.Context(), &agentv1.ChooseModelInput{Job: "author"})
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type() != BadRouteType || !appErr.NonRetryable() {
		t.Fatalf("got error %v, want non-retryable %s", err, BadRouteType)
	}
}

func TestProviders_ChooseModel_refusesRoutes(t *testing.T) {
	tests := []struct {
		name  string
		flex  agentv1.Flex
		route Route
	}{
		{name: "same-tier without a tier", flex: agentv1.Flex_FLEX_SAME_TIER, route: Route{Provider: "anthropic", Model: "claude-opus-5-5"}},
		{name: "a cleared class that is no class name", flex: agentv1.Flex_FLEX_PINNED, route: Route{Provider: "anthropic", Model: "claude-opus-5-5", Cleared: []string{"Not A Class"}}},
		{name: "a cleared class twice", flex: agentv1.Flex_FLEX_PINNED, route: Route{Provider: "anthropic", Model: "claude-opus-5-5", Cleared: []string{"a", "a"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := newServing(t, map[string]string{"MODEL_CONFIG": "memory"}, memoryConfig{"author": {Flex: tt.flex, Order: []Route{tt.route}}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = p.ChooseModel(t.Context(), &agentv1.ChooseModelInput{Job: "author"})
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || appErr.Type() != BadRouteType || !appErr.NonRetryable() {
				t.Fatalf("got error %v, want non-retryable %s", err, BadRouteType)
			}
		})
	}
}

// A second OpenRouter key is a second provider name with its own key file,
// and a route of it is cleared for one class alone.
func TestProviders_ChooseModel_secondKey(t *testing.T) {
	config := memoryConfig{"extract": {Flex: agentv1.Flex_FLEX_ANY_CAPABLE, Order: []Route{
		{Provider: "openrouter", Model: "claude-opus-5-5", Cleared: []string{"general"}},
		{Provider: "openrouter-restricted", Model: "claude-opus-5-5", Endpoint: "anthropic", ZDR: true, Cleared: []string{"confidential"}},
	}}}
	p, err := newServingProviders(t, map[string]string{"MODEL_CONFIG": "memory"}, []string{"openrouter", "openrouter-restricted"}, config)
	if err != nil {
		t.Fatal(err)
	}
	for data, want := range map[string][]string{
		"":                  {"openrouter", "openrouter-restricted"},
		"general":           {"openrouter"},
		"confidential": {"openrouter-restricted"},
	} {
		got, err := p.ChooseModel(t.Context(), &agentv1.ChooseModelInput{Job: "extract", Data: data})
		if err != nil {
			t.Fatal(err)
		}
		var providers []string
		for _, r := range got.GetOrder() {
			providers = append(providers, r.GetProvider())
		}
		if !slices.Equal(providers, want) {
			t.Errorf("under data %q kept %v, want %v", data, providers, want)
		}
	}
}

// Clearance is a config's own: the wire holds the class and the routes, never a route's cleared list.
func TestProviders_ChooseModel_clearedStaysOffTheWire(t *testing.T) {
	config := memoryConfig{"extract": {Flex: agentv1.Flex_FLEX_PINNED, Order: []Route{{Provider: "anthropic", Model: "claude-opus-5-5", Cleared: []string{"confidential"}}}}}
	p, err := newServing(t, map[string]string{"MODEL_CONFIG": "memory"}, config)
	if err != nil {
		t.Fatal(err)
	}
	got, err := p.ChooseModel(t.Context(), &agentv1.ChooseModelInput{Job: "extract", Data: "confidential"})
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), "cleared") {
		t.Errorf("the choice on the wire holds a route's clearance: %s", wire)
	}
	if !strings.Contains(string(wire), `"data":"confidential"`) && !strings.Contains(string(wire), `"data": "confidential"`) {
		t.Errorf("the choice on the wire lacks its data class: %s", wire)
	}
}
