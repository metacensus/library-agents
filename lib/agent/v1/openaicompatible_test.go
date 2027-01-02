package agent

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

func TestNewOpenAICompatibleAs(t *testing.T) {
	tests := []struct {
		name, provider, baseURL string
		wantErr                 bool
	}{
		{name: "success - OpenRouter's base URL", provider: "router", baseURL: "https://openrouter.ai/api/v1"},
		{name: "success - a port and a trailing slash", provider: "my_host-2", baseURL: "https://models.example.com:8443/v1/"},
		{name: "error - an empty name", provider: "", baseURL: "https://openrouter.ai/api/v1", wantErr: true},
		{name: "error - a name of other characters", provider: "a b", baseURL: "https://openrouter.ai/api/v1", wantErr: true},
		{name: "error - anthropic", provider: "anthropic", baseURL: "https://x.example.com", wantErr: true},
		{name: "error - openai", provider: "openai", baseURL: "https://x.example.com", wantErr: true},
		{name: "error - openrouter", provider: "openrouter", baseURL: "https://x.example.com", wantErr: true},
		{name: "error - openrouter with a suffix", provider: "openrouter-b", baseURL: "https://x.example.com", wantErr: true},
		{name: "error - OpenAI in another case", provider: "OpenAI", baseURL: "https://x.example.com", wantErr: true},
		{name: "error - ANTHROPIC", provider: "ANTHROPIC", baseURL: "https://x.example.com", wantErr: true},
		{name: "error - openrouter with an underscore suffix", provider: "openrouter_b", baseURL: "https://x.example.com", wantErr: true},
		{name: "error - no hostname", provider: "router", baseURL: "https://:443/v1", wantErr: true},
		{name: "error - http", provider: "router", baseURL: "http://openrouter.ai/api/v1", wantErr: true},
		{name: "error - no scheme", provider: "router", baseURL: "openrouter.ai/api/v1", wantErr: true},
		{name: "error - no host", provider: "router", baseURL: "https:///v1", wantErr: true},
		{name: "error - userinfo", provider: "router", baseURL: "https://user:pw@openrouter.ai/v1", wantErr: true},
		{name: "error - a query", provider: "router", baseURL: "https://openrouter.ai/v1?x=1", wantErr: true},
		{name: "error - an empty query", provider: "router", baseURL: "https://openrouter.ai/v1?", wantErr: true},
		{name: "error - a fragment", provider: "router", baseURL: "https://openrouter.ai/v1#x", wantErr: true},
		{name: "error - an empty fragment", provider: "router", baseURL: "https://openrouter.ai/v1#", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := NewOpenAICompatibleAs(tt.provider, tt.baseURL)
			if (err != nil) != tt.wantErr {
				t.Fatalf("got error %v, want error %t", err, tt.wantErr)
			}
			if err == nil && p.Name() != tt.provider {
				t.Errorf("got name %q, want %q", p.Name(), tt.provider)
			}
		})
	}
}

func TestOpenAICompatible_CallModel(t *testing.T) {
	ok := `{"model": "meta/llama-4-2025-08-07", "choices": [{"finish_reason": "stop", "message": {"content": "done"}}], "usage": {"prompt_tokens": 10, "completion_tokens": 2}}`
	req := func() *pb.CallModelInput {
		return &pb.CallModelInput{Model: "meta/llama-4", Context: &pb.Context{Messages: []*pb.Message{{Role: "user", Content: "hi"}}}}
	}
	tests := []struct {
		name      string
		req       *pb.CallModelInput
		status    int
		body      string
		wantErr   string
		wantRetry bool
		wantSent  bool
	}{
		{name: "success - served.model is the reply's", req: req(), body: ok, wantSent: true},
		{name: "error - a zdr route is refused before any request", req: func() *pb.CallModelInput { r := req(); r.Zdr = true; return r }(), body: ok, wantErr: "BadRoute"},
		{name: "error - a 429 of spent quota", req: req(), status: 429, body: `{"error": {"code": "insufficient_quota"}}`, wantErr: SpendLimitType, wantSent: true},
		{name: "error - a 429 is retryable", req: req(), status: 429, body: `{}`, wantErr: "Unavailable", wantRetry: true, wantSent: true},
		{name: "error - a 503 is retryable", req: req(), status: 503, body: `x`, wantErr: "Unavailable", wantRetry: true, wantSent: true},
		{name: "error - a 401 rejects the route", req: req(), status: 401, body: `{}`, wantErr: RouteRejectedType, wantSent: true},
		{name: "error - another model served", req: req(), body: strings.Replace(ok, "meta/llama-4-2025-08-07", "other", 1), wantErr: "ModelMismatch", wantSent: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var path, auth string
			var hit bool
			api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hit, path, auth = true, r.URL.Path, r.Header.Get("Authorization")
				w.WriteHeader(max(tt.status, http.StatusOK))
				_, _ = io.WriteString(w, tt.body) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			defer api.Close()
			o, err := newOpenAICompatible("router", api.URL+"/api/v1/", time.Second, api.Client())
			if err != nil {
				t.Fatal(err)
			}

			got, err := o.CallModel(t.Context(), "from-file", tt.req)
			if hit != tt.wantSent {
				t.Fatalf("the API was reached: %t, want %t", hit, tt.wantSent)
			}
			if hit {
				if path != "/api/v1/chat/completions" {
					t.Errorf("got path %s, want /api/v1/chat/completions", path)
				}
				if auth != "Bearer from-file" {
					t.Errorf("got Authorization %q, want the key as a bearer token", auth)
				}
			}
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
			want := &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "meta/llama-4-2025-08-07"}, Usage: &pb.Usage{InputTokens: 10, OutputTokens: 2}}
			if !proto.Equal(got, want) {
				t.Errorf("got %v, want %v", got, want)
			}
		})
	}
}

func TestOpenAICompatible_redirectIsNotFollowed(t *testing.T) {
	for _, code := range []int{http.StatusMovedPermanently, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			var leaked string
			elsewhere := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				leaked = r.Header.Get("Authorization")
			}))
			defer elsewhere.Close()
			api := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, elsewhere.URL+"/v1/chat/completions", code)
			}))
			defer api.Close()
			o, err := newOpenAICompatible("router", api.URL, time.Second, api.Client())
			if err != nil {
				t.Fatal(err)
			}

			_, err = o.CallModel(t.Context(), "secret-key", &pb.CallModelInput{Model: "m", Context: &pb.Context{Messages: []*pb.Message{{Role: "user", Content: "hi"}}}})
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || appErr.Type() != "Rejected" || !appErr.NonRetryable() {
				t.Fatalf("got error %v, want a non-retryable Rejected", err)
			}
			if leaked != "" {
				t.Errorf("the redirect target was sent Authorization %q", leaked)
			}
		})
	}
}
