package agent

import (
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/option"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func TestNewOpenRouter(t *testing.T) {
	p := NewOpenRouter()
	if p.Name() != "openrouter" {
		t.Errorf("got name %q, want openrouter", p.Name())
	}
	opts := p.client.Options
	cfg := reflect.New(reflect.ValueOf(opts[0]).MethodByName("Apply").Type().In(0).Elem())
	for _, o := range opts {
		if err, _ := reflect.ValueOf(o).MethodByName("Apply").Call([]reflect.Value{cfg})[0].Interface().(error); err != nil {
			t.Fatal(err)
		}
	}
	if got := cfg.Elem().FieldByName("BaseURL").Interface().(*url.URL).String(); got != "https://openrouter.ai/api/" {
		t.Errorf("got base URL %q, want https://openrouter.ai/api/", got)
	}
}

func TestOpenRouter_CallModel(t *testing.T) {
	const served = `"model": "anthropic/claude-opus-5.5"`
	tests := []struct {
		name      string
		model     string
		wantSent  string
		status    int
		reply     string
		want      *pb.CallModelOutput
		wantErr   string
		wantRetry bool
	}{
		{
			name:  "success - a reply under OpenRouter's model id",
			model: "anthropic/claude-opus-5.5",
			reply: `{"usage": {"input_tokens": 10, "output_tokens": 3}, ` + served + `, "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`,
			want:  &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "anthropic/claude-opus-5.5"}, Usage: &pb.Usage{InputTokens: 10, OutputTokens: 3}},
		},
		{
			name:  "success - a reply under Anthropic's id for the model",
			model: "anthropic/claude-opus-5.5",
			reply: `{"model": "claude-opus-5-5-20261015", "stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "toolu_9", "name": "run", "input": {"command": "ls"}}]}`,
			want: &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", ToolCalls: []*pb.ToolCall{
				{Id: "toolu_9", Name: "run", Input: `{"command": "ls"}`},
			}}, Served: &pb.Served{Model: "claude-opus-5-5-20261015"}, Usage: &pb.Usage{}},
		},
		{
			name:     "success - a maker's id is sent as OpenRouter spells it",
			model:    "claude-opus-5-5",
			wantSent: "anthropic/claude-opus-5.5",
			reply:    `{"model": "anthropic/claude-opus-5.5", "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`,
			want:     &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "anthropic/claude-opus-5.5"}, Usage: &pb.Usage{}},
		},
		{
			name:    "error - another model served is a mismatch",
			model:   "anthropic/claude-opus-5.5",
			reply:   `{"model": "openai/gpt-5", "stop_reason": "end_turn", "content": []}`,
			wantErr: "ModelMismatch",
		},
		{
			name:    "error - a key at its limit fails at once as a spent budget, with 402",
			model:   "anthropic/claude-opus-5.5",
			status:  http.StatusPaymentRequired,
			reply:   `{"error": {"code": 402, "message": "Key limit exceeded", "metadata": {"limit_source": "openrouter_key_limit"}}}`,
			wantErr: "SpendLimit",
		},
		{
			name:    "error - a key at its limit fails at once as a spent budget, with 403",
			model:   "anthropic/claude-opus-5.5",
			status:  http.StatusForbidden,
			reply:   `{"type": "error", "error": {"type": "permission_error", "message": "Key limit exceeded", "metadata": {"limit_source": "openrouter_key_limit"}}}`,
			wantErr: "SpendLimit",
		},
		{
			name:    "error - another 403 is a rejected route",
			model:   "anthropic/claude-opus-5.5",
			status:  http.StatusForbidden,
			reply:   `{"error": {"code": 403, "message": "model not allowed", "metadata": {"limit_source": "guardrail"}}}`,
			wantErr: RouteRejectedType,
		},
		{
			name:      "error - a rate limit retries",
			model:     "anthropic/claude-opus-5.5",
			status:    http.StatusTooManyRequests,
			reply:     `{"error": {"code": 429, "message": "slow down"}}`,
			wantErr:   "Unavailable",
			wantRetry: true,
		},
		{
			name:    "error - a refused key is a rejected route",
			model:   "anthropic/claude-opus-5.5",
			status:  http.StatusUnauthorized,
			reply:   `{"error": {"code": 401, "message": "No auth credentials found"}}`,
			wantErr: RouteRejectedType,
		},
		{
			name:    "error - an unknown model is a rejected route",
			model:   "anthropic/claude-opus-5.5",
			status:  http.StatusNotFound,
			reply:   `{"error": {"code": 404, "message": "No endpoints found"}}`,
			wantErr: RouteRejectedType,
		},
		{
			name:      "error - an upstream failure is unavailable",
			model:     "anthropic/claude-opus-5.5",
			status:    http.StatusBadGateway,
			reply:     `{"error": {"code": 502, "message": "upstream"}}`,
			wantErr:   "Unavailable",
			wantRetry: true,
		},
		{
			name:    "error - a bad request is rejected",
			model:   "anthropic/claude-opus-5.5",
			status:  http.StatusBadRequest,
			reply:   `{"error": {"code": 400, "message": "bad"}}`,
			wantErr: "Rejected",
		},
	}
	// The key given each call is the only one sent: none comes from the environment.
	t.Setenv("ANTHROPIC_API_KEY", "from-env")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "from-env")
	t.Setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:1")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var path, auth, apiKey string
			var sent map[string]any
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path, auth, apiKey = r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("X-Api-Key")
				if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
					t.Errorf("decode the request: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(cmp.Or(tt.status, http.StatusOK))
				_, _ = io.WriteString(w, tt.reply) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			defer api.Close()
			// What the endpoint is given, as the real one is built but for the base URL.
			p := newOpenRouter(time.Second, option.WithBaseURL(api.URL+"/api"))

			req := everyRoleOn(tt.model)
			got, err := p.CallModel(t.Context(), "or-key", req)

			if path != "/api/v1/messages" {
				t.Errorf("got path %q, want /api/v1/messages", path)
			}
			if auth != "Bearer or-key" || apiKey != "" {
				t.Errorf("got authorization %q and key %q, want the bearer alone", auth, apiKey)
			}
			wantPin := map[string]any{"order": []any{"anthropic"}, "allow_fallbacks": false}
			if !reflect.DeepEqual(sent["provider"], wantPin) {
				t.Errorf("got provider %v, want %v", sent["provider"], wantPin)
			}
			if want := cmp.Or(tt.wantSent, tt.model); sent["model"] != want {
				t.Errorf("got model %v, want %s", sent["model"], want)
			}
			for _, field := range []string{"tool_choice", "thinking", "temperature"} {
				if _, ok := sent[field]; ok {
					t.Errorf("the request sets %s, which the Claude 5.5 models refuse", field)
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
			if !proto.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// TestOpenRouter_CallModel_transport holds that a connection dropped mid-call
// and a call outliving its own timeout are each Unavailable, and retryable.
func TestOpenRouter_CallModel_transport(t *testing.T) {
	tests := []struct {
		name    string
		handler http.HandlerFunc
		timeout bool
	}{
		{
			name: "a dropped connection",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Errorf("hijack the connection: %v", err)
					return
				}
				_ = conn.Close()
			},
		},
		{
			name: "the call's own timeout",
			handler: func(_ http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body) //nolint:errcheck // reading the body lets the server see the client hang up
				<-r.Context().Done()
			},
			timeout: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := httptest.NewServer(tt.handler)
			defer api.Close()
			p := newOpenRouter(100*time.Millisecond, option.WithBaseURL(api.URL+"/api"))

			_, err := p.CallModel(t.Context(), "or-key", everyRoleOn("anthropic/claude-opus-5.5"))

			if tt.timeout {
				var netErr net.Error
				if !errors.As(err, &netErr) || !netErr.Timeout() {
					t.Fatalf("got error %v, want the call's timeout as its cause", err)
				}
			}
			var appErr *temporal.ApplicationError
			if !errors.As(err, &appErr) || appErr.Type() != "Unavailable" || appErr.NonRetryable() {
				t.Fatalf("got error %v, want one of type Unavailable, retryable", err)
			}
		})
	}
}

func TestImageLimits_openRouter(t *testing.T) {
	standard := &sandboxv1.ImageLimits{LongEdge: 1568, VisualTokens: 1568}
	high := &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}
	for model, want := range map[string]*sandboxv1.ImageLimits{
		"anthropic/claude-opus-5.5":     high,
		"anthropic/claude-sonnet-5.5":   high,
		"anthropic/claude-sonnet-4.6":   standard,
		"anthropic/claude-haiku-4.5":    standard,
		"openai/gpt-5":                  standard,
		"anthropic/claude-opus-5.5-xyz": standard,
	} {
		if got := imageLimits("openrouter", model); !proto.Equal(got, want) {
			t.Errorf("imageLimits(openrouter, %q) = %v, want %v", model, got, want)
		}
	}
}

func TestOpenRouterModel(t *testing.T) {
	tests := map[string]string{
		"claude-opus-5-5":            "anthropic/claude-opus-5.5",
		"claude-sonnet-5-5-20261015": "anthropic/claude-sonnet-5.5-20261015",
		"anthropic/claude-opus-5.5":  "anthropic/claude-opus-5.5",
		"claude-opus-4":              "anthropic/claude-opus-4",
		"claude-sonnet-4-20250514":   "anthropic/claude-sonnet-4-20250514",
		"openai/gpt-5":               "openai/gpt-5",
	}
	for model, want := range tests {
		if got := openRouterModel(model); got != want {
			t.Errorf("openRouterModel(%q) = %q, want %q", model, got, want)
		}
	}
}

func TestOpenRouter_CallModel_zdr(t *testing.T) {
	ok := func(provider string) string {
		return `{"model": "anthropic/claude-opus-5.5", ` + provider + `"stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`
	}
	tests := []struct {
		name     string
		endpoint string
		reply    string
		wantTag  string
		wantErr  bool
		wantAt   string // Served.endpoint, as the reply spells it
	}{
		{name: "success - the route's endpoint served it", endpoint: "google-vertex", reply: ok(`"provider": "Google Vertex", `), wantTag: "google-vertex", wantAt: "Google Vertex"},
		{name: "success - anthropic where the route names no endpoint", reply: ok(`"provider": "Anthropic", `), wantTag: "anthropic", wantAt: "Anthropic"},
		{name: "error - another endpoint served it", endpoint: "google-vertex", reply: ok(`"provider": "Amazon Bedrock", `), wantTag: "google-vertex", wantErr: true},
		{name: "error - the reply names no endpoint", reply: ok(""), wantTag: "anthropic", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sent map[string]any
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
					t.Errorf("decode the request: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, tt.reply) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			defer api.Close()
			p := newOpenRouter(time.Second, option.WithBaseURL(api.URL+"/api"))

			req := everyRoleOn("claude-opus-5-5")
			req.Endpoint, req.Zdr = tt.endpoint, true
			got, err := p.CallModel(t.Context(), "or-key", req)

			want := map[string]any{"order": []any{tt.wantTag}, "only": []any{tt.wantTag}, "allow_fallbacks": false, "zdr": true, "data_collection": "deny"}
			if !reflect.DeepEqual(sent["provider"], want) {
				t.Errorf("got provider %v, want %v", sent["provider"], want)
			}
			var appErr *temporal.ApplicationError
			switch {
			case tt.wantErr && (!errors.As(err, &appErr) || appErr.Type() != "ModelMismatch" || !appErr.NonRetryable()):
				t.Errorf("got error %v, want non-retryable ModelMismatch", err)
			case !tt.wantErr && err != nil:
				t.Error(err)
			case !tt.wantErr && got.GetServed().GetEndpoint() != tt.wantAt:
				t.Errorf("got served endpoint %q, want %q", got.GetServed().GetEndpoint(), tt.wantAt)
			}
		})
	}
}

// A call of a route with no zdr sends the pin it always has, whatever endpoint the route names.
func TestOpenRouter_CallModel_noZdr(t *testing.T) {
	var sent map[string]any
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&sent) //nolint:errcheck // the assertion below fails on a missing body
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model": "anthropic/claude-opus-5.5", "stop_reason": "end_turn", "content": []}`) //nolint:errcheck // a client that cannot read the reply fails on its side
	}))
	defer api.Close()
	req := everyRoleOn("claude-opus-5-5")
	req.Endpoint = "google-vertex"
	if _, err := newOpenRouter(time.Second, option.WithBaseURL(api.URL+"/api")).CallModel(t.Context(), "or-key", req); err != nil {
		t.Fatal(err)
	}
	if want := map[string]any{"order": []any{"anthropic"}, "allow_fallbacks": false}; !reflect.DeepEqual(sent["provider"], want) {
		t.Errorf("got provider %v, want %v", sent["provider"], want)
	}
}

func TestNewOpenRouterAs(t *testing.T) {
	p, err := NewOpenRouterAs("openrouter-restricted")
	if err != nil {
		t.Fatal(err)
	}
	if p.Name() != "openrouter-restricted" {
		t.Errorf("got name %q", p.Name())
	}
	for _, name := range []string{"openrouter", "openrouterx", "openrouter-", "other", "openrouter-a b"} {
		if _, err := NewOpenRouterAs(name); err == nil {
			t.Errorf("NewOpenRouterAs(%q) succeeded", name)
		}
	}
	if got := imageLimits("openrouter-restricted", "anthropic/claude-opus-5.5"); got.GetLongEdge() != 2576 {
		t.Errorf("a second key's image limits are %v, want the high tier", got)
	}
}
