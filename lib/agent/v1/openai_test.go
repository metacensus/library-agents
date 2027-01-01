package agent

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

func TestNewOpenAI(t *testing.T) {
	p := NewOpenAI()
	if p.Name() != "openai" {
		t.Errorf("got name %q, want openai", p.Name())
	}
	if p.baseURL != "https://api.openai.com" {
		t.Errorf("got base URL %q, want https://api.openai.com", p.baseURL)
	}
}

func TestOpenAI_CallModel(t *testing.T) {
	gpt := func() *pb.CallModelInput {
		req := everyRoleOn("gpt-5")
		req.Effort, req.MaxOutput = "max", 4000
		return req
	}
	wantRequest := map[string]any{
		"model":                 "gpt-5",
		"max_completion_tokens": 4000.0,
		"reasoning_effort":      "xhigh",
		"messages": []any{
			map[string]any{"role": "system", "content": "be brief"},
			map[string]any{"role": "user", "content": "list the repo"},
			map[string]any{"role": "assistant", "content": "listing", "tool_calls": []any{
				map[string]any{"id": "toolu_1", "type": "function", "function": map[string]any{"name": "run", "arguments": `{"command":"ls"}`}},
				map[string]any{"id": "toolu_2", "type": "function", "function": map[string]any{"name": "run", "arguments": `{}`}},
			}},
			map[string]any{"role": "tool", "tool_call_id": "toolu_1", "content": "ls: permission denied\n[exited 2]"},
			map[string]any{"role": "tool", "tool_call_id": "toolu_2", "content": "error: run needs command"},
		},
		"tools": []any{map[string]any{"type": "function", "function": map[string]any{
			"name": "run", "description": "Run a shell command",
			"parameters": map[string]any{"type": "object", "required": []any{"command"}, "properties": map[string]any{"command": map[string]any{"type": "string"}}},
		}}},
	}
	reply := func(model, finish, message string) string {
		return `{"model": "` + model + `", "choices": [{"finish_reason": "` + finish + `", "message": ` + message + `}],
			"usage": {"prompt_tokens": 1000, "completion_tokens": 212, "prompt_tokens_details": {"cached_tokens": 800}}}`
	}
	tests := []struct {
		name       string
		req        *pb.CallModelInput
		hung       bool
		status     int
		retryAfter string
		body       string
		want       *pb.CallModelOutput
		wantErr    string
		wantRetry  bool
		wantDelay  time.Duration
	}{
		{name: "error - a message of unknown role", req: &pb.CallModelInput{Context: &pb.Context{Messages: []*pb.Message{{Role: "narrator"}}}}, wantErr: "BadContext"},
		{name: "error - a tool schema that is not JSON", req: &pb.CallModelInput{Tools: &pb.Tools{Tools: []*pb.Tool{{Name: "run", InputSchema: "{"}}}}, wantErr: "BadTools"},
		{name: "error - a tool schema with a top-level oneOf", req: &pb.CallModelInput{Tools: &pb.Tools{Tools: []*pb.Tool{{Name: "run", InputSchema: `{"oneOf":[]}`}}}}, wantErr: "BadTools"},
		{
			name: "success - a tool_calls reply carries its calls, cached tokens apart",
			req:  gpt(),
			body: reply("gpt-5", "tool_calls", `{"content": "listing again", "tool_calls": [{"id": "call_2", "type": "function", "function": {"name": "run", "arguments": "{\"command\":\"ls -a\"}"}}]}`),
			want: &pb.CallModelOutput{Reply: &pb.Message{
				Role: "assistant", Content: "listing again", ToolCalls: []*pb.ToolCall{{Id: "call_2", Name: "run", Input: `{"command":"ls -a"}`}},
			}, Served: &pb.Served{Model: "gpt-5"}, Usage: &pb.Usage{InputTokens: 200, CacheReadInputTokens: 800, OutputTokens: 212}},
		},
		{
			name: "success - a snapshot of the requested model is a match",
			req:  gpt(),
			body: reply("gpt-5-2025-08-07", "stop", `{"content": "done"}`),
			want: &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "gpt-5-2025-08-07"},
				Usage: &pb.Usage{InputTokens: 200, CacheReadInputTokens: 800, OutputTokens: 212}},
		},
		{name: "error - another model served is a mismatch", req: gpt(), body: reply("gpt-5-mini", "stop", `{"content": "done"}`), wantErr: "ModelMismatch"},
		{name: "error - a refusal", req: gpt(), body: reply("gpt-5", "stop", `{"content": null, "refusal": "no"}`), wantErr: "Refusal"},
		{name: "error - a content filter", req: gpt(), body: reply("gpt-5", "content_filter", `{"content": null}`), wantErr: "Refusal"},
		{name: "error - a reply cut at its bound", req: gpt(), body: reply("gpt-5", "length", `{"content": "par"}`), wantErr: "Truncated"},
		{name: "error - a reply with no choice", req: gpt(), body: `{"model": "gpt-5", "choices": []}`, wantErr: "Rejected"},
		{name: "error - a 429 of spent quota", req: gpt(), status: 429, body: `{"error": {"code": "insufficient_quota", "message": "out"}}`, wantErr: SpendLimitType},
		{name: "error - a 429 of rate limit is retryable after Retry-After", req: gpt(), status: 429, retryAfter: "7", body: `{"error": {"code": "rate_limit_exceeded"}}`, wantErr: "Unavailable", wantRetry: true, wantDelay: 7 * time.Second},
		{name: "error - a 503 is retryable", req: gpt(), status: 503, body: `overloaded`, wantErr: "Unavailable", wantRetry: true},
		{name: "error - a 401 rejects the route", req: gpt(), status: 401, body: `{"error": {"code": "invalid_api_key"}}`, wantErr: RouteRejectedType},
		{name: "error - a 403 rejects the route", req: gpt(), status: 403, body: `{}`, wantErr: RouteRejectedType},
		{name: "error - a 404 rejects the route", req: gpt(), status: 404, body: `{"error": {"code": "model_not_found"}}`, wantErr: RouteRejectedType},
		{name: "error - another 4xx is rejected", req: gpt(), status: 400, body: `{"error": {"code": "unsupported_value"}}`, wantErr: "Rejected"},
		{name: "error - a call the API never answers is unavailable", req: gpt(), hung: true, wantErr: "Unavailable", wantRetry: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sent []any
			var auth string
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var got any
				if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
					t.Errorf("decode the request: %v", err)
				}
				if r.URL.Path != "/v1/chat/completions" {
					t.Errorf("got path %s, want /v1/chat/completions", r.URL.Path)
				}
				sent, auth = append(sent, got), r.Header.Get("Authorization")
				if tt.hung {
					<-r.Context().Done()
					return
				}
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				w.WriteHeader(max(tt.status, http.StatusOK))
				_, _ = io.WriteString(w, tt.body) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			o := newOpenAI(time.Second, api.URL)

			got, err := o.CallModel(t.Context(), "from-file", tt.req)
			api.Close()
			if tt.body != "" || tt.hung {
				if !reflect.DeepEqual(sent, []any{wantRequest}) {
					t.Errorf("the API was sent %v, want %v", sent, wantRequest)
				}
				if auth != "Bearer from-file" {
					t.Errorf("got Authorization %q, want the key as a bearer token", auth)
				}
			} else if sent != nil {
				t.Errorf("the API was sent %v, want nothing", sent)
			}
			if tt.hung {
				var netErr net.Error
				if !errors.As(err, &netErr) || !netErr.Timeout() {
					t.Fatalf("got error %v, want the call's timeout as its cause", err)
				}
			}
			if tt.wantErr != "" {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != tt.wantErr {
					t.Fatalf("got error %v, want one of type %s", err, tt.wantErr)
				}
				if appErr.NonRetryable() == tt.wantRetry || appErr.NextRetryDelay() != tt.wantDelay {
					t.Errorf("got retryable %t after %s, want %t after %s", !appErr.NonRetryable(), appErr.NextRetryDelay(), tt.wantRetry, tt.wantDelay)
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

func TestOpenAI_CallModel_image(t *testing.T) {
	var got struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode the request: %v", err)
		}
		_, _ = io.WriteString(w, `{"model": "gpt-5", "choices": [{"finish_reason": "stop", "message": {"content": "seen"}}]}`) //nolint:errcheck // a client that cannot read the reply fails on its side
	}))
	defer api.Close()
	req := &pb.CallModelInput{Model: "gpt-5", Context: &pb.Context{Messages: []*pb.Message{{Role: "tool", ToolOutputs: []*pb.ToolOutput{
		{ToolCallId: "c1", Output: "shot", Image: &pb.Image{MediaType: "image/png", Data: []byte("png")}},
	}}}}}
	if _, err := newOpenAI(time.Second, api.URL).CallModel(t.Context(), "k", req); err != nil {
		t.Fatal(err)
	}
	if len(got.Messages) != 2 || got.Messages[0].Role != "tool" || got.Messages[1].Role != "user" {
		t.Fatalf("got messages %+v, want the tool output then a user turn holding its image", got.Messages)
	}
	const want = `[{"type":"image_url","image_url":{"url":"data:image/png;base64,cG5n"}}]`
	if string(got.Messages[1].Content) != want {
		t.Errorf("got image turn %s, want %s", got.Messages[1].Content, want)
	}
}
