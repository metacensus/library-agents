package agent

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/option"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

func everyRole() *pb.CallModelInput {
	return &pb.CallModelInput{
		Model: "claude-sonnet-5-5",
		Context: &pb.Context{Messages: []*pb.Message{
			{Role: "system", Content: "be brief"},
			{Role: "user", Content: "list the repo"},
			{Role: "assistant", Content: "listing", ToolCalls: []*pb.ToolCall{
				{Id: "toolu_1", Name: "run", Input: `{"command":"ls"}`},
				{Id: "toolu_2", Name: "run", Input: `{}`},
			}},
			{Role: "tool", ToolOutputs: []*pb.ToolOutput{
				{ToolCallId: "toolu_1", Output: "ls: permission denied\n[exited 2]"},
				{ToolCallId: "toolu_2", Output: "run needs command", Error: true},
			}},
		}},
		Tools: &pb.Tools{Tools: []*pb.Tool{{
			Name: "run", Description: "Run a shell command",
			InputSchema: `{"type":"object","properties":{"command":{"type":"string"}},"required":["command"]}`,
		}}},
	}
}

func everyRoleOn(model string) *pb.CallModelInput {
	req := everyRole()
	req.Model = model
	return req
}

const everyRoleRequest = `{
	"model": "claude-sonnet-5-5",
	"max_tokens": 16000,
	"cache_control": {"type": "ephemeral"},
	"system": [{"type": "text", "text": "be brief"}],
	"messages": [
		{"role": "user", "content": [{"type": "text", "text": "list the repo"}]},
		{"role": "assistant", "content": [
			{"type": "text", "text": "listing"},
			{"type": "tool_use", "id": "toolu_1", "name": "run", "input": {"command": "ls"}},
			{"type": "tool_use", "id": "toolu_2", "name": "run", "input": {}}
		]},
		{"role": "user", "content": [
			{"type": "tool_result", "tool_use_id": "toolu_1", "content": [{"type": "text", "text": "ls: permission denied\n[exited 2]"}], "is_error": false},
			{"type": "tool_result", "tool_use_id": "toolu_2", "content": [{"type": "text", "text": "run needs command"}], "is_error": true}
		]}
	],
	"tools": [{"name": "run", "description": "Run a shell command", "input_schema": {
		"type": "object", "properties": {"command": {"type": "string"}}, "required": ["command"]
	}}]
}`

// sentSchema is what the API receives as a tool's input_schema.
func sentSchema(t *testing.T, schema string) (map[string]json.RawMessage, []byte, error) {
	t.Helper()
	tools, err := toTools(&pb.Tools{Tools: []*pb.Tool{{Name: "t", InputSchema: schema}}})
	if err != nil {
		return nil, nil, err
	}
	sent, err := json.Marshal(tools[0].OfTool.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]json.RawMessage
	if err := json.Unmarshal(sent, &got); err != nil {
		t.Fatal(err)
	}
	return got, sent, nil
}

// assertSchemaSent holds that every top-level keyword of schema arrives as raw
// JSON, with type "object" added where the schema had none.
func assertSchemaSent(t *testing.T, schema string) {
	t.Helper()
	got, _, err := sentSchema(t, schema)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]json.RawMessage
	if err := json.Unmarshal([]byte(schema), &want); err != nil {
		t.Fatal(err)
	}
	if _, ok := want["type"]; !ok {
		want["type"] = json.RawMessage(`"object"`)
	}
	if len(got) != len(want) {
		t.Errorf("sent %d keywords, want %d", len(got), len(want))
	}
	for k, w := range want {
		var g, wc bytes.Buffer
		if err := json.Compact(&g, got[k]); err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		if err := json.Compact(&wc, w); err != nil {
			t.Fatalf("%s: %v", k, err)
		}
		if g.String() != wc.String() {
			t.Errorf("%s: sent %s, want %s", k, g.String(), wc.String())
		}
	}
}

func TestToTools(t *testing.T) {
	tests := []struct {
		name    string
		schema  string
		wantErr string
	}{
		{name: "error - input that is not JSON", schema: "{", wantErr: "tool t"},
		{name: "error - a top-level oneOf", schema: `{"type":"object","oneOf":[{"required":["a"]}]}`, wantErr: "top-level oneOf"},
		{name: "error - a top-level anyOf", schema: `{"type":"object","anyOf":[{"required":["a"]}]}`, wantErr: "top-level anyOf"},
		{name: "error - a top-level allOf", schema: `{"type":"object","allOf":[{"required":["a"]}]}`, wantErr: "top-level allOf"},
		{name: "success - properties and required", schema: `{"type":"object","properties":{"a":{"type":"string"}},"required":["a"]}`},
		{name: "success - $defs, $ref and additionalProperties", schema: `{"type":"object","properties":{"file":{"$ref":"#/$defs/file"}},"required":["file"],"additionalProperties":false,"$defs":{"file":{"type":"string"}}}`},
		{name: "success - a top-level description", schema: `{"type":"object","description":"Where files go","properties":{"n":{"type":"integer"}}}`},
		{name: "success - an integer above 2^53 in properties", schema: `{"type":"object","properties":{"n":{"type":"integer","maximum":9007199254740993}}}`},
		{name: "success - a schema with no type", schema: `{"properties":{"a":{"type":"string"}}}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.wantErr != "" {
				_, _, err := sentSchema(t, tt.schema)
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got error %v, want one containing %q", err, tt.wantErr)
				}
				return
			}
			assertSchemaSent(t, tt.schema)
		})
	}
}

func TestToTools_stableBytes(t *testing.T) {
	schema := `{"type":"object","properties":{"a":{"type":"string"}},"required":["a"],"additionalProperties":false,"description":"d","$defs":{"x":{"type":"string"}},"title":"T"}`
	_, first, err := sentSchema(t, schema)
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		_, sent, err := sentSchema(t, schema)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(sent, first) {
			t.Fatalf("sent %s, then %s", first, sent)
		}
	}
}

func TestToTools_ownToolsets(t *testing.T) {
	offered := Def{Tools: []Toolset{Command, Filesystem}}.Offered().GetTools()
	if len(offered) == 0 {
		t.Fatal("no tools offered")
	}
	for _, tool := range offered {
		t.Run(tool.GetName(), func(t *testing.T) { assertSchemaSent(t, tool.GetInputSchema()) })
	}
}

// The SDK keeps its request config internal, so the client's options are
// applied to one through reflection, as each request applies them.
func TestNewAnthropic(t *testing.T) {
	opts := NewAnthropic().client.Options
	apply := reflect.ValueOf(opts[0]).MethodByName("Apply")
	cfg := reflect.New(apply.Type().In(0).Elem())
	for _, o := range opts {
		if err, _ := reflect.ValueOf(o).MethodByName("Apply").Call([]reflect.Value{cfg})[0].Interface().(error); err != nil {
			t.Fatal(err)
		}
	}
	client := cfg.Elem().FieldByName("HTTPClient").Interface().(*http.Client)
	if client.Timeout != maxCallTimeout {
		t.Errorf("got a client bounded at %s, want %s", client.Timeout, maxCallTimeout)
	}
	if got := NewAnthropic().timeout; got != callTimeout {
		t.Errorf("got a call bounded at %s, want %s", got, callTimeout)
	}
}

// fault is how the test API fails a request without answering it.
type fault int

const (
	none fault = iota
	dropped
	hung
)

func TestAnthropic_CallModel(t *testing.T) {
	tests := []struct {
		name         string
		req          *pb.CallModelInput
		fault        fault
		status       int
		retryAfter   string
		reply        string
		want         *pb.CallModelOutput
		wantErr      string
		wantCategory string
		wantRetry    bool
		wantDelay    time.Duration
	}{
		{
			name:    "error - a message of unknown role",
			req:     &pb.CallModelInput{Context: &pb.Context{Messages: []*pb.Message{{Role: "narrator"}}}},
			wantErr: "BadContext",
		},
		{
			name:    "error - a tool schema that is not JSON",
			req:     &pb.CallModelInput{Tools: &pb.Tools{Tools: []*pb.Tool{{Name: "run", InputSchema: "{"}}}},
			wantErr: "BadTools",
		},
		{
			name:    "error - a tool schema with a top-level oneOf",
			req:     &pb.CallModelInput{Tools: &pb.Tools{Tools: []*pb.Tool{{Name: "run", InputSchema: `{"oneOf":[]}`}}}},
			wantErr: "BadTools",
		},
		{
			name: "success - a tool_use reply carries its calls",
			req:  everyRole(),
			reply: `{"usage": {"input_tokens": 1840, "cache_creation_input_tokens": 512, "cache_read_input_tokens": 12288, "output_tokens": 212}, "model": "claude-sonnet-5-5", "stop_reason": "tool_use", "content": [
				{"type": "text", "text": "listing again"},
				{"type": "tool_use", "id": "toolu_2", "name": "run", "input": {"command":"ls -a"}}
			]}`,
			want: &pb.CallModelOutput{Reply: &pb.Message{
				Role: "assistant", Content: "listing again",
				ToolCalls: []*pb.ToolCall{{Id: "toolu_2", Name: "run", Input: `{"command":"ls -a"}`}},
			}, Served: &pb.Served{Model: "claude-sonnet-5-5"}, Usage: &pb.Usage{InputTokens: 1840, CacheCreationInputTokens: 512, CacheReadInputTokens: 12288, OutputTokens: 212}},
		},
		{
			name:  "success - an end_turn reply carries its text",
			req:   everyRole(),
			reply: `{"model": "claude-sonnet-5-5", "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`,
			want:  &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "claude-sonnet-5-5"}, Usage: &pb.Usage{}},
		},
		{
			name:  "success - a snapshot of the requested model is a match",
			req:   everyRole(),
			reply: `{"model": "claude-sonnet-5-5-20261015", "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`,
			want:  &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "claude-sonnet-5-5-20261015"}, Usage: &pb.Usage{}},
		},
		{
			name:      "error - a dropped connection is unavailable",
			req:       everyRole(),
			fault:     dropped,
			wantErr:   "Unavailable",
			wantRetry: true,
		},
		{
			name:      "error - a call without response headers times out as unavailable",
			req:       everyRole(),
			fault:     hung,
			wantErr:   "Unavailable",
			wantRetry: true,
		},
		{
			name:       "error - a rate limit retries after the API's retry-after",
			req:        everyRole(),
			status:     http.StatusTooManyRequests,
			retryAfter: "30",
			reply:      `{"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}}`,
			wantErr:    "Unavailable",
			wantRetry:  true,
			wantDelay:  30 * time.Second,
		},
		{
			name:    "error - a spent budget fails at once under its own type",
			req:     everyRole(),
			status:  http.StatusTooManyRequests,
			reply:   `{"type": "error", "error": {"type": "rate_limit_error", "message": "You have reached your API usage limits", "details": {"error_code": "enforced_spend_limit_reached"}}}`,
			wantErr: "SpendLimit",
		},
		{
			name:       "error - a rate limit with another error code retries after the API's retry-after",
			req:        everyRole(),
			status:     http.StatusTooManyRequests,
			retryAfter: "7",
			reply:      `{"type": "error", "error": {"type": "rate_limit_error", "message": "slow down", "details": {"error_code": "schema_compilation_rate_limit_exceeded"}}}`,
			wantErr:    "Unavailable",
			wantRetry:  true,
			wantDelay:  7 * time.Second,
		},
		{
			name:      "error - an overload retries on the policy's backoff",
			req:       everyRole(),
			status:    529,
			reply:     `{"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}`,
			wantErr:   "Unavailable",
			wantRetry: true,
		},
		{
			name:      "error - a proxy's 5xx without an Anthropic body retries",
			req:       everyRole(),
			status:    http.StatusBadGateway,
			reply:     "<html>Bad Gateway</html>",
			wantErr:   "Unavailable",
			wantRetry: true,
		},
		{
			name:    "error - an organization's set spend limit fails at once as a spent budget",
			req:     everyRole(),
			status:  http.StatusBadRequest,
			reply:   `{"type": "error", "error": {"type": "invalid_request_error", "message": "You have reached your specified API usage limits. You will regain access on 2027-01-01 at 00:00 UTC."}}`,
			wantErr: "SpendLimit",
		},
		{
			name:    "error - a workspace's set spend limit fails at once as a spent budget",
			req:     everyRole(),
			status:  http.StatusBadRequest,
			reply:   `{"type": "error", "error": {"type": "invalid_request_error", "message": "You have reached your specified workspace API usage limits. You will regain access on 2027-01-01 at 00:00 UTC."}}`,
			wantErr: "SpendLimit",
		},
		{
			name:    "error - a refused key is a rejected route",
			req:     everyRole(),
			status:  http.StatusUnauthorized,
			reply:   `{"type": "error", "error": {"type": "authentication_error", "message": "invalid x-api-key"}}`,
			wantErr: RouteRejectedType,
		},
		{
			name:    "error - a key without access is a rejected route",
			req:     everyRole(),
			status:  http.StatusForbidden,
			reply:   `{"type": "error", "error": {"type": "permission_error", "message": "not allowed"}}`,
			wantErr: RouteRejectedType,
		},
		{
			name:    "error - an unknown model is a rejected route",
			req:     everyRole(),
			status:  http.StatusNotFound,
			reply:   `{"type": "error", "error": {"type": "not_found_error", "message": "model: nope"}}`,
			wantErr: RouteRejectedType,
		},
		{
			name:    "error - a bad request fails at once",
			req:     everyRole(),
			status:  http.StatusBadRequest,
			reply:   `{"type": "error", "error": {"type": "invalid_request_error", "message": "prompt is too long"}}`,
			wantErr: "Rejected",
		},
		{
			name:    "error - a later model's snapshot is a mismatch",
			req:     everyRoleOn("claude-sonnet-5"),
			reply:   `{"model": "claude-sonnet-5-5-20261015", "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`,
			wantErr: "ModelMismatch",
		},
		{
			name:    "error - an empty served id is a mismatch",
			req:     everyRole(),
			reply:   `{"stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`,
			wantErr: "ModelMismatch",
		},
		{
			name:         "error - a refusal fails at once with its category",
			req:          everyRole(),
			reply:        `{"model": "claude-sonnet-5-5", "stop_reason": "refusal", "stop_details": {"type": "refusal", "category": "cyber", "explanation": "no"}, "content": []}`,
			wantErr:      "Refusal",
			wantCategory: "cyber",
		},
		{
			name:    "error - a refusal without a category fails at once",
			req:     everyRole(),
			reply:   `{"model": "claude-sonnet-5-5", "stop_reason": "refusal", "stop_details": {"type": "refusal", "category": null, "explanation": "no"}, "content": []}`,
			wantErr: "Refusal",
		},
		{
			name:    "error - a max_tokens stop fails at once",
			req:     everyRole(),
			reply:   `{"model": "claude-sonnet-5-5", "stop_reason": "max_tokens", "content": [{"type": "text", "text": "and so"}]}`,
			wantErr: "Truncated",
		},
	}
	var wantRequest map[string]any
	if err := json.Unmarshal([]byte(everyRoleRequest), &wantRequest); err != nil {
		t.Fatal(err)
	}
	// The key given each call is the only one sent: none comes from the environment.
	t.Setenv("ANTHROPIC_API_KEY", "from-env")
	t.Setenv("ANTHROPIC_AUTH_TOKEN", "from-env")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sent []any
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if key, auth := r.Header.Get("X-Api-Key"), r.Header.Get("Authorization"); key != "from-file" || auth != "" {
					t.Errorf("the API was sent key %q and authorization %q, want key from-file alone", key, auth)
				}
				var body any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode the request: %v", err)
				}
				sent = append(sent, body)
				switch tt.fault {
				case dropped:
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Errorf("hijack the connection: %v", err)
						return
					}
					_ = conn.Close()
					return
				case hung:
					<-r.Context().Done()
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				w.WriteHeader(cmp.Or(tt.status, http.StatusOK))
				_, _ = io.WriteString(w, tt.reply) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			a := newAnthropic(time.Second, option.WithBaseURL(api.URL))

			got, err := a.CallModel(t.Context(), "from-file", tt.req)
			api.Close()
			wantRequest["model"] = tt.req.GetModel()
			wantSent := []any{wantRequest}
			if tt.reply == "" && tt.fault == none {
				wantSent = nil
			}
			if !reflect.DeepEqual(sent, wantSent) {
				t.Errorf("the API was sent %v, want %v", sent, wantSent)
			}
			if tt.fault == hung {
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
					t.Errorf("got retryable %t after %s, want %t after %s",
						!appErr.NonRetryable(), appErr.NextRetryDelay(), tt.wantRetry, tt.wantDelay)
				}
				// What a workflow caller decodes, after the error crosses the wire.
				converter := temporal.GetDefaultFailureConverter()
				if !errors.As(converter.FailureToError(converter.ErrorToFailure(appErr)), &appErr) {
					t.Fatalf("got no ApplicationError back from %v", appErr)
				}
				var refusal Refusal
				if appErr.HasDetails() {
					if err := appErr.Details(&refusal); err != nil {
						t.Fatal(err)
					}
				}
				if refusal.Category != tt.wantCategory {
					t.Errorf("got category %q, want %q", refusal.Category, tt.wantCategory)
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

// TestAnthropic_CallModel_sharedPrefix holds that a second call of one Agent,
// one turn on, sends the first call's tools, system and messages as the same
// bytes, with caching asked on both.
func TestAnthropic_CallModel_sharedPrefix(t *testing.T) {
	type request struct {
		CacheControl json.RawMessage   `json:"cache_control"`
		System       json.RawMessage   `json:"system"`
		Tools        json.RawMessage   `json:"tools"`
		Messages     []json.RawMessage `json:"messages"`
	}
	var sent []request
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got request
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode the request: %v", err)
		}
		sent = append(sent, got)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model": "claude-sonnet-5-5", "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`) //nolint:errcheck // a client that cannot read the reply fails on its side
	}))
	defer api.Close()
	a := newAnthropic(time.Second, option.WithBaseURL(api.URL))

	first := everyRole()
	out, err := a.CallModel(t.Context(), "key", first)
	if err != nil {
		t.Fatal(err)
	}
	second := proto.Clone(first).(*pb.CallModelInput)
	second.Context.Messages = append(second.Context.Messages, out.GetReply(), &pb.Message{Role: "user", Content: "and again"})
	if _, err := a.CallModel(t.Context(), "key", second); err != nil {
		t.Fatal(err)
	}

	if len(sent) != 2 {
		t.Fatalf("the API was sent %d requests, want 2", len(sent))
	}
	for i, req := range sent {
		if string(req.CacheControl) != `{"type":"ephemeral"}` {
			t.Errorf("request %d asked for caching with %s, want ephemeral", i, req.CacheControl)
		}
	}
	if !bytes.Equal(sent[0].Tools, sent[1].Tools) || !bytes.Equal(sent[0].System, sent[1].System) {
		t.Errorf("tools and system differ between calls:\n%s %s\n%s %s", sent[0].Tools, sent[0].System, sent[1].Tools, sent[1].System)
	}
	if len(sent[1].Messages) <= len(sent[0].Messages) {
		t.Fatalf("the second call sent %d messages, want more than the first's %d", len(sent[1].Messages), len(sent[0].Messages))
	}
	for i, m := range sent[0].Messages {
		if !bytes.Equal(m, sent[1].Messages[i]) {
			t.Errorf("message %d differs between calls:\n%s\n%s", i, m, sent[1].Messages[i])
		}
	}
}

func TestToMessages_image(t *testing.T) {
	_, messages, err := toMessages(&pb.Context{Messages: []*pb.Message{{Role: "tool", ToolOutputs: []*pb.ToolOutput{{
		ToolCallId: "toolu_1", Output: "[image image/png 1x1, 3 bytes]",
		Image: &pb.Image{MediaType: "image/png", Width: 1, Height: 1, Data: []byte("png")},
	}}}}})
	if err != nil {
		t.Fatal(err)
	}
	sent, err := json.Marshal(messages)
	if err != nil {
		t.Fatal(err)
	}
	want := `[{"role": "user", "content": [{"type": "tool_result", "tool_use_id": "toolu_1", "is_error": false, "content": [
		{"type": "text", "text": "[image image/png 1x1, 3 bytes]"},
		{"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "cG5n"}}
	]}]}]`
	var got, wantJSON any
	if err := json.Unmarshal(sent, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(want), &wantJSON); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, wantJSON) {
		t.Errorf("sent %s, want %s", sent, want)
	}
}

func TestAnthropic_CallModel_effortAndMaxOutput(t *testing.T) {
	tests := []struct {
		name       string
		effort     string
		maxOutput  uint32
		wantEffort any
		wantMax    float64
	}{
		{name: "success - a route sets neither", wantMax: 16000},
		{name: "success - a route sets both", effort: "xhigh", maxOutput: 32000, wantEffort: "xhigh", wantMax: 32000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var sent map[string]any
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
					t.Errorf("decode the request: %v", err)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"model": "claude-sonnet-5-5", "stop_reason": "end_turn", "content": []}`) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			defer api.Close()
			req := everyRole()
			req.Effort, req.MaxOutput = tt.effort, tt.maxOutput
			if _, err := newAnthropic(time.Second, option.WithBaseURL(api.URL)).CallModel(t.Context(), "k", req); err != nil {
				t.Fatal(err)
			}
			var gotEffort any
			if oc, ok := sent["output_config"].(map[string]any); ok {
				gotEffort = oc["effort"]
			}
			if gotEffort != tt.wantEffort || sent["max_tokens"] != tt.wantMax {
				t.Errorf("sent effort %v and max_tokens %v, want %v and %v", gotEffort, sent["max_tokens"], tt.wantEffort, tt.wantMax)
			}
		})
	}
}
