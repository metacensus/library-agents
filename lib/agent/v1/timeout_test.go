package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anthropics/anthropic-sdk-go/option"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

// streamed is the events of a streaming reply: a text block, then a tool call
// whose input arrives in two pieces.
var streamed = []string{
	`{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-5-5","content":[],"stop_reason":null,"usage":{"input_tokens":1840,"cache_creation_input_tokens":512,"cache_read_input_tokens":12288,"output_tokens":1}}}`,
	`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
	`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"listing "}}`,
	`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"again"}}`,
	`{"type":"content_block_stop","index":0}`,
	`{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_2","name":"run","input":{}}}`,
	`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"command\":"}}`,
	`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"\"ls -a\"}"}}`,
	`{"type":"content_block_stop","index":1}`,
	`{"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null},"usage":{"output_tokens":212}}`,
	`{"type":"message_stop"}`,
}

// streamedOut is what the events of streamed answer.
func streamedOut() *pb.CallModelOutput {
	return &pb.CallModelOutput{Reply: &pb.Message{
		Role: "assistant", Content: "listing again",
		ToolCalls: []*pb.ToolCall{{Id: "toolu_2", Name: "run", Input: `{"command":"ls -a"}`}},
	}, Served: &pb.Served{Model: "claude-sonnet-5-5"}, Usage: &pb.Usage{InputTokens: 1840, CacheCreationInputTokens: 512, CacheReadInputTokens: 12288, OutputTokens: 212}}
}

// slowAPI answers a streaming request one event at a time, gap apart, ending
// at event end, and a request that does not stream with the whole reply as one
// message. It records each request's stream field.
func slowAPI(t *testing.T, gap time.Duration, end int, streams *[]bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Stream bool `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode the request: %v", err)
		}
		*streams = append(*streams, body.Stream)
		if !body.Stream {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"model": "claude-sonnet-5-5", "stop_reason": "end_turn", "content": [{"type": "text", "text": "done"}]}`) //nolint:errcheck // a client that cannot read the reply fails on its side
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, event := range streamed[:end] {
			select {
			case <-time.After(gap):
			case <-r.Context().Done():
				return
			}
			var head struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal([]byte(event), &head); err != nil {
				t.Errorf("decode an event: %v", err)
			}
			_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", head.Type, event) //nolint:errcheck // a client that cannot read the reply fails on its side
			w.(http.Flusher).Flush()
		}
	}))
}

func withTimeout(req *pb.CallModelInput, d time.Duration) *pb.CallModelInput {
	req = proto.Clone(req).(*pb.CallModelInput)
	req.Timeout = durationpb.New(d)
	return req
}

func TestAnthropic_CallModel_timeout(t *testing.T) {
	tests := []struct {
		name string
		// def is the provider's own bound, timeout the route's.
		def, gap time.Duration
		timeout  time.Duration
		end      int
		// wantStream is whether the request streams, and wantBeats how many events heartbeat.
		wantStream bool
		wantBeats  int
		wantErr    string
		want       *pb.CallModelOutput
	}{
		{
			name: "success - a timeout past 9 minutes streams, heartbeating for each event, and outlasts the provider's own bound",
			def:  50 * time.Millisecond, gap: 30 * time.Millisecond, timeout: 10 * time.Minute, end: len(streamed),
			wantStream: true, wantBeats: len(streamed), want: streamedOut(),
		},
		{
			name: "success - a timeout of 9 minutes is answered whole, with no heartbeat",
			def:  callTimeout, timeout: callTimeout, end: len(streamed),
			want: &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "claude-sonnet-5-5"}, Usage: &pb.Usage{}},
		},
		{
			name: "success - no timeout is the provider's own bound, answered whole",
			def:  callTimeout, end: len(streamed),
			want: &pb.CallModelOutput{Reply: &pb.Message{Role: "assistant", Content: "done"}, Served: &pb.Served{Model: "claude-sonnet-5-5"}, Usage: &pb.Usage{}},
		},
		{
			name: "error - a streaming reply that ends before its message_stop is unavailable",
			def:  time.Hour, timeout: 10 * time.Minute, end: len(streamed) - 1, wantStream: true, wantBeats: len(streamed) - 1, wantErr: "Unavailable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var streams []bool
			api := slowAPI(t, tt.gap, tt.end, &streams)
			defer api.Close()
			a := newAnthropic(tt.def, option.WithBaseURL(api.URL))
			var beats atomic.Int32
			a.beat = func(context.Context) { beats.Add(1) }
			req := everyRole()
			if tt.timeout > 0 {
				req = withTimeout(req, tt.timeout)
			}

			got, err := a.CallModel(t.Context(), "k", req)
			if tt.wantErr != "" {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != tt.wantErr || appErr.NonRetryable() {
					t.Fatalf("got error %v, want a retryable one of type %s", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if !proto.Equal(got, tt.want) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
			if len(streams) != 1 || streams[0] != tt.wantStream {
				t.Errorf("the API was sent streams %v, want one of %t", streams, tt.wantStream)
			}
			if int(beats.Load()) != tt.wantBeats {
				t.Errorf("heartbeat %d times, want %d", beats.Load(), tt.wantBeats)
			}
		})
	}
}

// A route's timeout under 9 minutes cuts a call the API never answers, whatever the provider's own bound.
func TestAnthropic_CallModel_timeoutCuts(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body) //nolint:errcheck // the request is read so its connection's close is seen
		<-r.Context().Done()
	}))
	defer api.Close()
	a := newAnthropic(time.Hour, option.WithBaseURL(api.URL))
	began := time.Now()
	_, err := a.CallModel(t.Context(), "k", withTimeout(everyRole(), 100*time.Millisecond))
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type() != "Unavailable" || appErr.NonRetryable() {
		t.Fatalf("got error %v, want a retryable Unavailable", err)
	}
	if took := time.Since(began); took > 10*time.Second {
		t.Errorf("the call ended after %s, want its 100ms timeout", took)
	}
}

// A streaming call ended by its caller's cancellation is the cancellation, not a failure another attempt answers.
func TestAnthropic_CallModel_streamCancelled(t *testing.T) {
	var streams []bool
	api := slowAPI(t, time.Hour, len(streamed), &streams)
	defer api.Close()
	a := newAnthropic(time.Hour, option.WithBaseURL(api.URL))
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := a.CallModel(ctx, "k", withTimeout(everyRole(), 10*time.Minute))
	var appErr *temporal.ApplicationError
	if err == nil || errors.As(err, &appErr) {
		t.Fatalf("got error %v, want the context's", err)
	}
}

func TestOpenAI_CallModel_timeout(t *testing.T) {
	tests := []struct {
		name    string
		def     time.Duration
		latency time.Duration
		timeout time.Duration
		wantErr bool
	}{
		{name: "success - a route's timeout outlasts the provider's own bound", def: 50 * time.Millisecond, latency: 200 * time.Millisecond, timeout: 10 * time.Minute},
		{name: "error - a route's timeout cuts a call the provider's own bound would allow", def: time.Hour, latency: time.Hour, timeout: 100 * time.Millisecond, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body) //nolint:errcheck // the request is read so its connection's close is seen
				select {
				case <-time.After(tt.latency):
				case <-r.Context().Done():
					return
				}
				_, _ = io.WriteString(w, `{"model":"gpt-5","choices":[{"finish_reason":"stop","message":{"content":"done"}}]}`) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			defer api.Close()
			req := &pb.CallModelInput{
				Model: "gpt-5", Timeout: durationpb.New(tt.timeout),
				Context: &pb.Context{Messages: []*pb.Message{{Role: "user", Content: "hi"}}},
			}
			got, err := newOpenAI(tt.def, api.URL).CallModel(t.Context(), "k", req)
			if tt.wantErr {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != "Unavailable" || appErr.NonRetryable() {
					t.Fatalf("got error %v, want a retryable Unavailable", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.GetReply().GetContent() != "done" {
				t.Errorf("got %v, want the reply done", got)
			}
		})
	}
}

func TestAttemptBound(t *testing.T) {
	tests := []struct {
		name    string
		timeout *durationpb.Duration
		want    time.Duration
	}{
		{name: "success - unset is the default", want: time.Minute},
		{name: "success - zero is the default", timeout: durationpb.New(0), want: time.Minute},
		{name: "success - a route's timeout", timeout: durationpb.New(30 * time.Minute), want: 30 * time.Minute},
		{name: "success - a timeout past the longest is the longest", timeout: durationpb.New(48 * time.Hour), want: maxCallTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := attemptBound(&pb.CallModelInput{Timeout: tt.timeout}, time.Minute); got != tt.want {
				t.Errorf("got %s, want %s", got, tt.want)
			}
		})
	}
}

// OpenRouter names the endpoint that served a streamed reply on its message_start,
// so a zdr route whose timeout is streamed holds it to the endpoint it asked for.
func TestOpenRouter_CallModel_streamZdr(t *testing.T) {
	tests := []struct {
		name     string
		provider string
		wantErr  string
		want     string
	}{
		{name: "success - the endpoint named on message_start is the one asked for", provider: "Anthropic", want: "Anthropic"},
		{name: "error - another endpoint is a mismatch", provider: "Other", wantErr: "ModelMismatch"},
		{name: "error - none named is a mismatch", wantErr: "ModelMismatch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body) //nolint:errcheck // the request is read so its connection's close is seen
				w.Header().Set("Content-Type", "text/event-stream")
				for i, event := range streamed {
					if i == 0 && tt.provider != "" {
						event = strings.Replace(event, `"type":"message","role"`, `"type":"message","provider":"`+tt.provider+`","role"`, 1)
					}
					var head struct {
						Type string `json:"type"`
					}
					if err := json.Unmarshal([]byte(event), &head); err != nil {
						t.Errorf("decode an event: %v", err)
					}
					_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", head.Type, event) //nolint:errcheck // a client that cannot read the reply fails on its side
					w.(http.Flusher).Flush()
				}
			}))
			defer api.Close()
			p := newOpenRouter(time.Second, option.WithBaseURL(api.URL+"/api"))
			p.beat = func(context.Context) {}
			req := withTimeout(everyRole(), 10*time.Minute)
			req.Zdr = true

			got, err := p.CallModel(t.Context(), "or-key", req)
			if tt.wantErr != "" {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != tt.wantErr {
					t.Fatalf("got error %v, want one of type %s", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.GetServed().GetEndpoint() != tt.want {
				t.Errorf("got endpoint %q, want %q", got.GetServed().GetEndpoint(), tt.want)
			}
		})
	}
}
