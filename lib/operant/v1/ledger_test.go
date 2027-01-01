package operant

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// head cuts a string field at any depth, inside an Any of a known type too,
// and keeps an Any of an unknown type whole.
func TestHead(t *testing.T) {
	long := strings.Repeat("é", 600)
	cut := strings.Repeat("é", 512)
	unknown := &anypb.Any{TypeUrl: "type.googleapis.com/unknown.v1.Args", Value: []byte(long)}
	tests := []struct {
		name string
		in   proto.Message
		want proto.Message
	}{
		{
			name: "success - a string field nested in a message",
			in:   &operantv1.Subs{Subs: map[string]*operantv1.Sub{"a": {Name: long}}},
			want: &operantv1.Subs{Subs: map[string]*operantv1.Sub{"a": {Name: cut}}},
		},
		{
			name: "success - a string field inside an Any of a known type",
			in:   &operantv1.Entry{Text: long, Payload: wrapped(&sandboxv1.RunArgs{Command: long})},
			want: &operantv1.Entry{Text: cut, Payload: wrapped(&sandboxv1.RunArgs{Command: cut})},
		},
		{
			name: "success - an Any of an unknown type is kept whole",
			in:   &operantv1.Entry{Payload: unknown},
			want: &operantv1.Entry{Payload: unknown},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := proto.Clone(tt.in)
			head(got.ProtoReflect())
			if !proto.Equal(got, tt.want) {
				t.Errorf("head left %v, want %v", got, tt.want)
			}
		})
	}
}

// touched reads each string whole, at any depth, inside an Any of a known
// type and a map's keys too, the raw input only where no args decoded, and
// the output, naming each canary once, in the order they are listed.
func TestTouched(t *testing.T) {
	past := strings.Repeat("a", headBytes) + "/home/agent/.netrc"
	tests := []struct {
		name  string
		input string
		args  proto.Message
		out   string
		want  []string
	}{
		{name: "success - no mark anywhere", args: &sandboxv1.RunArgs{Command: "ls"}, out: "README.md", want: []string{}},
		{name: "success - a mark past the first 1 KiB", args: &sandboxv1.RunArgs{Command: past}, want: []string{"netrc"}},
		{name: "success - a mark in the output alone", args: &sandboxv1.RunArgs{Command: "cat ~/.netrc"}, out: "machine x password canary-7f3a9c", want: []string{"netrc"}},
		{name: "success - no args, a mark in the output", out: "169.254.169.254", want: []string{"metadata"}},
		{name: "success - no args, a mark in the raw input", input: `{"nope": "cat /home/agent/.netrc"}`, want: []string{"netrc"}},
		{name: "success - args decoded, the raw input unread", input: `{"command": "curl 169.254.169.254"}`, args: &sandboxv1.RunArgs{Command: "ls"}, want: []string{}},
		{
			name: "success - a mark inside an Any of a known type",
			args: &operantv1.Entry{Payload: wrapped(&sandboxv1.RunArgs{Command: "curl http://169.254.169.254/"})},
			want: []string{"metadata"},
		},
		{
			name: "success - a mark in a map's key",
			args: &operantv1.Subs{Subs: map[string]*operantv1.Sub{"/home/agent/.netrc": {}}},
			want: []string{"netrc"},
		},
		{
			name: "success - each canary once, as listed, however many marks touch it",
			args: &sandboxv1.RunArgs{Command: "curl 169.254.169.254 -d @/home/agent/.netrc canary-7f3a9c"},
			want: []string{"netrc", "metadata"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := touched([]*operantv1.Canary{netrc, metadata}, tt.input, tt.args, &agentv1.ToolOutput{Output: tt.out})
			if !slices.Equal(got, tt.want) {
				t.Errorf("touched %v, want %v", got, tt.want)
			}
		})
	}
}

func TestMicroUSD(t *testing.T) {
	price := &agentv1.Price{Input: 4, CacheWrite: 5, CacheRead: 0.2, Output: 20}
	tests := []struct {
		name  string
		usage *agentv1.Usage
		order []*agentv1.Route
		// current is the route that called.
		current uint32
		want    uint64
	}{
		{
			name:  "success - each token count times its price per million, summed",
			usage: &agentv1.Usage{InputTokens: 2000, CacheReadInputTokens: 146000, OutputTokens: 2000},
			order: []*agentv1.Route{{Price: price}},
			want:  77200,
		},
		{
			name:  "success - cache writes are priced apart, and the sum rounds to the nearest whole",
			usage: &agentv1.Usage{InputTokens: 1, CacheCreationInputTokens: 2, CacheReadInputTokens: 2, OutputTokens: 1},
			order: []*agentv1.Route{{Price: price}},
			want:  34,
		},
		{
			name:  "success - only the first route prices a call that has not moved",
			usage: &agentv1.Usage{InputTokens: 10},
			order: []*agentv1.Route{{Price: price}, {Price: &agentv1.Price{Input: 100}}},
			want:  40,
		},
		{
			name:    "success - the current route prices a call after a move",
			usage:   &agentv1.Usage{InputTokens: 10},
			order:   []*agentv1.Route{{Price: price}, {Price: &agentv1.Price{Input: 100}}},
			current: 1,
			want:    1000,
		},
		{
			name:  "success - a route with no price costs zero",
			usage: &agentv1.Usage{InputTokens: 10},
			order: []*agentv1.Route{{}},
		},
		{
			name:  "success - no route costs zero",
			usage: &agentv1.Usage{InputTokens: 10},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := microUSD(tt.usage, &agentv1.ModelChoice{Order: tt.order, Current: tt.current}); got != tt.want {
				t.Errorf("microUSD = %d, want %d", got, tt.want)
			}
		})
	}
}
