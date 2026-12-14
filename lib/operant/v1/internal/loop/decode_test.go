package loop

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

func toolCall(id, name, input string) *agentv1.ToolCall {
	return &agentv1.ToolCall{Id: id, Name: name, Input: input}
}

func TestDecode(t *testing.T) {
	tests := []struct {
		name    string
		call    *agentv1.ToolCall
		want    proto.Message
		wantErr string
	}{
		{name: "error - an unknown tool", call: toolCall("c1", "rm", `{}`), wantErr: `unknown tool "rm"`},
		{name: "error - malformed JSON", call: toolCall("c1", "run", `{"command":`), wantErr: "run: "},
		{name: "error - an unknown field", call: toolCall("c1", "run", `{"command":"ls","shell":"zsh"}`), wantErr: "unknown field"},
		{name: "error - a value of the wrong type", call: toolCall("c1", "run", `{"command":"ls","wait":"soon"}`), wantErr: "run: "},
		{name: "error - run without a command", call: toolCall("c1", "run", `{"wait":5}`), wantErr: "run needs command"},
		{name: "error - output without a process", call: toolCall("c1", "output", `{"tail":5}`), wantErr: "output needs process"},
		{name: "error - send without a process", call: toolCall("c1", "send", `{"input":"y"}`), wantErr: "send needs process"},
		{name: "error - stop without a process", call: toolCall("c1", "stop", `{}`), wantErr: "stop needs process"},
		{name: "error - processes with a field", call: toolCall("c1", "processes", `{"process":"p1"}`), wantErr: "unknown field"},
		{name: "error - read without a path", call: toolCall("c1", "read", `{"offset":2}`), wantErr: "read needs path"},
		{name: "error - search without a pattern", call: toolCall("c1", "search", `{"path":"lib"}`), wantErr: "search needs pattern"},
		{name: "error - write without content", call: toolCall("c1", "write", `{"path":"a.go"}`), wantErr: "write needs content"},
		{name: "error - edit without new", call: toolCall("c1", "edit", `{"path":"a.go","old":"x"}`), wantErr: "edit needs new"},
		{
			name: "success - run",
			call: toolCall("c1", "run", `{"command":"ls","wait":5,"env":{"A":"1"}}`),
			want: &sandboxv1.RunArgs{Command: "ls", Wait: proto.Uint32(5), Env: map[string]string{"A": "1"}},
		},
		{
			name: "success - output",
			call: toolCall("c1", "output", `{"process":"p1","since":3}`),
			want: &sandboxv1.OutputArgs{Process: "p1", Since: proto.Int64(3)},
		},
		{
			name: "success - send",
			call: toolCall("c1", "send", `{"process":"p1","input":"y\n","eof":true}`),
			want: &sandboxv1.SendArgs{Process: "p1", Input: "y\n", Eof: true},
		},
		{
			name: "success - stop",
			call: toolCall("c1", "stop", `{"process":"p1","signal":"kill"}`),
			want: &sandboxv1.StopArgs{Process: "p1", Signal: "kill"},
		},
		{name: "success - processes", call: toolCall("c1", "processes", `{}`), want: &emptypb.Empty{}},
		{
			name: "success - read",
			call: toolCall("c1", "read", `{"path":"a.go","offset":2,"limit":10}`),
			want: &sandboxv1.ReadArgs{Path: "a.go", Offset: 2, Limit: 10},
		},
		{name: "success - list without a path", call: toolCall("c1", "list", `{}`), want: &sandboxv1.ListArgs{}},
		{
			name: "success - search",
			call: toolCall("c1", "search", `{"pattern":"a.b","path":"lib","glob":"*.go","literal":true,"ignore_case":true,"context":2}`),
			want: &sandboxv1.SearchArgs{Pattern: "a.b", Path: "lib", Glob: "*.go", Literal: true, IgnoreCase: true, Context: 2},
		},
		{
			name: "success - write with empty content",
			call: toolCall("c1", "write", `{"path":"a.go","content":""}`),
			want: &sandboxv1.WriteArgs{Path: "a.go", Content: proto.String("")},
		},
		{
			name: "success - edit with an empty new",
			call: toolCall("c1", "edit", `{"path":"a.go","old":"x","new":"","all":true}`),
			want: &sandboxv1.EditArgs{Path: "a.go", Old: "x", New: proto.String(""), All: true},
		},
		{
			name: "success - edit without old, which edit refuses typed",
			call: toolCall("c1", "edit", `{"path":"a.go","new":"y"}`),
			want: &sandboxv1.EditArgs{Path: "a.go", New: proto.String("y")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decode(tt.call)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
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

// Every tool the sandbox offers decodes as its schema describes it.
func TestDecode_OfferedTools(t *testing.T) {
	sample := map[string]any{"string": "x", "integer": 1, "boolean": true, "object": map[string]any{}}
	// edit refuses an empty old itself, typed and naming the fix.
	refusedByTool := map[string]string{"edit": "old"}
	offered := agent.Def{Tools: []agent.Toolset{agent.Command, agent.Filesystem}}.Offered()
	if want := []string{"run", "output", "send", "stop", "processes", "read", "list", "search", "write", "edit"}; !slices.Equal(names(offered), want) {
		t.Errorf("offered %v, want %v", names(offered), want)
	}
	for _, tool := range offered.GetTools() {
		t.Run(tool.GetName(), func(t *testing.T) {
			var schema struct {
				Properties map[string]struct{ Type string } `json:"properties"`
				Required   []string                         `json:"required"`
			}
			if err := json.Unmarshal([]byte(tool.GetInputSchema()), &schema); err != nil {
				t.Fatal(err)
			}
			input := map[string]any{}
			for name, property := range schema.Properties {
				value, ok := sample[property.Type]
				if !ok {
					t.Fatalf("property %s has type %q", name, property.Type)
				}
				input[name] = value
			}
			decodes := func(input map[string]any) (proto.Message, error) {
				data, err := json.Marshal(input)
				if err != nil {
					t.Fatal(err)
				}
				return decode(toolCall("c1", tool.GetName(), string(data)))
			}

			args, err := decodes(input)
			if err != nil {
				t.Fatalf("every property at its type: %v", err)
			}
			fields := args.ProtoReflect().Descriptor().Fields()
			for i := range fields.Len() {
				if _, ok := schema.Properties[string(fields.Get(i).Name())]; !ok {
					t.Errorf("field %s is not a property", fields.Get(i).Name())
				}
			}
			required := map[string]any{}
			for _, name := range schema.Required {
				required[name] = input[name]
			}
			if _, err := decodes(required); err != nil {
				t.Errorf("required properties alone: %v", err)
			}
			for _, name := range schema.Required {
				without := maps.Clone(input)
				delete(without, name)
				if _, err := decodes(without); err == nil && refusedByTool[tool.GetName()] != name {
					t.Errorf("decoded without required %s", name)
				}
			}
		})
	}
}

func names(tools *agentv1.Tools) []string {
	var out []string
	for _, tool := range tools.GetTools() {
		out = append(out, tool.GetName())
	}
	return out
}
