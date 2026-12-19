package agent

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func libraryTool(t *testing.T, name string) Tool {
	t.Helper()
	for _, tool := range slices.Concat(Command.Tools, Filesystem.Tools) {
		if tool.Name == name {
			return tool
		}
	}
	t.Fatalf("no library tool %s", name)
	return Tool{}
}

func TestTool_Decode(t *testing.T) {
	tests := []struct {
		name    string
		tool    string
		input   string
		want    proto.Message
		wantErr string
	}{
		{name: "error - malformed JSON", tool: "run", input: `{"command":`, wantErr: "run: "},
		{name: "error - an unknown field", tool: "run", input: `{"command":"ls","shell":"zsh"}`, wantErr: "unknown field"},
		{name: "error - a value of the wrong type", tool: "run", input: `{"command":"ls","wait":"soon"}`, wantErr: "run: "},
		{name: "error - run without a command", tool: "run", input: `{"wait":5}`, wantErr: "run needs command"},
		{name: "error - output without a process", tool: "output", input: `{"tail":5}`, wantErr: "output needs process"},
		{name: "error - send without a process", tool: "send", input: `{"input":"y"}`, wantErr: "send needs process"},
		{name: "error - stop without a process", tool: "stop", input: `{}`, wantErr: "stop needs process"},
		{name: "error - processes with a field", tool: "processes", input: `{"process":"p1"}`, wantErr: "unknown field"},
		{name: "error - read without a path", tool: "read", input: `{"offset":2}`, wantErr: "read needs path"},
		{name: "error - search without a pattern", tool: "search", input: `{"path":"lib"}`, wantErr: "search needs pattern"},
		{name: "error - write without content", tool: "write", input: `{"path":"a.go"}`, wantErr: "write needs content"},
		{name: "error - edit without new", tool: "edit", input: `{"path":"a.go","old":"x"}`, wantErr: "edit needs new"},
		{
			name: "success - run", tool: "run", input: `{"command":"ls","wait":5,"env":{"A":"1"}}`,
			want: &sandboxv1.RunArgs{Command: "ls", Wait: proto.Uint32(5), Env: map[string]string{"A": "1"}},
		},
		{name: "success - output", tool: "output", input: `{"process":"p1","since":3}`, want: &sandboxv1.OutputArgs{Process: "p1", Since: proto.Int64(3)}},
		{name: "success - send", tool: "send", input: `{"process":"p1","input":"y\n","eof":true}`, want: &sandboxv1.SendArgs{Process: "p1", Input: "y\n", Eof: true}},
		{name: "success - stop", tool: "stop", input: `{"process":"p1","signal":"kill"}`, want: &sandboxv1.StopArgs{Process: "p1", Signal: "kill"}},
		{name: "success - processes", tool: "processes", input: `{}`, want: &emptypb.Empty{}},
		{name: "success - read", tool: "read", input: `{"path":"a.go","offset":2,"limit":10}`, want: &sandboxv1.ReadArgs{Path: "a.go", Offset: 2, Limit: 10}},
		{name: "success - list without a path", tool: "list", input: `{}`, want: &sandboxv1.ListArgs{}},
		{
			name: "success - search", tool: "search", input: `{"pattern":"a.b","path":"lib","glob":"*.go","literal":true,"ignore_case":true,"context":2}`,
			want: &sandboxv1.SearchArgs{Pattern: "a.b", Path: "lib", Glob: "*.go", Literal: true, IgnoreCase: true, Context: 2},
		},
		{name: "success - write with empty content", tool: "write", input: `{"path":"a.go","content":""}`, want: &sandboxv1.WriteArgs{Path: "a.go", Content: proto.String("")}},
		{
			name: "success - edit without old, which edit refuses itself", tool: "edit", input: `{"path":"a.go","new":"y"}`,
			want: &sandboxv1.EditArgs{Path: "a.go", New: proto.String("y")},
		},
		{
			name: "success - edit with an empty new", tool: "edit", input: `{"path":"a.go","old":"x","new":"","all":true}`,
			want: &sandboxv1.EditArgs{Path: "a.go", Old: "x", New: proto.String(""), All: true},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := libraryTool(t, tt.tool).Decode(tt.input)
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

func TestTool_Decode_librarySchemas(t *testing.T) {
	sample := map[string]any{"string": "x", "integer": 1, "boolean": true, "object": map[string]any{}}
	// edit refuses an empty old itself, typed and naming the fix.
	refusedByTool := map[string]string{"edit": "old"}
	for _, tool := range slices.Concat(Command.Tools, Filesystem.Tools) {
		t.Run(tool.Name, func(t *testing.T) {
			var schema struct {
				Properties map[string]struct{ Type string } `json:"properties"`
				Required   []string                         `json:"required"`
			}
			if err := json.Unmarshal([]byte(tool.Schema), &schema); err != nil {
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
				return tool.Decode(string(data))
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
				if _, err := decodes(without); err == nil && refusedByTool[tool.Name] != name {
					t.Errorf("decoded without required %s", name)
				}
			}
		})
	}
}

func TestNew_badRequired(t *testing.T) {
	tests := []struct{ name, required, wantPanic string }{
		{"error - a string", `"path"`, `required "path" is not a list of strings`},
		{"error - a list of numbers", `[1]`, "required [1] is not a list of strings"},
		{"error - null", `null`, "required null is not a list of strings"},
		{"error - a field the input lacks", `["file"]`, "required file is not a field of sandbox.v1.ReadArgs"},
		{"success - an empty list", `[]`, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				got := recover()
				if tt.wantPanic == "" && got != nil || !strings.Contains(fmt.Sprint(got), tt.wantPanic) {
					t.Errorf("panicked %v, want %q", got, tt.wantPanic)
				}
			}()
			New("read", "", `{"type":"object","required":`+tt.required+`}`,
				func(workflow.Context, *Session, *sandboxv1.ReadArgs) (*agentv1.ToolOutput, error) { return nil, nil })
		})
	}
}

// requiring is a Tool named take, over A, whose schema requires field.
func requiring[A proto.Message](field string) Tool {
	return New("take", "", `{"type":"object","required":["`+field+`"]}`,
		func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error) { return nil, nil })
}

func TestNew_Decode(t *testing.T) {
	pattern, list := requiring[*sandboxv1.SearchArgs]("pattern"), requiring[*agentv1.Message]("tool_calls")
	tests := []struct {
		name    string
		tool    Tool
		input   string
		want    proto.Message
		wantErr string
	}{
		{name: "error - an unknown field", tool: pattern, input: `{"pattern":"a","mode":"r"}`, wantErr: "unknown field"},
		{name: "error - a required key absent", tool: pattern, input: `{"path":"lib"}`, wantErr: "take needs pattern"},
		{name: "error - a required key null", tool: pattern, input: `{"pattern":null}`, wantErr: "take needs pattern"},
		{name: "error - a required list null", tool: list, input: `{"tool_calls":null}`, wantErr: "take needs tool_calls"},
		{name: "success - an empty string", tool: pattern, input: `{"pattern":""}`, want: &sandboxv1.SearchArgs{}},
		{name: "success - 0", tool: requiring[*sandboxv1.SearchArgs]("context"), input: `{"context": 0}`, want: &sandboxv1.SearchArgs{}},
		{name: "success - false", tool: requiring[*sandboxv1.SearchArgs]("literal"), input: `{"literal":false}`, want: &sandboxv1.SearchArgs{}},
		{name: "success - an empty list", tool: list, input: `{"tool_calls":[]}`, want: &agentv1.Message{}},
		{name: "success - a proto name sent under its JSON name", tool: list, input: `{"toolCalls":[]}`, want: &agentv1.Message{}},
		{name: "success - a JSON name sent under its proto name", tool: requiring[*agentv1.Message]("toolCalls"), input: `{"tool_calls":[]}`, want: &agentv1.Message{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.tool.Decode(tt.input)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil || !proto.Equal(got, tt.want) {
				t.Errorf("got %v, %v; want %v", got, err, tt.want)
			}
		})
	}
}
