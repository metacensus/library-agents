package agent

import (
	"bytes"
	"embed"
	"encoding/json"
	"fmt"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// Toolset is tools the Agent calls, named for what a sandbox type lists.
type Toolset struct {
	Name  string // lower case, digits and '-'
	Tools []Tool
	// ReadOnly declares that no Tool here changes the sandbox or anything
	// outside the workflow. A Reviewer's Agent may offer only such toolsets.
	// The library takes the declaration on its author's word.
	ReadOnly bool
	// InWorkflow: its Calls run in the Operant's workflow and need nothing of
	// the sidecar, so no sandbox type has to serve it.
	InWorkflow bool
}

//go:embed toolsets
var toolsets embed.FS

// load reads toolsets/<name>.json, in its order, and binds each tool to the
// call of its name.
func load(name string, calls map[string]binding) Toolset {
	data, err := toolsets.ReadFile("toolsets/" + name + ".json")
	if err != nil {
		panic(err)
	}
	var file []struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"input_schema"`
	}
	if err := json.Unmarshal(data, &file); err != nil {
		panic(err)
	}
	if len(file) != len(calls) {
		panic(fmt.Sprintf("toolset %s: %d tools, %d calls", name, len(file), len(calls)))
	}
	set := Toolset{Name: name}
	for _, t := range file {
		bind, ok := calls[t.Name]
		if !ok {
			panic(fmt.Sprintf("toolset %s: no call for %s", name, t.Name))
		}
		var schema bytes.Buffer
		_ = json.Compact(&schema, t.InputSchema) //nolint:errcheck // Unmarshal checked it
		set.Tools = append(set.Tools, bind(t.Name, t.Description, schema.String()))
	}
	return set
}

type binding func(name, description, schema string) Tool

// bind requires exactly the fields required names: a library schema's
// "required" may name more, which its activity refuses itself.
func bind[A proto.Message](call func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error), required ...protoreflect.Name) binding {
	return func(name, description, schema string) Tool {
		return newTool(name, description, schema, required, onMessage, call)
	}
}
