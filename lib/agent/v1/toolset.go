package agent

import (
	"bytes"
	"embed"
	"encoding/json"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

type Toolset struct{ tools []*agentv1.Tool }

//go:embed toolsets
var toolsets embed.FS

var Command, Filesystem = load("command"), load("filesystem")

func load(name string) Toolset {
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
	var set Toolset
	for _, t := range file {
		var schema bytes.Buffer
		_ = json.Compact(&schema, t.InputSchema) // Unmarshal checked it
		set.tools = append(set.tools, &agentv1.Tool{Name: t.Name, Description: t.Description, InputSchema: schema.String()})
	}
	return set
}
