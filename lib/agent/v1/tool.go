package agent

import (
	"encoding/json"
	"errors"
	"fmt"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// Tool is a name, a schema, a decoder and workflow code.
type Tool struct {
	Name, Description string
	Schema            string // the input's JSON Schema, an object
	Decode            func(input string) (proto.Message, error)
	// Call is workflow code. A non-retryable ApplicationError is the call's
	// error output; any other error fails the Operant.
	Call func(ctx workflow.Context, s *Session, args proto.Message) (*agentv1.ToolOutput, error)
}

// New builds a Tool whose input decodes strictly into A, with each field in
// schema's top-level "required" present.
func New[A proto.Message](name, description, schema string,
	call func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error)) Tool {
	var top struct{ Required []protoreflect.Name }
	_ = json.Unmarshal([]byte(schema), &top) // a schema that does not parse fails at the model client
	return Tool{
		Name: name, Description: description, Schema: schema,
		Decode: func(input string) (proto.Message, error) {
			var zero A
			args := zero.ProtoReflect().New()
			if err := protojson.Unmarshal([]byte(input), args.Interface()); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			for _, field := range top.Required {
				if f := args.Descriptor().Fields().ByName(field); f == nil || !args.Has(f) {
					return nil, fmt.Errorf("%s needs %s", name, field)
				}
			}
			return args.Interface(), nil
		},
		Call: func(ctx workflow.Context, s *Session, args proto.Message) (*agentv1.ToolOutput, error) {
			return call(ctx, s, args.(A))
		},
	}
}

// validate refuses a Tool missing a part, or named for one of the Operant's.
func (t Tool) validate() error {
	switch {
	case t.Name == "":
		return errors.New("no name")
	case t.Name == "skill", t.Name == "finish", t.Name == "quit":
		return errors.New("named for the Operant's own tool")
	case t.Schema == "":
		return errors.New("no schema")
	case t.Decode == nil:
		return errors.New("no Decode")
	case t.Call == nil:
		return errors.New("no Call")
	}
	return nil
}
