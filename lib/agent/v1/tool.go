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
// schema's top-level "required" present. It panics when "required" names a
// field A lacks.
func New[A proto.Message](name, description, schema string,
	call func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error)) Tool {
	var zero A
	fields := zero.ProtoReflect().Descriptor().Fields()
	var top struct{ Required []protoreflect.Name }
	_ = json.Unmarshal([]byte(schema), &top) // Validate refuses a schema that does not parse
	var required []protoreflect.FieldDescriptor
	for _, field := range top.Required {
		f := fields.ByName(field)
		if f == nil {
			panic(fmt.Sprintf("tool %s: required %s is not a field of %s", name, field, zero.ProtoReflect().Descriptor().FullName()))
		}
		required = append(required, f)
	}
	return Tool{
		Name: name, Description: description, Schema: schema,
		Decode: func(input string) (proto.Message, error) {
			args := zero.ProtoReflect().New()
			if err := protojson.Unmarshal([]byte(input), args.Interface()); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			for _, f := range required {
				if !args.Has(f) {
					return nil, fmt.Errorf("%s needs %s", name, f.Name())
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
	case !isObject(t.Schema):
		return errors.New("a schema that is not a JSON object")
	case t.Decode == nil:
		return errors.New("no Decode")
	case t.Call == nil:
		return errors.New("no Call")
	}
	return nil
}

func isObject(schema string) bool {
	var object map[string]json.RawMessage
	return json.Unmarshal([]byte(schema), &object) == nil && object != nil
}
