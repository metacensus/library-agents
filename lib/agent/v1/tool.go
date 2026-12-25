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

type Tool struct {
	Name, Description string
	Schema            string // the input's JSON Schema, an object
	Decode            func(input string) (proto.Message, error)
	// Call is workflow code. A non-retryable ApplicationError is the call's
	// error output; any other error fails the Operant, unless its lease was
	// lost during the call, which cancels ctx. An output that is a refusal sets
	// error; a nil output with a nil error is an empty success. The loop sets
	// each output's tool_call_id.
	Call func(ctx workflow.Context, s *Session, args proto.Message) (*agentv1.ToolOutput, error)
	// arg is the full name of the message New decodes to, empty in a Tool
	// built by hand.
	arg protoreflect.FullName
}

// New builds a Tool whose input decodes strictly into A, with each field in
// schema's top-level "required" present: a key of the input, under its proto or
// JSON name, and not null. New panics on a "required" that is not a list of
// strings, or names a field A lacks.
func New[A proto.Message](name, description, schema string,
	call func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error)) Tool {
	var top map[string]json.RawMessage
	_ = json.Unmarshal([]byte(schema), &top) //nolint:errcheck // Validate refuses a schema that is not an object
	var required []protoreflect.Name
	if list, ok := top["required"]; ok {
		if err := json.Unmarshal(list, &required); err != nil || required == nil {
			panic(fmt.Sprintf("tool %s: required %s is not a list of strings", name, list))
		}
	}
	return newTool(name, description, schema, required, inInput, call)
}

// presence answers whether a decoded input holds a field.
type presence func(input string, args protoreflect.Message) func(protoreflect.FieldDescriptor) bool

func inInput(input string, _ protoreflect.Message) func(protoreflect.FieldDescriptor) bool {
	var keys map[string]json.RawMessage
	_ = json.Unmarshal([]byte(input), &keys) //nolint:errcheck // protojson decoded it
	return func(f protoreflect.FieldDescriptor) bool {
		for _, key := range []string{string(f.Name()), f.JSONName()} {
			if value, ok := keys[key]; ok && string(value) != "null" {
				return true
			}
		}
		return false
	}
}

// onMessage finds an empty proto3 scalar absent.
func onMessage(_ string, args protoreflect.Message) func(protoreflect.FieldDescriptor) bool {
	return args.Has
}

func newTool[A proto.Message](name, description, schema string, required []protoreflect.Name, present presence,
	call func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error)) Tool {
	var zero A
	fields := zero.ProtoReflect().Descriptor().Fields()
	var needs []protoreflect.FieldDescriptor
	for _, field := range required {
		f := fields.ByName(field)
		if f == nil {
			f = fields.ByJSONName(string(field))
		}
		if f == nil {
			panic(fmt.Sprintf("tool %s: required %s is not a field of %s", name, field, zero.ProtoReflect().Descriptor().FullName()))
		}
		needs = append(needs, f)
	}
	return Tool{
		Name: name, Description: description, Schema: schema, arg: zero.ProtoReflect().Descriptor().FullName(),
		Decode: func(input string) (proto.Message, error) {
			args := zero.ProtoReflect().New()
			if err := protojson.Unmarshal([]byte(input), args.Interface()); err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			has := present(input, args)
			for i, f := range needs {
				if !has(f) {
					return nil, fmt.Errorf("%s needs %s", name, required[i])
				}
			}
			return args.Interface(), nil
		},
		Call: func(ctx workflow.Context, s *Session, args proto.Message) (*agentv1.ToolOutput, error) {
			return call(ctx, s, args.(A))
		},
	}
}

func (t Tool) validate() error {
	switch {
	case t.Name == "":
		return errors.New("no name")
	case t.Name == "skill", t.Name == "finish", t.Name == "quit":
		return errors.New("named for the Operant's own tool")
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
