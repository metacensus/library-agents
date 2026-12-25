package operant

import (
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

type stop[O proto.Message] struct {
	output    O
	artifacts []string
	declined  []*operantv1.Decline
	quit      string
}

func (s *stop[O]) name() string {
	if s.quit != "" {
		return "quit"
	}
	return "finish"
}

// stopTools are the Agent's finish and quit; finish offers declined only
// where the definition reviews.
func stopTools[O proto.Message](reviews bool) []*agentv1.Tool {
	properties := map[string]any{
		"output":    schema(newMessage[O]().ProtoReflect().Descriptor(), nil),
		"artifacts": map[string]any{"type": "array", "items": map[string]any{"type": "string"}, "description": "Absolute sandbox paths. Omitted, the artifacts already delivered stand; [] names none."},
	}
	if reviews {
		decline := map[string]any{
			"type":                 "object",
			"properties":           map[string]any{"finding_id": map[string]any{"type": "string"}, "reason": map[string]any{"type": "string"}},
			"required":             []string{"finding_id", "reason"},
			"additionalProperties": false,
		}
		properties["declined"] = map[string]any{"type": "array", "items": decline, "description": "Standing findings you will not apply, each with your reason, which its reviewer reconsiders. One you do not decline is taken as addressed."}
	}
	finish, _ := json.Marshal(map[string]any{ //nolint:errcheck // a map of strings, slices and maps always marshals
		"type":       "object",
		"properties": properties,
		"required":   []string{"output"},
	})
	quit, _ := json.Marshal(map[string]any{ //nolint:errcheck // a map of strings, slices and maps always marshals
		"type":       "object",
		"properties": map[string]any{"reason": map[string]any{"type": "string"}},
		"required":   []string{"reason"},
	})
	return []*agentv1.Tool{
		{Name: "finish", Description: "Stops with your output, once its gates pass; a gate that fails returns its feedback to you. A message may wake you after: answer it by working, then finishing again.", InputSchema: string(finish)},
		{Name: "quit", Description: "Stops without an output, giving the reason the work cannot be done.", InputSchema: string(quit)},
	}
}

// decodeStop decodes a finish or quit call strictly, and answers nil for any other.
func decodeStop[O proto.Message](call *agentv1.ToolCall) (*stop[O], error) {
	dec := json.NewDecoder(strings.NewReader(call.GetInput()))
	dec.DisallowUnknownFields()
	switch call.GetName() {
	case "finish":
		var in struct {
			Output    json.RawMessage
			Artifacts []string
			Declined  []struct {
				FindingID string `json:"finding_id"`
				Reason    string `json:"reason"`
			}
		}
		if err := dec.Decode(&in); err != nil {
			return nil, fmt.Errorf("finish: %w", err)
		}
		if in.Output == nil {
			return nil, errors.New("finish needs output")
		}
		s := &stop[O]{output: newMessage[O](), artifacts: in.Artifacts}
		for _, d := range in.Declined {
			s.declined = append(s.declined, &operantv1.Decline{FindingId: d.FindingID, Reason: d.Reason})
		}
		if err := protojson.Unmarshal(in.Output, s.output); err != nil {
			return nil, fmt.Errorf("finish: output: %w", err)
		}
		for _, a := range in.Artifacts {
			if !path.IsAbs(a) {
				return nil, fmt.Errorf("finish: artifact %q is not an absolute path", a)
			}
		}
		return s, nil
	case "quit":
		var in struct{ Reason string }
		if err := dec.Decode(&in); err != nil {
			return nil, fmt.Errorf("quit: %w", err)
		}
		if in.Reason == "" {
			return nil, errors.New("quit needs reason")
		}
		return &stop[O]{quit: in.Reason}, nil
	}
	return nil, nil
}

// schema is md's JSON Schema under protojson's proto field names, a type met
// again on path, the types it is nested in, left open.
func schema(md protoreflect.MessageDescriptor, path map[protoreflect.FullName]bool) map[string]any {
	switch md.FullName() {
	case "google.protobuf.Timestamp":
		return map[string]any{"type": "string", "format": "date-time"}
	case "google.protobuf.Duration":
		return map[string]any{"type": "string", "description": "Seconds, as 1.5s."}
	}
	if path[md.FullName()] {
		return map[string]any{"type": "object"}
	}
	if path == nil {
		path = map[protoreflect.FullName]bool{}
	}
	path[md.FullName()] = true
	defer delete(path, md.FullName())
	properties := map[string]any{}
	fields := md.Fields()
	for i := range fields.Len() {
		f := fields.Get(i)
		switch {
		case f.IsMap():
			properties[string(f.Name())] = map[string]any{"type": "object", "additionalProperties": value(f.MapValue(), path)}
		case f.IsList():
			properties[string(f.Name())] = map[string]any{"type": "array", "items": value(f, path)}
		default:
			properties[string(f.Name())] = value(f, path)
		}
	}
	return map[string]any{"type": "object", "properties": properties, "additionalProperties": false}
}

func value(f protoreflect.FieldDescriptor, path map[protoreflect.FullName]bool) map[string]any {
	switch f.Kind() {
	case protoreflect.BoolKind:
		return map[string]any{"type": "boolean"}
	case protoreflect.StringKind:
		return map[string]any{"type": "string"}
	case protoreflect.BytesKind:
		return map[string]any{"type": "string", "contentEncoding": "base64"}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return map[string]any{"type": "number"}
	case protoreflect.EnumKind:
		var names []string
		values := f.Enum().Values()
		for i := range values.Len() {
			names = append(names, string(values.Get(i).Name()))
		}
		return map[string]any{"type": "string", "enum": names}
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return schema(f.Message(), path)
	default: // the integer kinds
		return map[string]any{"type": "integer"}
	}
}
