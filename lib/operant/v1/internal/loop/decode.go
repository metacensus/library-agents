package loop

import (
	"fmt"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/emptypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func decode(call *agentv1.ToolCall) (proto.Message, error) {
	var args proto.Message
	var required []protoreflect.Name
	switch call.GetName() {
	case "run":
		args, required = new(sandboxv1.RunArgs), []protoreflect.Name{"command"}
	case "output":
		args, required = new(sandboxv1.OutputArgs), []protoreflect.Name{"process"}
	case "send":
		args, required = new(sandboxv1.SendArgs), []protoreflect.Name{"process"}
	case "stop":
		args, required = new(sandboxv1.StopArgs), []protoreflect.Name{"process"}
	case "processes":
		args = new(emptypb.Empty)
	case "read":
		args, required = new(sandboxv1.ReadArgs), []protoreflect.Name{"path"}
	case "list":
		args = new(sandboxv1.ListArgs)
	case "search":
		args, required = new(sandboxv1.SearchArgs), []protoreflect.Name{"pattern"}
	case "write":
		args, required = new(sandboxv1.WriteArgs), []protoreflect.Name{"path", "content"}
	case "edit":
		args, required = new(sandboxv1.EditArgs), []protoreflect.Name{"path", "new"}
	default:
		return nil, fmt.Errorf("unknown tool %q", call.GetName())
	}
	if err := protojson.Unmarshal([]byte(call.GetInput()), args); err != nil {
		return nil, fmt.Errorf("%s: %w", call.GetName(), err)
	}
	m := args.ProtoReflect()
	for _, name := range required {
		if !m.Has(m.Descriptor().Fields().ByName(name)) {
			return nil, fmt.Errorf("%s needs %s", call.GetName(), name)
		}
	}
	return args, nil
}
