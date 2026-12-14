package operant

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/structpb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// registry records the names workflows are registered under.
type registry struct{ names []string }

func (r *registry) RegisterWorkflow(any) { panic("registered without a name") }

func (r *registry) RegisterWorkflowWithOptions(_ any, options workflow.RegisterOptions) {
	r.names = append(r.names, options.Name)
}

func TestRegister(t *testing.T) {
	tests := []struct {
		name      string
		edit      func(*testOperant)
		wantPanic string
	}{
		{name: "success - registered under its name"},
		{name: "error - no name", edit: func(op *testOperant) { op.Name = "" }, wantPanic: "no name"},
		{name: "error - a definition Validate refuses", edit: func(op *testOperant) { op.Agent.Model = "" }, wantPanic: "no model"},
		{
			name:      "error - a gate that does not parse",
			edit:      func(op *testOperant) { op.Gates = append(op.Gates, Command[*agentv1.Task]("vet", "go vet {{.Scope")) },
			wantPanic: "gate vet",
		},
		{
			name:      "error - a Charter template naming a field the Charter lacks",
			edit:      func(op *testOperant) { op.Agent.Prompt.Charter = "{{.Issue}}" },
			wantPanic: "charter template",
		},
		{
			name: "error - a gate naming a field the Charter lacks",
			edit: func(op *testOperant) {
				op.Gates = append(op.Gates, Command[*agentv1.Task]("vet", "go vet {{.Package}}"))
			},
			wantPanic: "gate vet",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			op := definition()
			if tt.edit != nil {
				tt.edit(&op)
			}
			r := &registry{}
			defer func() {
				got := fmt.Sprint(recover())
				if tt.wantPanic == "" && (got != "<nil>" || len(r.names) != 1 || r.names[0] != "Test") {
					t.Errorf("panicked %s; registered %v, want [Test]", got, r.names)
				}
				if tt.wantPanic != "" && !strings.Contains(got, tt.wantPanic) {
					t.Errorf("panicked %s, want %q", got, tt.wantPanic)
				}
			}()
			Register(r, op)
		})
	}
}

// A Charter is any message: its templates reach nested and repeated fields.
func TestRegister_NestedCharter(t *testing.T) {
	def := definition().Agent
	def.Prompt.Charter = "{{range .Context.Messages}}{{.Role}}{{end}}"
	r := &registry{}
	Register(r, Operant[*agentv1.State, *agentv1.Instructions]{
		Name: "Test", Agent: def,
		Gates: []Gate[*agentv1.State]{Command[*agentv1.State]("tool", "echo {{(index .Tools.Tools 0).Name}}")},
	})
	if len(r.names) != 1 || r.names[0] != "Test" {
		t.Errorf("registered %v, want [Test]", r.names)
	}
}

// Built with descriptorpb and dynamicpb: no generated Charter has a repeated enum.
func TestRegister_RepeatedScalars(t *testing.T) {
	repeatedColors := func(number int32) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{
			Name:     proto.String("colors"),
			Number:   proto.Int32(number),
			Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
			Type:     descriptorpb.FieldDescriptorProto_TYPE_ENUM.Enum(),
			TypeName: proto.String(".test.Color"),
		}
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:    proto.String("test/charter.proto"),
		Package: proto.String("test"),
		Syntax:  proto.String("proto3"),
		EnumType: []*descriptorpb.EnumDescriptorProto{{
			Name: proto.String("Color"),
			Value: []*descriptorpb.EnumValueDescriptorProto{
				{Name: proto.String("COLOR_UNSPECIFIED"), Number: proto.Int32(0)},
				{Name: proto.String("COLOR_RED"), Number: proto.Int32(1)},
			},
		}},
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Item"), Field: []*descriptorpb.FieldDescriptorProto{repeatedColors(1)}},
			{Name: proto.String("Charter"), Field: []*descriptorpb.FieldDescriptorProto{
				repeatedColors(1),
				{
					Name:     proto.String("items"),
					Number:   proto.Int32(2),
					Label:    descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
					Type:     descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(),
					TypeName: proto.String(".test.Item"),
				},
				{Name: proto.String("names"), Number: proto.Int32(3), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
				{Name: proto.String("blobs"), Number: proto.Int32(4), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum()},
			}},
		},
	}, new(protoregistry.Files))
	if err != nil {
		t.Fatal(err)
	}
	charter := dynamicpb.NewMessage(file.Messages().ByName("Charter"))
	filled := fill(charter, map[protoreflect.FullName]bool{})

	fields := filled.Descriptor().Fields()
	for _, name := range []protoreflect.Name{"colors", "names", "blobs"} {
		if n := filled.Get(fields.ByName(name)).List().Len(); n != 1 {
			t.Errorf("%s has %d elements, want 1", name, n)
		}
	}
	items := filled.Get(fields.ByName("items")).List()
	if items.Len() != 1 {
		t.Fatalf("items has %d elements, want 1", items.Len())
	}
	item := items.Get(0).Message()
	if n := item.Get(item.Descriptor().Fields().ByName("colors")).List().Len(); n != 1 {
		t.Errorf("items[0].colors has %d elements, want 1", n)
	}
}

func TestSchema(t *testing.T) {
	tests := []struct {
		name    string
		message proto.Message
		want    string
	}{
		{
			name:    "success - strings, an enum, a nested message, a timestamp and a duration",
			message: &sandboxv1.Lease{},
			want: `{"additionalProperties":false,"properties":{
				"expiry":{"format":"date-time","type":"string"},
				"mode":{"enum":["MODE_UNSPECIFIED","MODE_READ","MODE_WRITE"],"type":"string"},
				"owner":{"additionalProperties":false,"properties":{"workflow_id":{"type":"string"}},"type":"object"},
				"renew_before":{"description":"Seconds, as 1.5s.","type":"string"},
				"sandbox_id":{"type":"string"},
				"task_queue":{"type":"string"}},"type":"object"}`,
		},
		{
			name:    "success - integers, booleans and a map",
			message: &sandboxv1.RunArgs{},
			want: `{"additionalProperties":false,"properties":{
				"background":{"type":"boolean"},
				"command":{"type":"string"},
				"cwd":{"type":"string"},
				"env":{"additionalProperties":{"type":"string"},"type":"object"},
				"interactive":{"type":"boolean"},
				"timeout":{"type":"integer"},
				"tty":{"type":"boolean"},
				"wait":{"type":"integer"}},"type":"object"}`,
		},
		{
			name:    "success - a repeated message",
			message: &agentv1.Tools{},
			want: `{"additionalProperties":false,"properties":{
				"tools":{"items":{"additionalProperties":false,"properties":{"description":{"type":"string"},"input_schema":{"type":"string"},"name":{"type":"string"}},"type":"object"},"type":"array"}},"type":"object"}`,
		},
		{
			name:    "success - a type met again on its own path is left open",
			message: &structpb.ListValue{},
			want: `{"additionalProperties":false,"properties":{
				"values":{"items":{"additionalProperties":false,"properties":{
					"bool_value":{"type":"boolean"},
					"list_value":{"type":"object"},
					"null_value":{"enum":["NULL_VALUE"],"type":"string"},
					"number_value":{"type":"number"},
					"string_value":{"type":"string"},
					"struct_value":{"additionalProperties":false,"properties":{"fields":{"additionalProperties":{"type":"object"},"type":"object"}},"type":"object"}},
					"type":"object"},"type":"array"}},"type":"object"}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := json.Marshal(schema(tt.message.ProtoReflect().Descriptor(), nil))
			if err != nil {
				t.Fatal(err)
			}
			var want bytes.Buffer
			if err := json.Compact(&want, []byte(tt.want)); err != nil {
				t.Fatal(err)
			}
			if string(got) != want.String() {
				t.Errorf("schema\n%s\nwant\n%s", got, want.String())
			}
		})
	}
}

func TestGetResult(t *testing.T) {
	tests := []struct {
		name   string
		result *operantv1.Result
		want   *Result[*agentv1.Instructions]
	}{
		{name: "success - nil until the Agent first stops"},
		{
			name:   "success - a finished Result's Output, typed",
			result: finished("done"),
			want:   &Result[*agentv1.Instructions]{Output: &agentv1.Instructions{Text: "done"}, Artifacts: []string{"/work/notes.md"}},
		},
		{
			name:   "success - a quit Result leaves Output unset",
			result: &operantv1.Result{Quit: "blocked"},
			want:   &Result[*agentv1.Instructions]{Quit: "blocked"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			value := &mocks.Value{}
			value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
				*args.Get(0).(**operantv1.Result) = tt.result
			}).Return(nil)
			c := mocks.NewClient(t)
			c.On("QueryWorkflow", mock.Anything, workflowID, "", GetResultQueryName).Return(value, nil)

			got, err := GetResult[*agentv1.Instructions](context.Background(), c, workflowID)
			if err != nil {
				t.Fatal(err)
			}
			if (got == nil) != (tt.want == nil) || got != nil && (!proto.Equal(got.Output, tt.want.Output) || got.Quit != tt.want.Quit ||
				strings.Join(got.Artifacts, ",") != strings.Join(tt.want.Artifacts, ",")) {
				t.Errorf("GetResult = %+v, want %+v", got, tt.want)
			}
		})
	}
}
