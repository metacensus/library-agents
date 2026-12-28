package operant

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// head cuts a string field at any depth, inside an Any of a known type too,
// and keeps an Any of an unknown type whole.
func TestHead(t *testing.T) {
	long := strings.Repeat("é", 600)
	cut := strings.Repeat("é", 512)
	unknown := &anypb.Any{TypeUrl: "type.googleapis.com/unknown.v1.Args", Value: []byte(long)}
	tests := []struct {
		name string
		in   proto.Message
		want proto.Message
	}{
		{
			name: "success - a string field nested in a message",
			in:   &operantv1.Subs{Subs: map[string]*operantv1.Sub{"a": {Name: long}}},
			want: &operantv1.Subs{Subs: map[string]*operantv1.Sub{"a": {Name: cut}}},
		},
		{
			name: "success - a string field inside an Any of a known type",
			in:   &operantv1.Entry{Text: long, Payload: wrapped(&sandboxv1.RunArgs{Command: long})},
			want: &operantv1.Entry{Text: cut, Payload: wrapped(&sandboxv1.RunArgs{Command: cut})},
		},
		{
			name: "success - an Any of an unknown type is kept whole",
			in:   &operantv1.Entry{Payload: unknown},
			want: &operantv1.Entry{Payload: unknown},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := proto.Clone(tt.in)
			head(got.ProtoReflect())
			if !proto.Equal(got, tt.want) {
				t.Errorf("head left %v, want %v", got, tt.want)
			}
		})
	}
}
