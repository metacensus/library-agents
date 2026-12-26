package agent

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

// heldImage is a tool output whose image is raw bytes, base64 4*ceil(raw/3).
func heldImage(raw int) *agentv1.Message {
	return &agentv1.Message{Role: "tool", ToolOutputs: []*agentv1.ToolOutput{{Image: &agentv1.Image{Data: make([]byte, raw)}}}}
}

func TestRead_image(t *testing.T) {
	png := &sandboxv1.Image{MediaType: "image/png", Width: 924, Height: 1307, Data: bytes.Repeat([]byte{1}, 3000)}
	status := "[image image/png 924x1307, 3000 bytes]"
	tests := []struct {
		name       string
		model      string
		held       []*agentv1.Message
		result     *sandboxv1.ReadResult
		wantLimits *sandboxv1.ImageLimits
		// wantLeft is the ReadInput's imageBudgetLeft; a case without wantLimits
		// makes no call.
		wantLeft uint32
		want     *agentv1.ToolOutput
		wantErr  string
	}{
		{
			name: "success - a context holding no image passes the whole budget", model: "claude-sonnet-5-5",
			result:     &sandboxv1.ReadResult{Output: status, Image: png},
			wantLimits: &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}, wantLeft: 491520,
			want: &agentv1.ToolOutput{Output: status, Image: &agentv1.Image{MediaType: "image/png", Width: 924, Height: 1307, Data: png.GetData()}},
		},
		{
			name: "error - an image past what is left", model: "claude-sonnet-5-5",
			held:       []*agentv1.Message{heldImage(366000)},
			result:     &sandboxv1.ReadResult{Output: status, Image: png},
			wantLimits: &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}, wantLeft: 3520,
			wantErr: "image budget exceeded: this context holds 488000 of 491520 base64 bytes of images and this one adds 4000; read the text with run instead (pdftotext for a PDF)",
		},
		{
			name: "error - images held across messages and outputs count together", model: "claude-sonnet-5-5",
			held:       []*agentv1.Message{heldImage(183000), {Role: "user", Content: "go on"}, heldImage(183000)},
			result:     &sandboxv1.ReadResult{Output: status, Image: png},
			wantLimits: &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}, wantLeft: 3520,
			wantErr: "holds 488000 of 491520",
		},
		{
			name: "success - an image that fills what is left exactly", model: "claude-sonnet-4-6",
			held:       []*agentv1.Message{heldImage(365640)},
			result:     &sandboxv1.ReadResult{Output: status, Image: png},
			wantLimits: &sandboxv1.ImageLimits{LongEdge: 1568, VisualTokens: 1568}, wantLeft: 4000,
			want: &agentv1.ToolOutput{Output: status, Image: &agentv1.Image{MediaType: "image/png", Width: 924, Height: 1307, Data: png.GetData()}},
		},
		{
			name: "success - text carries no image", model: "claude-sonnet-5-5",
			held:       []*agentv1.Message{heldImage(368637)},
			result:     &sandboxv1.ReadResult{Output: "package a"},
			wantLimits: &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}, wantLeft: 4,
			want: &agentv1.ToolOutput{Output: "package a"},
		},
		{
			name: "error - a context holding the whole budget refuses before the sidecar's call", model: "claude-sonnet-5-5",
			held:    []*agentv1.Message{heldImage(368640)},
			wantErr: "image budget exceeded: this context holds 491520 of 491520 base64 bytes of images; read the text with run instead (pdftotext for a PDF)",
		},
	}
	for _, set := range []Toolset{Filesystem, FilesystemRead} {
		read := pick(set, "read")[0]
		for _, tt := range tests {
			t.Run(set.Name+"/"+tt.name, func(t *testing.T) {
				env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
				files := sandboxmocks.NewMockFilesActivities(t)
				sandboxv1.RegisterFilesActivities(env, files)
				if tt.wantLimits != nil {
					files.EXPECT().Read(mock.Anything, equals(&sandboxv1.ReadInput{Args: &sandboxv1.ReadArgs{Path: "a.png"}, ImageLimits: tt.wantLimits, ImageBudgetLeft: tt.wantLeft})).
						Run(onQueue[*sandboxv1.ReadInput](t)).Return(tt.result, nil).Once()
				}

				var got *agentv1.ToolOutput
				var callErr error
				env.ExecuteWorkflow(func(ctx workflow.Context) error {
					s := NewSession(&sandboxv1.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}, map[string]*anypb.Any{})
					s.Model, s.Context = tt.model, &agentv1.Context{Messages: tt.held}
					got, callErr = read.Call(ctx, s, &sandboxv1.ReadArgs{Path: "a.png"})
					return nil
				})
				if err := env.GetWorkflowError(); err != nil {
					t.Fatal(err)
				}
				if tt.wantErr != "" {
					var app *temporal.ApplicationError
					if !errors.As(callErr, &app) || !app.NonRetryable() || app.Type() != "CODE_FAILED_PRECONDITION" || !strings.Contains(app.Message(), tt.wantErr) {
						t.Fatalf("want a non-retryable CODE_FAILED_PRECONDITION containing %q, got %v", tt.wantErr, callErr)
					}
					if got != nil {
						t.Errorf("a refused read answered %v", got)
					}
					return
				}
				if callErr != nil || !proto.Equal(got, tt.want) {
					t.Fatalf("read answered %v, %v; want %v", got, callErr, tt.want)
				}
			})
		}
	}
}
