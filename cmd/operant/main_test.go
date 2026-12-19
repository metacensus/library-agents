package main

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

func TestRun(t *testing.T) {
	charter := filepath.Join(t.TempDir(), "charter.json")
	if err := os.WriteFile(charter, []byte(`{"scope": "fix #7"}`), 0o644); err != nil {
		t.Fatal(err)
	}
	notJSON := filepath.Join(t.TempDir(), "charter.yaml")
	if err := os.WriteFile(notJSON, []byte("scope: fix #7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	started := func(id *regexp.Regexp) func(*mocks.Client) {
		return func(c *mocks.Client) {
			c.On("ExecuteWorkflow", mock.Anything, mock.MatchedBy(func(o client.StartWorkflowOptions) bool {
				return id.MatchString(o.ID) && o.TaskQueue == "operant"
			}), "Author", mock.MatchedBy(func(raw converter.RawValue) bool {
				p := raw.Payload()
				return string(p.GetMetadata()[converter.MetadataEncoding]) == converter.MetadataEncodingProtoJSON && string(p.GetData()) == `{"scope": "fix #7"}`
			})).Return(&mocks.WorkflowRun{}, nil).Once()
		}
	}
	tests := []struct {
		name    string
		args    []string
		setup   func(*mocks.Client)
		want    *regexp.Regexp
		wantErr string
	}{
		{
			name:  "success - start sends the file as the Charter's JSON, under the ID given",
			args:  []string{"start", "Author", charter, "-id", "author-7"},
			setup: started(regexp.MustCompile(`^author-7$`)),
			want:  regexp.MustCompile(`^author-7\n$`),
		},
		{
			name:  "success - start names the run after the Operant and the time",
			args:  []string{"start", "Author", charter},
			setup: started(regexp.MustCompile(`^Author-\d{8}-\d{6}$`)),
			want:  regexp.MustCompile(`^Author-\d{8}-\d{6}\n$`),
		},
		{
			name: "success - result prints the Result as the worker encoded it",
			args: []string{"result", "author-7"},
			setup: func(c *mocks.Client) {
				value := &mocks.Value{}
				value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
					*args.Get(0).(*converter.RawValue) = converter.NewRawValue(&commonpb.Payload{Data: []byte(`{"quit":"blocked"}`)})
				}).Return(nil)
				c.On("QueryWorkflow", mock.Anything, "author-7", "", "GetResult").Return(value, nil).Once()
			},
			want: regexp.MustCompile(`^\{"quit":"blocked"\}\n$`),
		},
		{
			name: "success - send signals Message from the OS user to the current run",
			args: []string{"send", "author-7", "once more"},
			setup: func(c *mocks.Client) {
				c.On("SignalWorkflow", mock.Anything, "author-7", "", "Message", mock.MatchedBy(func(m *operantv1.MessageInput) bool {
					return m.GetFrom() == "alice" && m.GetText() == "once more"
				})).Return(nil).Once()
			},
			want: regexp.MustCompile(`^$`),
		},
		{
			name: "error - an ID with no running Operant",
			args: []string{"send", "author-7", "once more"},
			setup: func(c *mocks.Client) {
				c.On("SignalWorkflow", mock.Anything, "author-7", "", "Message", mock.Anything).Return(serviceerror.NewNotFound("workflow not found")).Once()
			},
			wantErr: "author-7: no running Operant",
		},
		{name: "error - send without text", args: []string{"send", "author-7"}, wantErr: "usage"},
		{name: "error - send with empty text", args: []string{"send", "author-7", ""}, wantErr: "usage"},
		{name: "error - a file that is not JSON starts nothing", args: []string{"start", "Author", notJSON}, wantErr: "is not JSON"},
		{name: "error - start with an argument past the flags starts nothing", args: []string{"start", "Author", charter, "-id", "author-7", "extra"}, wantErr: "usage"},
		{name: "error - a missing file starts nothing", args: []string{"start", "Author", "nope.json"}, wantErr: "no such file"},
		{name: "error - no command", wantErr: "usage"},
		{name: "error - result without an ID", args: []string{"result"}, wantErr: "usage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mocks.NewClient(t)
			if tt.setup != nil {
				tt.setup(c)
			}
			var out strings.Builder
			err := run(context.Background(), c, "alice", tt.args, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !tt.want.MatchString(out.String()) {
				t.Errorf("printed %q, want %v", out.String(), tt.want)
			}
		})
	}
}

func TestClientOptions_LogsOffStdout(t *testing.T) {
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = w
	c, err := client.NewLazyClient(clientOptions(io.Discard))
	os.Stdout = stdout
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	printed, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if len(printed) != 0 {
		t.Errorf("the client printed %q to stdout", printed)
	}
}

func TestClientOptions_LogsOnlyWarnings(t *testing.T) {
	var buf bytes.Buffer
	log := clientOptions(&buf).Logger
	log.Info("an info line")
	if buf.Len() != 0 {
		t.Errorf("an info line reached the writer: %q", buf.String())
	}
	log.Warn("a warning line")
	if !strings.Contains(buf.String(), "a warning line") {
		t.Errorf("the warning did not reach the writer: %q", buf.String())
	}
}
