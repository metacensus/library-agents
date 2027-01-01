package main

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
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
			name: "success - start with a budget starts a root whose Origin holds only it",
			args: []string{"start", "Author", charter, "-id", "author-7", "-budget", "50000"},
			setup: func(c *mocks.Client) {
				c.On("ExecuteWorkflow", mock.Anything, mock.Anything, "Author", mock.MatchedBy(func(raw converter.RawValue) bool {
					return string(raw.Payload().GetData()) == `{"scope": "fix #7"}`
				}), nil, mock.MatchedBy(func(o *operantv1.Origin) bool {
					return proto.Equal(o, &operantv1.Origin{Budget: &operantv1.Budget{Tokens: 50000}})
				})).Return(&mocks.WorkflowRun{}, nil).Once()
			},
			want: regexp.MustCompile(`^author-7\n$`),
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
		{
			name: "success - close signals the Operant to close",
			args: []string{"close", "lead-1"},
			setup: func(c *mocks.Client) {
				c.On("SignalWorkflow", mock.Anything, "lead-1", "", operant.CloseSignalName, nil).Return(nil).Once()
			},
			want: regexp.MustCompile(`^$`),
		},
		{
			name: "error - close of an ID with no running Operant",
			args: []string{"close", "lead-1"},
			setup: func(c *mocks.Client) {
				c.On("SignalWorkflow", mock.Anything, "lead-1", "", operant.CloseSignalName, nil).Return(serviceerror.NewNotFound("workflow execution already completed")).Once()
			},
			wantErr: "lead-1: no running Operant",
		},
		{name: "error - close without an ID", args: []string{"close"}, wantErr: "usage"},
		{name: "error - tree without an ID", args: []string{"tree"}, wantErr: "usage"},
		{name: "error - tree with an argument past the flags", args: []string{"tree", "lead-1", "-json", "extra"}, wantErr: "usage"},
		{name: "error - send without text", args: []string{"send", "author-7"}, wantErr: "usage"},
		{name: "error - send with empty text", args: []string{"send", "author-7", ""}, wantErr: "usage"},
		{name: "error - a file that is not JSON starts nothing", args: []string{"start", "Author", notJSON}, wantErr: "is not JSON"},
		{name: "error - start with an argument past the flags starts nothing", args: []string{"start", "Author", charter, "-id", "author-7", "extra"}, wantErr: "usage"},
		{name: "error - a budget of zero starts nothing", args: []string{"start", "Author", charter, "-budget", "0"}, wantErr: "-budget must be at least 1"},
		{name: "error - a budget that is not a count starts nothing", args: []string{"start", "Author", charter, "-budget", "-1"}, wantErr: "invalid value"},
		{name: "error - a missing file starts nothing", args: []string{"start", "Author", "nope.json"}, wantErr: "no such file"},
		{name: "error - no command", wantErr: "usage"},
		{name: "error - result without an ID", args: []string{"result"}, wantErr: "usage"},
		{name: "error - verdicts without an ID", args: []string{"verdicts"}, wantErr: "usage"},
		{name: "error - ledger without an ID", args: []string{"ledger"}, wantErr: "usage"},
		{
			name: "success - grant signals a BudgetGrant of the tokens, from the person",
			args: []string{"grant", "lead-1", "5000"},
			setup: func(c *mocks.Client) {
				c.On("SignalWorkflow", mock.Anything, "lead-1", "", operant.BudgetGrantSignalName, mock.MatchedBy(func(g *operantv1.BudgetGrant) bool {
					return g.GetFrom() == "alice" && g.GetTokens() == 5000
				})).Return(nil).Once()
			},
			want: regexp.MustCompile(`^$`),
		},
		{
			name: "error - grant to an ID with no Operant",
			args: []string{"grant", "lead-1", "5000"},
			setup: func(c *mocks.Client) {
				c.On("SignalWorkflow", mock.Anything, "lead-1", "", operant.BudgetGrantSignalName, mock.Anything).Return(serviceerror.NewNotFound("workflow not found")).Once()
			},
			wantErr: "lead-1: no running Operant",
		},
		{name: "error - grant of tokens that are not a count", args: []string{"grant", "lead-1", "lots"}, wantErr: "TOKENS must be a count"},
		{name: "error - grant of negative tokens", args: []string{"grant", "lead-1", "-5"}, wantErr: "TOKENS must be a count"},
		{name: "error - grant without an ID", args: []string{"grant"}, wantErr: "usage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mocks.NewClient(t)
			if tt.setup != nil {
				tt.setup(c)
			}
			var out strings.Builder
			err := run(context.Background(), c, "alice", nil, tt.args, &out)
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
	printed, err := io.ReadAll(r) //nolint:forbidigo // the test's own pipe, holding what one client printed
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

// fakeRun is what one workflow of a tree answers: how Temporal describes it and
// what GetStatus returns, or that the query fails.
type fakeRun struct {
	gone   bool                            // DescribeWorkflow fails, and nothing more is asked
	closed enumspb.WorkflowExecutionStatus // unset: running
	status *operantv1.Status               // nil: the run does not answer GetStatus
}

func treeClient(t *testing.T, runs map[string]fakeRun) *mocks.Client {
	t.Helper()
	c := mocks.NewClient(t)
	for id, r := range runs {
		if r.gone {
			c.On("DescribeWorkflow", mock.Anything, id, "").Return(nil, serviceerror.NewNotFound("workflow not found"))
			continue
		}
		st := cmp.Or(r.closed, enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING)
		c.On("DescribeWorkflow", mock.Anything, id, "").Return(&client.WorkflowExecutionDescription{
			WorkflowExecutionMetadata: client.WorkflowExecutionMetadata{Status: st},
		}, nil)
		if r.status == nil {
			c.On("QueryWorkflow", mock.Anything, id, "", "GetStatus").Return(nil, serviceerror.NewQueryFailed("unknown queryType GetStatus")).Once()
			continue
		}
		value := &mocks.Value{}
		value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
			*args.Get(0).(**operantv1.Status) = r.status
		}).Return(nil)
		c.On("QueryWorkflow", mock.Anything, id, "", "GetStatus").Return(value, nil).Once()
	}
	return c
}

func subsOf(failed map[string]string) *operantv1.Subs {
	subs := map[string]*operantv1.Sub{}
	for id, why := range failed {
		subs[id] = &operantv1.Sub{Failed: why}
	}
	return &operantv1.Subs{Subs: subs}
}

func TestTranscript(t *testing.T) {
	ctx := context.Background()
	store := transcript.NewMemory()
	ref, err := transcript.New(store).Append(ctx, transcript.FirstRef("author-7", "run-1"), []*agentv1.Message{
		{Role: "user", Content: "fix #7"},
		{Role: "assistant", Content: "looking", ToolCalls: []*agentv1.ToolCall{{Id: "c1", Name: "command", Input: `{"cmd":"ls"}`}}},
		{Role: "tool", ToolOutputs: []*agentv1.ToolOutput{
			{ToolCallId: "c1", Output: "a.go\nb.go\n\nc.go"},
			{ToolCallId: "c2", Output: "refused", Error: true},
			{ToolCallId: "c3", Output: "shot", Image: &agentv1.Image{MediaType: "image/png", Width: 4, Height: 3}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	opened := func() (transcript.Store, error) { return store, nil }
	status := func(c *mocks.Client, st *operantv1.Status) {
		value := &mocks.Value{}
		value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
			*args.Get(0).(**operantv1.Status) = st
		}).Return(nil)
		c.On("QueryWorkflow", mock.Anything, "author-7", "", "GetStatus").Return(value, nil).Once()
	}
	tests := []struct {
		name    string
		args    []string
		status  *operantv1.Status
		open    func() (transcript.Store, error)
		want    string
		wantErr string
	}{
		{
			name:   "success - one block per message, by role, with calls and outputs",
			args:   []string{"transcript", "author-7"},
			status: &operantv1.Status{Transcript: ref},
			open:   opened,
			want: "[user]\nfix #7\n\n" +
				"[assistant]\nlooking\ncall c1 command: {\"cmd\":\"ls\"}\n\n" +
				"[tool]\noutput c1: a.go\n  b.go\n  \n  c.go\nerror c2: refused\noutput c3: shot\nimage c3: image/png 4x3\n",
		},
		{
			name:   "success - a run with no ref yet says so, and opens no store",
			args:   []string{"transcript", "author-7"},
			status: &operantv1.Status{},
			open:   func() (transcript.Store, error) { return nil, errors.New("opened") },
			want:   "author-7: no transcript yet: the run predates transcript-v1 or has made no model call\n",
		},
		{
			name:   "error - a store that cannot be opened",
			args:   []string{"transcript", "author-7"},
			status: &operantv1.Status{Transcript: ref},
			open: func() (transcript.Store, error) {
				return nil, errors.New("TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required")
			},
			wantErr: "TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required",
		},
		{
			name:    "error - pages the store lacks",
			args:    []string{"transcript", "author-7"},
			status:  &operantv1.Status{Transcript: ref},
			open:    func() (transcript.Store, error) { return transcript.NewMemory(), nil },
			wantErr: "author-7: transcript: page missing",
		},
		{name: "error - transcript without an ID", args: []string{"transcript"}, wantErr: "usage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mocks.NewClient(t)
			if tt.status != nil {
				status(c, tt.status)
			}
			var out strings.Builder
			err := run(ctx, c, "alice", tt.open, tt.args, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if out.String() != tt.want {
				t.Errorf("printed\n%q\nwant\n%q", out.String(), tt.want)
			}
		})
	}
}

func TestTree(t *testing.T) {
	output := &operantv1.Result{Output: &anypb.Any{TypeUrl: "type.googleapis.com/x.Done"}}
	threeLevels := map[string]fakeRun{
		"lead": {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Waiting: true, Subs: subsOf(map[string]string{"lead/Worker-1": "", "lead/Worker-2": ""})}},
		"lead/Worker-1": {status: &operantv1.Status{
			Phase: operantv1.Phase_PHASE_WORKING, Delegator: "lead", Escalation: &operantv1.Entry{Text: "which repo?"},
			Subs: subsOf(map[string]string{"lead/Worker-1/Checker-1": ""}),
		}},
		"lead/Worker-1/Checker-1": {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_ASLEEP, Result: output}},
		"lead/Worker-2":           {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_ASLEEP, Result: &operantv1.Result{Quit: "blocked"}}},
	}
	nested := map[string]fakeRun{
		"lead":          {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_ASLEEP, Subs: subsOf(map[string]string{"lead/Worker-1": ""})}},
		"lead/Worker-1": {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Escalation: &operantv1.Entry{Text: "help"}}},
	}
	nestedJSON := `{
  "id": "lead",
  "phase": "asleep",
  "waiting": false,
  "result": "none",
  "subs": [
    {
      "id": "lead/Worker-1",
      "phase": "working",
      "waiting": false,
      "result": "none",
      "escalation": "help"
    }
  ]
}
`
	tests := []struct {
		name    string
		args    []string
		runs    map[string]fakeRun
		want    string
		wantErr string
	}{
		{
			name: "success - a three-level tree is indented by depth with the waiting one marked",
			args: []string{"tree", "lead"},
			runs: threeLevels,
			want: "lead                         working  waiting  none\n" +
				"  lead/Worker-1              working  -        none  escalation: \"which repo?\"\n" +
				"    lead/Worker-1/Checker-1  asleep   -        output\n" +
				"  lead/Worker-2              asleep   -        quit\n",
		},
		{
			name: "success - an ended sub shows its close status and what its delegator recorded",
			args: []string{"tree", "lead"},
			runs: map[string]fakeRun{
				"lead":          {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Waiting: true, Subs: subsOf(map[string]string{"lead/Worker-1": "lease denied"})}},
				"lead/Worker-1": {closed: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED, status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING}},
			},
			want: "lead             working  waiting  none\n  lead/Worker-1  failed   -        failed\n",
		},
		{
			name: "success - an ended sub without the query still shows what its delegator recorded",
			args: []string{"tree", "lead"},
			runs: map[string]fakeRun{
				"lead":          {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Subs: subsOf(map[string]string{"lead/Worker-1": "lease denied"})}},
				"lead/Worker-1": {closed: enumspb.WORKFLOW_EXECUTION_STATUS_FAILED},
			},
			want: "lead             working  -  none\n  lead/Worker-1  failed   -  failed\n",
		},
		{
			name: "success - a sub that cannot be described still shows what its delegator recorded",
			args: []string{"tree", "lead"},
			runs: map[string]fakeRun{
				"lead":          {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Subs: subsOf(map[string]string{"lead/Worker-1": "lease denied"})}},
				"lead/Worker-1": {gone: true},
			},
			want: "lead             working  -  none\n  lead/Worker-1  ?        -  failed\n",
		},
		{
			name: "success - a run without the query prints ? and the command goes on",
			args: []string{"tree", "lead"},
			runs: map[string]fakeRun{
				"lead":          {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Subs: subsOf(map[string]string{"lead/Worker-1": ""})}},
				"lead/Worker-1": {},
			},
			want: "lead             working  -  none\n  lead/Worker-1  ?        -  ?\n",
		},
		{
			name: "success - a root that ended shows its close status",
			args: []string{"tree", "lead"},
			runs: map[string]fakeRun{"lead": {closed: enumspb.WORKFLOW_EXECUTION_STATUS_CANCELED, status: &operantv1.Status{Result: output}}},
			want: "lead  canceled  -  output\n",
		},
		{
			name: "success - an Operant waiting on a grant shows what it asked for",
			args: []string{"tree", "lead"},
			runs: map[string]fakeRun{
				"lead": {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Waiting: true, Subs: subsOf(map[string]string{"lead/Worker-1": ""}),
					Spend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 0}, Requested: true}}},
				"lead/Worker-1": {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Waiting: true,
					Spend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 900}, Spent: 800, Reserved: 100, Requested: true}}},
			},
			want: "lead             working  waiting  none  requesting: 0 tokens spent of 0\n" +
				"  lead/Worker-1  working  waiting  none  requesting: 900 tokens spent of 900\n",
		},
		{
			name: "success - an Operant with no budget held says so, and a spend not requested shows nothing",
			args: []string{"tree", "lead", "-json"},
			runs: map[string]fakeRun{
				"lead":          {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Spend: &operantv1.Spend{Spent: 40, Requested: true}, Subs: subsOf(map[string]string{"lead/Worker-1": ""})}},
				"lead/Worker-1": {status: &operantv1.Status{Phase: operantv1.Phase_PHASE_WORKING, Spend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: 9}, Spent: 3}}},
			},
			want: `{
  "id": "lead",
  "phase": "working",
  "waiting": false,
  "result": "none",
  "requesting": {
    "spent": 40
  },
  "subs": [
    {
      "id": "lead/Worker-1",
      "phase": "working",
      "waiting": false,
      "result": "none"
    }
  ]
}
`,
		},
		{name: "success - -json prints the same tree, nested", args: []string{"tree", "lead", "-json"}, runs: nested, want: nestedJSON},
		{name: "success - -json before the ID prints the same", args: []string{"tree", "-json", "lead"}, runs: nested, want: nestedJSON},
		{name: "error - an ID with no Operant", args: []string{"tree", "lead"}, wantErr: "lead: no running Operant"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := treeClient(t, tt.runs)
			if tt.wantErr != "" {
				c.On("DescribeWorkflow", mock.Anything, "lead", "").Return(nil, serviceerror.NewNotFound("workflow not found"))
			}
			var out strings.Builder
			err := run(context.Background(), c, "alice", nil, tt.args, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if out.String() != tt.want {
				t.Errorf("printed\n%s\nwant\n%s", out.String(), tt.want)
			}
		})
	}
}

func TestQuery(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		setup   func(*mocks.Client)
		want    string
		wantErr string
	}{
		{
			name: "success - verdicts prints the Verdicts as the worker encoded them",
			args: []string{"verdicts", "author-7"},
			setup: func(c *mocks.Client) {
				value := &mocks.Value{}
				value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
					*args.Get(0).(*converter.RawValue) = converter.NewRawValue(&commonpb.Payload{Data: []byte(`{"verdicts":[{"callId":"c1","tool":"run"}]}`)})
				}).Return(nil)
				c.On("QueryWorkflow", mock.Anything, "author-7", "", "GetVerdicts").Return(value, nil).Once()
			},
			want: `{"verdicts":[{"callId":"c1","tool":"run"}]}` + "\n",
		},
		{
			name: "success - ledger prints the Ledger as the worker encoded it",
			args: []string{"ledger", "author-7"},
			setup: func(c *mocks.Client) {
				value := &mocks.Value{}
				value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
					*args.Get(0).(*converter.RawValue) = converter.NewRawValue(&commonpb.Payload{Data: []byte(`{"entries":[{"callId":"c1","tool":"run","outputBytes":3}]}`)})
				}).Return(nil)
				c.On("QueryWorkflow", mock.Anything, "author-7", "", "GetLedger").Return(value, nil).Once()
			},
			want: `{"entries":[{"callId":"c1","tool":"run","outputBytes":3}]}` + "\n",
		},
		{
			name: "success - grant prints the grant as the worker encoded it",
			args: []string{"grant", "author-7"},
			setup: func(c *mocks.Client) {
				value := &mocks.Value{}
				value.On("Get", mock.Anything).Run(func(args mock.Arguments) {
					*args.Get(0).(*converter.RawValue) = converter.NewRawValue(&commonpb.Payload{Data: []byte(`{"sets":[{"name":"papers-read"}]}`)})
				}).Return(nil)
				c.On("QueryWorkflow", mock.Anything, "author-7", "", "GetGrant").Return(value, nil).Once()
			},
			want: `{"sets":[{"name":"papers-read"}]}` + "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mocks.NewClient(t)
			if tt.setup != nil {
				tt.setup(c)
			}
			var out strings.Builder
			err := run(context.Background(), c, "alice", nil, tt.args, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got error %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || out.String() != tt.want {
				t.Errorf("got %q and %v, want %q", out.String(), err, tt.want)
			}
		})
	}
}

// TestArchivedReads covers ledger and transcript for an Operant Temporal no
// longer holds: they read its latest archive record, and only on the server's
// not-found.
func TestArchivedReads(t *testing.T) {
	ctx := context.Background()
	store := transcript.NewMemory()
	ref, err := transcript.New(store).Append(ctx, transcript.FirstRef("author-7", "run-1"), []*agentv1.Message{{Role: "user", Content: "fix #7"}})
	if err != nil {
		t.Fatal(err)
	}
	ledger, err := anypb.New(&operantv1.Ledger{Entries: []*operantv1.LedgerEntry{{CallId: "c1", Tool: "run", OutputBytes: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	put := func(at time.Time, ledger *anypb.Any, ref *agentv1.TranscriptRef) {
		data, err := proto.Marshal(&operantv1.Archive{ArchivedAt: timestamppb.New(at), Resume: &operantv1.Resume{
			Agent: &agentv1.State{Session: map[string]*anypb.Any{operant.LedgerKey: ledger}, Transcript: ref},
		}})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, operant.ArchiveKey("author-7", at), data); err != nil {
			t.Fatal(err)
		}
	}
	day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	put(day, nil, nil)
	bare, err := proto.Marshal(&operantv1.Archive{ArchivedAt: timestamppb.New(day), Resume: &operantv1.Resume{Agent: &agentv1.State{}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, operant.ArchiveKey("bare", day), bare); err != nil {
		t.Fatal(err)
	}
	put(day.Add(time.Hour), ledger, ref)
	opened := func() (transcript.Store, error) { return store, nil }
	missing := serviceerror.NewNotFound("workflow not found")
	tests := []struct {
		name    string
		args    []string
		query   string
		err     error
		open    func() (transcript.Store, error)
		want    string
		wantErr string
	}{
		{name: "success - ledger from the latest archive where the run is not found", args: []string{"ledger", "author-7"}, query: "GetLedger", err: missing, open: opened,
			want: `{"entries":[{"callId":"c1","tool":"run","outputBytes":3}]}` + "\n"},
		{name: "success - transcript from the latest archive where the run is not found", args: []string{"transcript", "author-7"}, query: "GetStatus", err: missing, open: opened,
			want: "[user]\nfix #7\n"},
		{name: "success - an archive record with no transcript says so", args: []string{"transcript", "bare"}, query: "GetStatus", err: missing, open: opened,
			want: "bare: its archive record holds no transcript\n"},
		{name: "error - ledger of an ID with no archive", args: []string{"ledger", "nobody"}, query: "GetLedger", err: missing, open: opened, wantErr: "nobody: no running Operant and no archive record"},
		{name: "error - transcript of an ID with no archive", args: []string{"transcript", "nobody"}, query: "GetStatus", err: missing, open: opened, wantErr: "nobody: no running Operant and no archive record"},
		{name: "error - another query failure does not read the archive", args: []string{"ledger", "author-7"}, query: "GetLedger", err: serviceerror.NewQueryFailed("worker down"),
			open: func() (transcript.Store, error) { return nil, errors.New("opened") }, wantErr: "worker down"},
		{name: "error - another status failure does not read the archive", args: []string{"transcript", "author-7"}, query: "GetStatus", err: serviceerror.NewQueryFailed("worker down"),
			open: func() (transcript.Store, error) { return nil, errors.New("opened") }, wantErr: "worker down"},
		{name: "error - an archive read needs a store", args: []string{"ledger", "author-7"}, query: "GetLedger", err: missing,
			open: func() (transcript.Store, error) {
				return nil, errors.New("TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required")
			}, wantErr: "author-7: no running Operant; reading its archive: TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mocks.NewClient(t)
			c.On("QueryWorkflow", mock.Anything, tt.args[1], "", tt.query).Return(nil, tt.err).Once()
			var out strings.Builder
			err := run(ctx, c, "alice", tt.open, tt.args, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if out.String() != tt.want {
				t.Errorf("printed\n%q\nwant\n%q", out.String(), tt.want)
			}
		})
	}
}

// TestRevive covers revive: it starts the closed Operant from its latest archive record.
func TestRevive(t *testing.T) {
	ctx := context.Background()
	store := transcript.NewMemory()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	charter, err := anypb.New(&commonpb.Payload{Data: []byte(`{"scope": "fix #7"}`)})
	if err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(&operantv1.Archive{Name: "Author", Charter: charter, TaskQueue: "operant", ArchivedAt: timestamppb.New(at), Resume: &operantv1.Resume{Agent: &agentv1.State{}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, operant.ArchiveKey("author-7", at), data); err != nil {
		t.Fatal(err)
	}
	opened := func() (transcript.Store, error) { return store, nil }
	tests := []struct {
		name    string
		args    []string
		starts  bool // the start the archive's record leads to is made
		start   error
		open    func() (transcript.Store, error)
		want    string
		wantErr string
	}{
		{name: "success - revive starts the Operant again from its archive with the text as a Message from the person", args: []string{"revive", "author-7", "pick it up"}, starts: true, open: opened, want: "author-7\n"},
		{name: "error - revive of an ID with no archive", args: []string{"revive", "nobody", "pick it up"}, open: opened, wantErr: "nobody: no archive record"},
		{name: "error - revive of an ID that is running", args: []string{"revive", "author-7", "pick it up"}, open: opened, starts: true,
			start: serviceerror.NewWorkflowExecutionAlreadyStarted("started", "author-7", "run-1"), wantErr: operant.ErrReviveRunning.Error()},
		{name: "error - revive needs a store", args: []string{"revive", "author-7", "pick it up"}, open: func() (transcript.Store, error) {
			return nil, errors.New("TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required")
		},
			wantErr: "author-7: reading its archive: TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET are required"},
		{name: "error - revive without text", args: []string{"revive", "author-7"}, open: opened, wantErr: "usage"},
		{name: "error - revive with empty text", args: []string{"revive", "author-7", ""}, open: opened, wantErr: "usage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := mocks.NewClient(t)
			if tt.starts {
				run := &mocks.WorkflowRun{}
				run.On("GetRunID").Return("run-2").Maybe()
				c.On("ExecuteWorkflow", mock.Anything, mock.MatchedBy(func(o client.StartWorkflowOptions) bool {
					return o.ID == "author-7" && o.TaskQueue == "operant" && o.WorkflowIDReusePolicy == enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE &&
						o.WorkflowIDConflictPolicy == enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL
				}), "Author", mock.Anything, mock.MatchedBy(func(r *operantv1.Resume) bool {
					last := r.GetEntries()[len(r.GetEntries())-1]
					return r.GetRevivedFrom().AsTime().Equal(at) && last.GetFrom() == "alice" && last.GetText() == "pick it up"
				}), mock.Anything).Return(run, tt.start).Once()
			}
			var out strings.Builder
			err := run(ctx, c, "alice", tt.open, tt.args, &out)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil || out.String() != tt.want {
				t.Errorf("got %q and %v, want %q", out.String(), err, tt.want)
			}
		})
	}
}
