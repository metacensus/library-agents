package operant

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// escalation is the Message a sub-Operant of the Operant sends it.
func escalation(from, text string) *operantv1.MessageInput {
	return &operantv1.MessageInput{From: from, Text: text, Kind: operantv1.Kind_KIND_ESCALATION}
}

func sameMessage(a, b *operantv1.MessageInput) bool { return proto.Equal(a, b) }

var prefilledWorker = Fixed(&agentv1.Task{})

func TestMessaging_Toolsets(t *testing.T) {
	names := func(set agent.Toolset) []string {
		var out []string
		for _, tool := range set.Tools {
			out = append(out, tool.Name)
		}
		return out
	}
	tests := []struct {
		name  string
		tools []agent.Toolset
		want  string
	}{
		{name: "success - Messaging alone", tools: []agent.Toolset{agent.Command, Messaging}},
		{name: "success - Escalate alone", tools: []agent.Toolset{agent.Command, Escalate}},
		{name: "error - both", tools: []agent.Toolset{agent.Command, Messaging, Escalate}, want: "toolset messaging listed twice"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			def := definition().Agent
			def.Tools = tt.tools
			err := def.Validate()
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("Validate errs %v, want %q", err, tt.want)
			}
		})
	}
	for _, set := range []agent.Toolset{Messaging, Escalate} {
		if set.Name != "messaging" || !set.InWorkflow {
			t.Errorf("toolset %q, InWorkflow %v, want messaging, in the workflow", set.Name, set.InWorkflow)
		}
	}
	if got := names(Messaging); !slices.Equal(got, []string{"escalate", "answer", "influence"}) {
		t.Errorf("Messaging offers %q", got)
	}
	if got := names(Escalate); !slices.Equal(got, []string{"escalate"}) {
		t.Errorf("Escalate offers %q", got)
	}
}

func TestMessaging_RefusedOutsideAnOperant(t *testing.T) {
	args := map[string]proto.Message{
		"escalate":  &operantv1.EscalateArgs{Text: "help"},
		"answer":    &operantv1.AnswerArgs{To: "a", Text: "yes"},
		"influence": &operantv1.InfluenceArgs{To: "a", Text: "yes"},
	}
	scopes := map[string]func(workflow.Context) workflow.Context{
		"no scope":          func(ctx workflow.Context) workflow.Context { return ctx },
		"a plain delegator": Delegator,
	}
	for _, tool := range Messaging.Tools {
		for scoped, with := range scopes {
			t.Run("error - "+tool.Name+" with "+scoped, func(t *testing.T) {
				_, signals, err := runFan(t, func(ctx workflow.Context) (bool, error) {
					_, err := tool.Call(with(ctx), nil, args[tool.Name])
					return true, err
				})
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || app.Type() != NotDelegatorType {
					t.Errorf("want %s, got %v", NotDelegatorType, err)
				}
				if len(signals.told) > 0 {
					t.Errorf("sent %v, want nothing", signals.told)
				}
			})
		}
	}
}

// tellResult is what one call of a messaging tool left.
type tellResult struct {
	Output                       string
	Error                        bool
	Escalated, Concluded, Closed bool
}

// runTell calls tool over a scope of the Operant Lead-1 holding sub as
// Lead-1/Worker-1, as its Agent's dispatch does, and answers each Message the
// call sends with signalErr.
func runTell(t *testing.T, sub *operantv1.Sub, tool agent.Tool, args proto.Message, signalErr error) (tellResult, map[string][]*operantv1.MessageInput) {
	t.Helper()
	const lead, held = "Lead-1", "Lead-1/Worker-1"
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: lead})
	signals := &signalsSent{}
	env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
	env.RegisterWorkflowWithOptions(func(ctx workflow.Context) (tellResult, error) {
		s := newScope(lead, 0, map[string]*operantv1.Sub{held: proto.Clone(sub).(*operantv1.Sub)})
		out, err := tool.Call(workflow.WithValue(ctx, scopeKey{}, s), nil, args)
		if err != nil {
			return tellResult{}, err
		}
		sub := s.subs[held]
		return tellResult{out.GetOutput(), out.GetError(), sub.GetEscalated(), sub.GetConcluded(), sub.GetClosed()}, nil
	}, workflow.RegisterOptions{Name: "Tell"})
	signals.on(env, held, MessageSignalName, func(any) error { return signalErr }).Maybe()
	env.ExecuteWorkflow("Tell")
	signals.Wait()
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var got tellResult
	if err := env.GetWorkflowResult(&got); err != nil {
		t.Fatal(err)
	}
	return got, signals.told
}

func TestMessaging_Tell(t *testing.T) {
	const worker = "Lead-1/Worker-1"
	answer := func(to string) (agent.Tool, proto.Message) {
		return answerTool, &operantv1.AnswerArgs{To: to, Text: "item 2"}
	}
	influence := func(to string) (agent.Tool, proto.Message) {
		return influenceTool, &operantv1.InfluenceArgs{To: to, Text: "faster"}
	}
	sent := func(kind Kind, text string) []*operantv1.MessageInput {
		return []*operantv1.MessageInput{{From: "Lead-1", Text: text, Kind: kind}}
	}
	tests := []struct {
		name      string
		sub       *operantv1.Sub
		call      func(to string) (agent.Tool, proto.Message)
		to        string
		signalErr error
		want      tellResult
		told      []*operantv1.MessageInput
	}{
		{
			name: "error - answer to an ID that is no sub",
			sub:  &operantv1.Sub{Escalated: true},
			call: answer, to: "Lead-1/Worker-9",
			want: tellResult{Error: true, Escalated: true, Output: `"Lead-1/Worker-9" is not a sub-Operant of yours that is open. Valid addresses: Lead-1/Worker-1.`},
		},
		{
			name: "error - influence to an ID that is no sub leaves a Result concluded",
			sub:  &operantv1.Sub{Concluded: true},
			call: influence, to: "elsewhere",
			want: tellResult{Error: true, Concluded: true, Output: `"elsewhere" is not a sub-Operant of yours that is open. Valid addresses: Lead-1/Worker-1.`},
		},
		{
			name: "error - answer to a closed sub names no address",
			sub:  &operantv1.Sub{Closed: true, Escalated: true},
			call: answer, to: worker,
			want: tellResult{Error: true, Closed: true, Escalated: true, Output: `"Lead-1/Worker-1" is not a sub-Operant of yours that is open. You have none.`},
		},
		{
			name: "error - influence to a closed sub",
			sub:  &operantv1.Sub{Closed: true, Concluded: true},
			call: influence, to: worker,
			want: tellResult{Error: true, Closed: true, Concluded: true, Output: `"Lead-1/Worker-1" is not a sub-Operant of yours that is open. You have none.`},
		},
		{
			name: "error - answer to a sub with no open escalation",
			sub:  &operantv1.Sub{Concluded: true},
			call: answer, to: worker,
			want: tellResult{Error: true, Concluded: true, Output: "Lead-1/Worker-1 has no open escalation to answer. influence sends it text unasked."},
		},
		{
			name: "success - answer to an escalation clears its mark",
			sub:  &operantv1.Sub{Escalated: true, Concluded: true},
			call: answer, to: worker,
			want: tellResult{Concluded: true, Output: "Sent to Lead-1/Worker-1."},
			told: sent(operantv1.Kind_KIND_ANSWER, "item 2"),
		},
		{
			name: "success - influence needs no escalation and owes a new Result",
			sub:  &operantv1.Sub{Concluded: true},
			call: influence, to: worker,
			want: tellResult{Output: "Sent to Lead-1/Worker-1."},
			told: sent(operantv1.Kind_KIND_INFLUENCE, "faster"),
		},
		{
			name: "error - an answer to a sub that has ended marks it closed",
			sub:  &operantv1.Sub{Escalated: true},
			call: answer, to: worker,
			signalErr: &temporal.UnknownExternalWorkflowExecutionError{},
			want:      tellResult{Error: true, Escalated: true, Closed: true, Output: "Lead-1/Worker-1 has ended, and took nothing."},
			told:      sent(operantv1.Kind_KIND_ANSWER, "item 2"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tool, args := tt.call(tt.to)
			got, told := runTell(t, tt.sub, tool, args, tt.signalErr)
			if got != tt.want {
				t.Errorf("left %+v, want %+v", got, tt.want)
			}
			if !slices.EqualFunc(told[worker], tt.told, sameMessage) || len(told) > 1 {
				t.Errorf("sent %v, want %v to %s alone", told, tt.told, worker)
			}
		})
	}
}

func TestRun_Received(t *testing.T) {
	const (
		delegator = "Lead-1"
		worker    = "Lead-1/Worker-1"
	)
	asked := &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: "Test-1", Text: "stuck"}
	finding, _ := anypb.New(&operantv1.Finding{Id: "f-1"})
	tests := []struct {
		name   string
		origin *operantv1.Origin
		in     *operantv1.MessageInput
		// open is the Operant's own escalation before, and after it once the Message is read.
		open, after *operantv1.Entry
		want        *operantv1.Entry
		// escalated is what Subs holds of the sub after.
		escalated bool
	}{
		{
			name: "success - a person's Message keeps no kind",
			in:   &operantv1.MessageInput{From: "alice", Text: "hi"},
			want: &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: "alice", Text: "hi"},
		},
		{
			name:   "success - an ANSWER from the delegator closes the Operant's escalation",
			origin: &operantv1.Origin{Delegator: delegator},
			in:     &operantv1.MessageInput{From: delegator, Text: "go", Kind: operantv1.Kind_KIND_ANSWER},
			open:   asked,
			want:   &operantv1.Entry{Kind: operantv1.Kind_KIND_ANSWER, From: delegator, Text: "go"},
		},
		{
			name:   "success - an INFLUENCE from the delegator closes it too",
			origin: &operantv1.Origin{Delegator: delegator},
			in:     &operantv1.MessageInput{From: delegator, Text: "go", Kind: operantv1.Kind_KIND_INFLUENCE},
			open:   asked,
			want:   &operantv1.Entry{Kind: operantv1.Kind_KIND_INFLUENCE, From: delegator, Text: "go"},
		},
		{
			name:   "error - an ANSWER from another is a MESSAGE, which closes it all the same",
			origin: &operantv1.Origin{Delegator: delegator},
			in:     &operantv1.MessageInput{From: "mallory", Text: "go", Kind: operantv1.Kind_KIND_ANSWER},
			open:   asked,
			want:   &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: "mallory", Text: "go"},
		},
		{
			name: "error - an INFLUENCE with no delegator is a MESSAGE",
			in:   &operantv1.MessageInput{Text: "go", Kind: operantv1.Kind_KIND_INFLUENCE},
			want: &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, Text: "go"},
		},
		{
			name: "success - an ESCALATION from a sub keeps its payload, marks the sub and leaves the Operant's own open",
			in:   &operantv1.MessageInput{From: worker, Text: "which?", Kind: operantv1.Kind_KIND_ESCALATION, Payload: finding},
			open: asked, after: asked,
			want:      &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: worker, Text: "which?", Payload: finding},
			escalated: true,
		},
		{
			name: "error - an ESCALATION from a closed sub is a MESSAGE",
			in:   &operantv1.MessageInput{From: "Lead-1/Worker-2", Text: "which?", Kind: operantv1.Kind_KIND_ESCALATION},
			want: &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: "Lead-1/Worker-2", Text: "which?"},
		},
		{
			name: "error - an ESCALATION from no sub is a MESSAGE",
			in:   &operantv1.MessageInput{From: "Lead-1/Worker-9", Text: "which?", Kind: operantv1.Kind_KIND_ESCALATION},
			want: &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: "Lead-1/Worker-9", Text: "which?"},
		},
		{
			name: "error - a kind no Message carries is a MESSAGE",
			in:   &operantv1.MessageInput{From: worker, Text: "done", Kind: operantv1.Kind_KIND_SUB_RESULT},
			want: &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: worker, Text: "done"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			subs := map[string]*operantv1.Sub{worker: {Name: "Worker"}, "Lead-1/Worker-2": {Name: "Worker", Closed: true}}
			r := &run[*agentv1.Task, *agentv1.Instructions]{origin: tt.origin, scope: newScope("Test-1", 0, subs), escalation: tt.open}
			got, err := r.received(tt.in)
			if err != nil || !proto.Equal(got, tt.want) {
				t.Errorf("entry %v, %v, want %v", got, err, tt.want)
			}
			if r.scope.subs[worker].GetEscalated() != tt.escalated {
				t.Errorf("Subs[%s].escalated %v, want %v", worker, !tt.escalated, tt.escalated)
			}
			if !proto.Equal(r.escalation, tt.after) {
				t.Errorf("the Operant's escalation is %v, want %v", r.escalation, tt.after)
			}
		})
	}
}

type escalated struct {
	Sent bool
	Open *operantv1.Entry
}

// TestRun_Escalate is the run's own escalate, as a held disagreement calls it.
func TestRun_Escalate(t *testing.T) {
	const delegator = "Lead-1"
	origin := &operantv1.Origin{Delegator: delegator, Depth: 1}
	finding := &operantv1.Finding{Id: "f-1", Text: "disputed"}
	held, _ := anypb.New(finding)
	opened := &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: workflowID, Text: "blocked"}
	told := []*operantv1.MessageInput{{From: workflowID, Text: "blocked", Kind: operantv1.Kind_KIND_ESCALATION}}
	tests := []struct {
		name      string
		origin    *operantv1.Origin
		phase     operantv1.Phase
		payload   proto.Message
		signalErr error
		want      escalated
		told      []*operantv1.MessageInput
	}{
		{
			name: "success - at a root nothing is sent and the escalation waits",
			want: escalated{Open: opened},
		},
		{
			name:   "success - a delegator is sent it, and it waits in Status",
			origin: origin,
			want:   escalated{Sent: true, Open: opened},
			told:   told,
		},
		{
			name:    "success - a payload goes along",
			origin:  origin,
			payload: finding,
			want:    escalated{Sent: true, Open: opened},
			told:    []*operantv1.MessageInput{{From: workflowID, Text: "blocked", Kind: operantv1.Kind_KIND_ESCALATION, Payload: held}},
		},
		{
			name:   "success - one sent while Concluding is sent and not left open",
			origin: origin,
			phase:  operantv1.Phase_PHASE_CONCLUDING,
			want:   escalated{Sent: true},
			told:   told,
		},
		{
			name:      "success - a delegator that has ended takes nothing, and a person must answer",
			origin:    origin,
			signalErr: &temporal.UnknownExternalWorkflowExecutionError{},
			want:      escalated{Open: opened},
			told:      told,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			env.RegisterWorkflowWithOptions(func(ctx workflow.Context) (escalated, error) {
				r := definition().newRun(ctx, tt.origin)
				r.subsV1, r.phase = true, tt.phase
				sent, err := r.escalate(ctx, "blocked", tt.payload)
				return escalated{sent, r.escalation}, err
			}, workflow.RegisterOptions{Name: "Escalate"})
			signals.on(env, delegator, MessageSignalName, func(any) error { return tt.signalErr }).Maybe()
			env.ExecuteWorkflow("Escalate")
			signals.Wait()
			if err := env.GetWorkflowError(); err != nil {
				t.Fatal(err)
			}
			var got escalated
			if err := env.GetWorkflowResult(&got); err != nil {
				t.Fatal(err)
			}
			if got.Sent != tt.want.Sent || !proto.Equal(got.Open, tt.want.Open) {
				t.Errorf("escalate left %+v, want %+v", got, tt.want)
			}
			if !slices.EqualFunc(signals.told[delegator], tt.told, sameMessage) {
				t.Errorf("sent %v, want %v", signals.told[delegator], tt.told)
			}
		})
	}
}

// The Agent's escalate tool, run in an Operant's own workflow.
func TestMessaging_Escalate(t *testing.T) {
	origin := &operantv1.Origin{Delegator: delegatorID, Depth: 1}
	nobody := "You have no delegator, so nothing was sent: a person must answer. Their answer arrives as input."
	opened := &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: workflowID, Text: "blocked"}
	told := []*operantv1.MessageInput{{From: workflowID, Text: "blocked", Kind: operantv1.Kind_KIND_ESCALATION}}
	tests := []struct {
		name string
		c    subsCase
		// message is sent an hour after, and a second quit is scripted for it.
		message  bool
		wantOut  string
		wantSent []*operantv1.MessageInput
		wantOpen *operantv1.Entry
	}{
		{
			name:     "success - a delegator is sent it",
			c:        subsCase{origin: origin},
			wantOut:  "Sent to your delegator. An Operant delegator answers as input; a plain workflow drops it, and then only a person can answer.",
			wantSent: told,
			wantOpen: opened,
		},
		{
			name:     "success - at a root nothing is sent, and a person must answer",
			wantOut:  nobody,
			wantOpen: opened,
		},
		{
			name:     "success - a delegator that has ended is as none",
			c:        subsCase{origin: origin, delegatorGone: true},
			wantOut:  nobody,
			wantSent: told,
			wantOpen: opened,
		},
		{
			name:    "success - the next Message closes it",
			message: true,
			wantOut: nobody,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := tt.c
			c.tools = []agent.Toolset{agent.Command, Escalate}
			c.replies = []*agentv1.CallModelOutput{reply("", call("e1", "escalate", `{"text": "blocked"}`)), quitReply("asked")}
			if tt.message {
				c.replies, c.messageAt = append(c.replies, quitReply("answered")), time.Hour
			}
			got := c.run(t)
			if got.resume == nil {
				t.Fatalf("want continue-as-new, got %v", got.err)
			}
			if out := toolOutputs(got.resume)[0]; out.GetOutput() != tt.wantOut || out.GetError() {
				t.Errorf("output %q, error %v, want %q", out.GetOutput(), out.GetError(), tt.wantOut)
			}
			if !slices.EqualFunc(got.told[delegatorID], tt.wantSent, sameMessage) {
				t.Errorf("sent %v, want %v", got.told[delegatorID], tt.wantSent)
			}
			if !proto.Equal(got.status.GetEscalation(), tt.wantOpen) || !proto.Equal(got.resume.GetEscalation(), tt.wantOpen) {
				t.Errorf("Status holds %v and Resume %v, want %v", got.status.GetEscalation(), got.resume.GetEscalation(), tt.wantOpen)
			}
		})
	}
}

// A sub's escalation reaches the Agent as input, the sub marked in Subs, and
// answering a sub that ended in the meantime is an error output.
func TestMessaging_EscalationFromASub(t *testing.T) {
	start := reply("", call("s1", "start_worker", `{"scope": "asks"}`))
	answer := reply("", call("a1", "answer", `{"to": "Test-1/Worker-1", "text": "item 2"}`))
	tests := []struct {
		name    string
		replies []*agentv1.CallModelOutput
		// want is the output of the call before the quit, where there is one.
		want   string
		closed bool
	}{
		{name: "success - read as input, and held as the sub's", replies: []*agentv1.CallModelOutput{start, quitReply("started")}},
		{
			name:    "error - answered after the sub ended",
			replies: []*agentv1.CallModelOutput{start, answer, quitReply("started")},
			want:    "Test-1/Worker-1 has ended, and took nothing.",
			closed:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := subsCase{tools: append(offerWorker(prefilledWorker), Messaging), replies: tt.replies}.run(t)
			if got.resume == nil {
				t.Fatalf("want continue-as-new, got %v", got.err)
			}
			want := "Escalation from Test-1/Worker-1:\nwhich item?\nAnswer it with answer(to: \"Test-1/Worker-1\")."
			if read := said(got.resume.GetAgent().GetContext()); !strings.Contains(read, want) {
				t.Errorf("the Agent read %q, want %q", read, want)
			}
			sub := subsHeld(t, got.resume)["Test-1/Worker-1"]
			if !sub.GetEscalated() || sub.GetClosed() != tt.closed {
				t.Errorf("Subs holds %v, want escalated and closed %v", sub, tt.closed)
			}
			if outs := toolOutputs(got.resume); tt.want != "" && outs[len(outs)-2].GetOutput() != tt.want {
				t.Errorf("answered with %q, want %q", outs[len(outs)-2].GetOutput(), tt.want)
			}
			if got.status.GetEscalation() != nil {
				t.Errorf("a sub's escalation is open in Status: %v", got.status.GetEscalation())
			}
		})
	}
}

// A held disagreement of a sub reaches an Operant delegator as an escalation
// before the Result, and holds nothing of the delegator's.
func TestMessaging_DisagreementFromASub(t *testing.T) {
	const worker = "Test-1/Worker-1"
	start := reply("", call("s1", "start_worker", `{"scope": "disputes"}`))
	got := subsCase{tools: append(offerWorker(prefilledWorker), Messaging), replies: []*agentv1.CallModelOutput{start, quitReply("done")}}.run(t)
	if got.resume == nil {
		t.Fatalf("want continue-as-new, got %v", got.err)
	}
	if read, want := said(got.resume.GetAgent().GetContext()), "Escalation from "+worker+":\n"+disputedText; !strings.Contains(read, want) {
		t.Errorf("the Agent read %q, want %q", read, want)
	}
	sub := subsHeld(t, got.resume)[worker]
	if !sub.GetEscalated() || !sub.GetConcluded() || !slices.Equal(sub.GetResult().GetLeftOut(), []string{disputedText}) {
		t.Errorf("Subs holds %v, want escalated, concluded, with the line in LeftOut", sub)
	}
	if !proto.Equal(got.status.GetResult(), &operantv1.Result{Quit: "done"}) {
		t.Errorf("the delegator's Result is %v, want its quit: an unanswered escalation holds nothing", got.status.GetResult())
	}
	if got.status.GetEscalation() != nil {
		t.Errorf("a sub's escalation is open in Status: %v", got.status.GetEscalation())
	}
}

func TestRender(t *testing.T) {
	result, _ := anypb.New(&operantv1.OperantResult{From: "Lead-1/Worker-1", Result: &operantv1.Result{Quit: "worked", Artifacts: []string{"/work/a.md"}}})
	failed, _ := anypb.New(&operantv1.OperantResult{From: "Lead-1/Worker-1", Failed: "lease denied"})
	tests := []struct {
		name  string
		entry *operantv1.Entry
		want  string
	}{
		{name: "success - a brief is verbatim", entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_BRIEF, Text: "Task: fix #7"}, want: "Task: fix #7"},
		{name: "success - feedback is verbatim", entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_FEEDBACK, Text: "make test failed"}, want: "make test failed"},
		{name: "success - an unset kind is verbatim", entry: &operantv1.Entry{Text: "resumed"}, want: "resumed"},
		{name: "success - a message", entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: "alice", Text: "hi"}, want: "Message from alice:\nhi"},
		{
			name:  "success - a sub's Result as protojson",
			entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_SUB_RESULT, From: "Lead-1/Worker-1", Payload: result},
			want:  "Result from Lead-1/Worker-1:\n{\"quit\":\"worked\",\"artifacts\":[\"/work/a.md\"]}",
		},
		{
			name:  "success - a sub that ended without a Result",
			entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_SUB_RESULT, From: "Lead-1/Worker-1", Payload: failed},
			want:  "Lead-1/Worker-1 ended without a Result:\nlease denied",
		},
		{
			name:  "success - an escalation names its answer",
			entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_ESCALATION, From: "Lead-1/Worker-1", Text: "which item?"},
			want:  "Escalation from Lead-1/Worker-1:\nwhich item?\nAnswer it with answer(to: \"Lead-1/Worker-1\").",
		},
		{name: "success - an answer", entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_ANSWER, From: "Lead-1", Text: "item 2"}, want: "Answer from your delegator:\nitem 2"},
		{name: "success - an influence", entry: &operantv1.Entry{Kind: operantv1.Kind_KIND_INFLUENCE, From: "Lead-1", Text: "faster"}, want: "From your delegator:\nfaster"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := render(tt.entry); got != tt.want {
				t.Errorf("render %q, want %q", got, tt.want)
			}
		})
	}
}
