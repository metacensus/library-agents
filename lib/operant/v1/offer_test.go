package operant

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
)

// workerOperant is the Operant the fake Worker stands in for.
func workerOperant() testOperant {
	op := definition()
	op.Name = "Worker"
	return op
}

// offerWorker offers workerOperant, the Agent filling scope over prefill.
func offerWorker(prefill func(proto.Message, *agentv1.Task) *agentv1.Task) []agent.Toolset {
	return []agent.Toolset{agent.Command, agent.Filesystem, Offered(Offer(workerOperant(), prefill, "scope"))}
}

// toolOutputs is each tool output a Resume's context holds, in order.
func toolOutputs(r *operantv1.Resume) []*agentv1.ToolOutput {
	var outs []*agentv1.ToolOutput
	for _, m := range conversation(r.GetAgent()).GetMessages() {
		outs = append(outs, m.GetToolOutputs()...)
	}
	return outs
}

func TestOffer(t *testing.T) {
	reviewWorker := Operant[*operantv1.Standing, *agentv1.Instructions]{Name: "ReviewWorker"}
	keep := func(_ proto.Message, fill *operantv1.Standing) *operantv1.Standing { return fill }
	tool := Offer(reviewWorker, keep, "reviewer", "held", "reasons", "finding")
	if tool.Name != "start_review_worker" {
		t.Errorf("named %q, want start_review_worker", tool.Name)
	}
	if want := "Starts a ReviewWorker sub-Operant: you fill its Charter's reviewer, held, reasons, finding, and the rest is set for you. Its Result arrives as input."; tool.Description != want {
		t.Errorf("description %q, want %q", tool.Description, want)
	}
	want := `{"additionalProperties":false,"properties":{` +
		`"finding":{"additionalProperties":false,"properties":{"id":{"type":"string"},"text":{"type":"string"},"where":{"type":"string"}},"type":"object"},` +
		`"held":{"type":"integer"},"reasons":{"items":{"type":"string"},"type":"array"},"reviewer":{"type":"string"}},` +
		`"required":["reviewer","held","reasons","finding"],"type":"object"}`
	if tool.Schema != want {
		t.Errorf("schema\n%s, want\n%s", tool.Schema, want)
	}
	if got := Offer(reviewWorker, keep).Schema; got != `{"additionalProperties":false,"properties":{},"required":[],"type":"object"}` {
		t.Errorf("an empty fill's schema %s, want an object with no properties", got)
	}
}

func TestOffer_Decode(t *testing.T) {
	tool := Offer(Operant[*operantv1.Standing, *agentv1.Instructions]{Name: "ReviewWorker"}, Fixed(&operantv1.Standing{}), "reviewer", "reasons")
	tests := []struct {
		name  string
		input string
		want  *operantv1.Standing
		err   string
	}{
		{name: "error - a field outside agentFills", input: `{"reviewer": "a", "reasons": [], "declined": true}`, err: "declined is not yours to fill"},
		{name: "error - a field C lacks", input: `{"reviewer": "a", "reasons": [], "whom": "b"}`, err: "whom is not yours to fill"},
		{name: "error - a fill left out", input: `{"reviewer": "a"}`, err: "needs reasons"},
		{name: "success - the fills alone", input: `{"reviewer": "a", "reasons": ["b"]}`, want: &operantv1.Standing{Reviewer: "a", Reasons: []string{"b"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tool.Decode(tt.input)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Decode errs %v, want %q", err, tt.err)
				}
				return
			}
			if _, ok := got.(*operantv1.Standing); !ok || err != nil || !proto.Equal(got, tt.want) {
				t.Errorf("Decode %v (%T), %v, want the Standing %v", got, got, err, tt.want)
			}
		})
	}
}

func TestOffer_Panics(t *testing.T) {
	op := Operant[*agentv1.Task, *agentv1.Instructions]{Name: "Worker"}
	standing := Operant[*operantv1.Standing, *agentv1.Instructions]{Name: "Fixer"}
	review := Operant[*operantv1.Review, *agentv1.Instructions]{Name: "Fixer"}
	status := Operant[*operantv1.Status, *agentv1.Instructions]{Name: "Fixer"}
	lease := Operant[*sandboxv1.Lease, *agentv1.Instructions]{Name: "Fixer"}
	tests := []struct {
		name  string
		panic string
		offer func()
	}{
		{name: "error - a nil prefill", panic: "no prefill", offer: func() { Offer(op, nil, "scope") }},
		{name: "error - an unknown field", panic: "goal is not a field of agent.v1.Task", offer: func() { Offer(op, Fixed(&agentv1.Task{}), "goal") }},
		{name: "error - a path through a string", panic: "scope.text passes through scope", offer: func() { Offer(op, Fixed(&agentv1.Task{}), "scope.text") }},
		{name: "error - a field given twice", panic: "scope overlaps scope", offer: func() { Offer(op, Fixed(&agentv1.Task{}), "scope", "scope") }},
		{name: "error - an unknown nested field", panic: "finding.number is not a field of operant.v1.Finding", offer: func() { Offer(standing, Fixed(&operantv1.Standing{}), "finding.number") }},
		{name: "error - a path through a repeated field", panic: "findings.id passes through findings", offer: func() { Offer(review, Fixed(&operantv1.Review{}), "findings.id") }},
		{name: "error - a path through a map", panic: "subs.subs.name passes through subs, which", offer: func() { Offer(status, Fixed(&operantv1.Status{}), "subs.subs.name") }},
		{name: "error - a path through a Timestamp", panic: "expiry.seconds passes through expiry", offer: func() { Offer(lease, Fixed(&sandboxv1.Lease{}), "expiry.seconds") }},
		{name: "error - a message and a field inside it", panic: "finding.id overlaps finding", offer: func() { Offer(standing, Fixed(&operantv1.Standing{}), "finding", "finding.id") }},
		{name: "error - a field inside a message and the message", panic: "finding overlaps finding.id", offer: func() { Offer(standing, Fixed(&operantv1.Standing{}), "finding.id", "finding") }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if p := recover(); !strings.Contains(fmt.Sprint(p), tt.panic) {
					t.Errorf("panicked %v, want %q", p, tt.panic)
				}
			}()
			tt.offer()
		})
	}
}

// The Agent fills finding.id alone; the pre-fill sets the rest of finding.
func TestOffer_NestedFill(t *testing.T) {
	op := Operant[*operantv1.Standing, *agentv1.Instructions]{Name: "Fixer"}
	prefill := Fixed(&operantv1.Standing{Finding: &operantv1.Finding{Id: "pre", Where: "x.go:3", Text: "pre"}, Declined: true})
	tool := Offer(op, prefill, "finding.id", "reviewer")
	if want := "Starts a Fixer sub-Operant: you fill its Charter's finding.id, reviewer, and the rest is set for you. Its Result arrives as input."; tool.Description != want {
		t.Errorf("description %q, want %q", tool.Description, want)
	}
	want := `{"additionalProperties":false,"properties":{` +
		`"finding":{"additionalProperties":false,"properties":{"id":{"type":"string"}},"required":["id"],"type":"object"},` +
		`"reviewer":{"type":"string"}},"required":["finding","reviewer"],"type":"object"}`
	if tool.Schema != want {
		t.Errorf("schema\n%s, want\n%s", tool.Schema, want)
	}
	md := (&operantv1.Standing{}).ProtoReflect().Descriptor()
	var fills []fillPath
	for _, field := range []string{"finding.id", "reviewer"} {
		path, err := parsePath(md, field)
		if err != nil {
			t.Fatal(err)
		}
		fills = append(fills, path)
	}
	o := offer[*operantv1.Standing, *agentv1.Instructions]{name: "Fixer", prefill: prefill, fills: fills}
	tests := []struct {
		name    string
		prefill func(proto.Message, *operantv1.Standing) *operantv1.Standing
		input   string
		want    *operantv1.Standing
		err     string
	}{
		{name: "error - a field beside the one filled", input: `{"finding": {"id": "a", "text": "mine"}, "reviewer": "r"}`, err: "finding.text is not yours to fill"},
		{name: "error - the nested field left out", input: `{"finding": {}, "reviewer": "r"}`, err: "needs finding.id"},
		{name: "error - its message null", input: `{"finding": null, "reviewer": "r"}`, err: "needs finding"},
		{
			name:  "success - the Agent's id over the pre-fill's, the rest of finding kept",
			input: `{"finding": {"id": "a"}, "reviewer": "r"}`,
			want:  &operantv1.Standing{Finding: &operantv1.Finding{Id: "a", Where: "x.go:3", Text: "pre"}, Reviewer: "r", Declined: true},
		},
		{
			name:  "success - an Agent's empty id over the pre-fill's",
			input: `{"finding": {"id": ""}, "reviewer": "r"}`,
			want:  &operantv1.Standing{Finding: &operantv1.Finding{Where: "x.go:3", Text: "pre"}, Reviewer: "r", Declined: true},
		},
		{
			name:    "success - an empty id where the pre-fill set no finding sets none",
			prefill: Fixed(&operantv1.Standing{}),
			input:   `{"finding": {"id": ""}, "reviewer": "r"}`,
			want:    &operantv1.Standing{Reviewer: "r"},
		},
		{
			name:    "success - the Agent's id where the pre-fill set no finding",
			prefill: Fixed(&operantv1.Standing{}),
			input:   `{"finding": {"id": "a"}, "reviewer": "r"}`,
			want:    &operantv1.Standing{Finding: &operantv1.Finding{Id: "a"}, Reviewer: "r"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fill, err := tool.Decode(tt.input)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("Decode errs %v, want %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			o := o
			if tt.prefill != nil {
				o.prefill = tt.prefill
			}
			if got := o.fill(&agentv1.Task{}, fill.(*operantv1.Standing)); !proto.Equal(got, tt.want) {
				t.Errorf("filled %v, want %v", got, tt.want)
			}
		})
	}
}

// The delegator's Charter is a list of findings; the Agent names one by its id.
func TestOffer_FillSelectsByTheAgentsKey(t *testing.T) {
	o := offer[*operantv1.Finding, *agentv1.Instructions]{
		name: "Fixer",
		prefill: func(delegator proto.Message, fill *operantv1.Finding) *operantv1.Finding {
			for _, f := range delegator.(*operantv1.Review).GetFindings() {
				if f.GetId() == fill.GetId() {
					return f
				}
			}
			return nil
		},
		fills: []fillPath{{(&operantv1.Finding{}).ProtoReflect().Descriptor().Fields().ByName("id")}},
	}
	review := &operantv1.Review{Findings: []*operantv1.Finding{{Id: "a-1", Text: "first"}, {Id: "a-2", Where: "x.go:3", Text: "second"}}}
	got := o.fill(review, &operantv1.Finding{Id: "a-2"})
	if want := (&operantv1.Finding{Id: "a-2", Where: "x.go:3", Text: "second"}); !proto.Equal(got, want) {
		t.Errorf("filled %v, want %v", got, want)
	}
	if got := o.fill(review, &operantv1.Finding{Id: "b-1"}); !proto.Equal(got, &operantv1.Finding{Id: "b-1"}) {
		t.Errorf("a nil pre-fill filled %v, want the Agent's id alone", got)
	}
	if review.GetFindings()[1].GetId() != "a-2" {
		t.Errorf("the delegator's Charter changed: %v", review)
	}
}

// byHand starts Worker-2 from workflow code, as a check or After would.
var byHand = agent.New("start_by_hand", "Starts Worker-2.", `{"type": "object"}`, func(ctx workflow.Context, _ *agent.Session, _ *agentv1.Task) (*agentv1.ToolOutput, error) {
	_, err := startWorker(ctx, "2")
	return &agentv1.ToolOutput{Output: "started"}, err
})

func TestOffer_Call(t *testing.T) {
	prefilled := Fixed(&agentv1.Task{Scope: "pre", FinishConditions: "pre-done"})
	start := func(id, input string) *agentv1.ToolCall { return call(id, "start_worker", input) }
	tests := []struct {
		name    string
		prefill func(proto.Message, *agentv1.Task) *agentv1.Task
		// turns are the Agent's calls, a reply each.
		turns [][]*agentv1.ToolCall
		// want is each call's output: an error's text or a success's ID.
		want     []string
		children []*agentv1.Task
		policy   []agent.Rule
	}{
		{
			name:  "error - a field outside agentFills starts nothing",
			turns: [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine", "finish_conditions": "mine"}`)}},
			want:  []string{"error: start_worker: finish_conditions is not yours to fill"},
		},
		{
			name:     "success - the Agent's fields over the pre-fill's",
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine"}`)}},
			want:     []string{"Test-1/Worker-1"},
			children: []*agentv1.Task{{Scope: "mine", FinishConditions: "pre-done"}},
		},
		{
			name:     "success - an Agent's empty field over one the pre-fill set",
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": ""}`)}},
			want:     []string{"Test-1/Worker-1"},
			children: []*agentv1.Task{{FinishConditions: "pre-done"}},
		},
		{
			name: "success - the pre-fill reads the delegator's Charter and a copy of the fill",
			prefill: func(delegator proto.Message, fill *agentv1.Task) *agentv1.Task {
				fill.Scope = "changed"
				return &agentv1.Task{FinishConditions: delegator.(*agentv1.Task).GetScope()}
			},
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine"}`)}},
			want:     []string{"Test-1/Worker-1"},
			children: []*agentv1.Task{{Scope: "mine", FinishConditions: "fix #7"}},
		},
		{
			name:     "error - a second call on the Charter of a live sub",
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine"}`), start("s2", `{"scope": "mine"}`)}},
			want:     []string{"Test-1/Worker-1", "error: Test-1/Worker-1 is started on this Charter and not closed"},
			children: []*agentv1.Task{{Scope: "mine", FinishConditions: "pre-done"}},
		},
		{
			name:    "error - a pre-fill that panics starts nothing",
			prefill: func(proto.Message, *agentv1.Task) *agentv1.Task { panic("no item") },
			turns:   [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine"}`)}},
			want:    []string{"error: the pre-fill failed: no item"},
		},
		{
			name:    "error - a pre-fill that panics with an empty value starts nothing",
			prefill: func(proto.Message, *agentv1.Task) *agentv1.Task { panic("") },
			turns:   [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine"}`)}},
			want:    []string{"error: the pre-fill failed: "},
		},
		{
			name:    "error - a Charter that does not marshal is not the pre-fill's panic",
			prefill: func(proto.Message, *agentv1.Task) *agentv1.Task { return &agentv1.Task{FinishConditions: "\xff"} },
			turns:   [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine"}`)}},
			want:    []string{"error: the filled Charter cannot be recorded: string field contains invalid UTF-8"},
		},
		{
			name:     "success - a sub that failed is offered again on its Charter",
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "broke"}`)}, {start("s2", `{"scope": "broke"}`)}},
			want:     []string{"Test-1/Worker-1", "Test-1/Worker-2"},
			children: []*agentv1.Task{{Scope: "broke", FinishConditions: "pre-done"}, {Scope: "broke", FinishConditions: "pre-done"}},
		},
		{
			name:     "success - a key a sub started by hand holds is skipped",
			turns:    [][]*agentv1.ToolCall{{call("h1", "start_by_hand", `{}`)}, {start("s1", `{"scope": "mine"}`)}},
			want:     []string{"started", "Test-1/Worker-1"},
			children: []*agentv1.Task{{Scope: "2"}, {Scope: "mine", FinishConditions: "pre-done"}},
		},
		{
			name: "success - a guard on the offered tool sees the Agent's fill alone, and its refusal starts no sub",
			policy: []agent.Rule{agent.Guard("start_worker", func(_ agent.Scope, fill *agentv1.Task) error {
				switch {
				case fill.GetFinishConditions() != "":
					return agent.Refuse("saw the pre-fill")
				case fill.GetScope() == "theirs":
					return agent.Refuse("not %s", fill.GetScope())
				}
				return nil
			})},
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "mine"}`), start("s2", `{"scope": "theirs"}`)}},
			want:     []string{"Test-1/Worker-1", "error: start_worker refused: not theirs"},
			children: []*agentv1.Task{{Scope: "mine", FinishConditions: "pre-done"}},
		},
		{
			name:     "success - each key is the ordinal among subs of the name",
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "one"}`), start("s2", `{"scope": "two"}`)}},
			want:     []string{"Test-1/Worker-1", "Test-1/Worker-2"},
			children: []*agentv1.Task{{Scope: "one", FinishConditions: "pre-done"}, {Scope: "two", FinishConditions: "pre-done"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefill := tt.prefill
			if prefill == nil {
				prefill = prefilled
			}
			var replies []*agentv1.CallModelOutput
			calls := 0
			for _, turn := range tt.turns {
				replies, calls = append(replies, reply("", turn...)), calls+len(turn)
			}
			got := subsCase{
				tools:   append(offerWorker(prefill), agent.Toolset{Name: "by-hand", Tools: []agent.Tool{byHand}}),
				policy:  tt.policy,
				replies: append(replies, quitReply("started")),
			}.run(t)
			if got.resume == nil {
				t.Fatalf("want continue-as-new, got %v", got.err)
			}
			var outs []string
			for _, out := range toolOutputs(got.resume)[:calls] {
				text, _, _ := strings.Cut(out.GetOutput(), "\n")
				if out.GetError() {
					text = "error: " + text
				} else if id, ok := strings.CutPrefix(text, `{"id":"`); ok {
					text = strings.TrimSuffix(id, `"}`)
				}
				outs = append(outs, text)
			}
			if !slices.Equal(outs, tt.want) {
				t.Errorf("outputs %q, want %q", outs, tt.want)
			}
			if len(got.children) != len(tt.children) {
				t.Fatalf("started %d children, want %d", len(got.children), len(tt.children))
			}
			var subs map[string]*operantv1.Sub
			if len(got.children) > 0 {
				subs = subsHeld(t, got.resume)
			}
			for i, child := range got.children {
				if !proto.Equal(child.args[0].(*agentv1.Task), tt.children[i]) {
					t.Errorf("child %d's Charter %v, want %v", i+1, child.args[0], tt.children[i])
				}
				sub := subs[child.options.WorkflowID]
				held := &agentv1.Task{}
				byHand := tt.children[i].GetFinishConditions() == ""
				if err := sub.GetCharter().UnmarshalTo(held); err != nil || sub.GetOffered() == byHand || !proto.Equal(held, tt.children[i]) {
					t.Errorf("Subs[%s] %v, want offered over %v", child.options.WorkflowID, sub, tt.children[i])
				}
			}
			// The sandbox type serves command and filesystem; operants runs here.
			if !slices.EqualFunc(got.toolsets, [][]string{{"command", "filesystem", "by-hand"}}, slices.Equal) {
				t.Errorf("requests named %q, want command, filesystem and by-hand", got.toolsets)
			}
		})
	}
}

func TestOffer_RefusedOutsideAnOperant(t *testing.T) {
	tool := Offer(workerOperant(), Fixed(&agentv1.Task{}), "scope")
	_, _, err := runFan(t, func(ctx workflow.Context) (bool, error) {
		_, err := tool.Call(Delegator(ctx), nil, &agentv1.Task{})
		return true, err
	})
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != NotDelegatorType {
		t.Errorf("want %s, got %v", NotDelegatorType, err)
	}
}

func TestFilling_Refusal(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  string
	}{
		{name: "success - a Charter", input: `{"Charter":"CgRpdGVt","Panic":""}`},
		{name: "error - a panic, as recorded since Panicked", input: `{"Charter":null,"Panicked":true,"Panic":""}`, want: "the pre-fill failed: "},
		{name: "error - a panic, as recorded before Panicked", input: `{"Charter":null,"Panic":"no item"}`, want: "the pre-fill failed: no item"},
		{name: "error - a Charter that does not marshal", input: `{"Unmarshalable":"invalid UTF-8"}`, want: "the filled Charter cannot be recorded: invalid UTF-8"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var f filling
			if err := json.Unmarshal([]byte(tt.input), &f); err != nil {
				t.Fatal(err)
			}
			if got := f.refusal(); got != tt.want {
				t.Errorf("refusal %q, want %q", got, tt.want)
			}
		})
	}
}

// The sub's sets bound its narrowing, never its delegator's grant: the
// delegator holds reposRoot's a by custody, and its Worker, narrowing, may
// reach any repository under reposRoot.
func TestOffer_Narrow(t *testing.T) {
	worker := workerOperant()
	narrowing(&worker)
	prefilled := Fixed(&agentv1.Task{FinishConditions: "pre-done"})
	start := func(id, input string) *agentv1.ToolCall { return call(id, "start_worker", input) }
	tests := []struct {
		name string
		// offer, where set, is the offered tool in place of Worker's over scope.
		offer    agent.Tool
		turns    [][]*agentv1.ToolCall
		want     []string
		children []*agentv1.Task
	}{
		{
			name:     "success - a fill inside the sub's sets, outside its delegator's grant, starts it",
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "b"}`)}},
			want:     []string{"Test-1/Worker-1"},
			children: []*agentv1.Task{{Scope: "b", FinishConditions: "pre-done"}},
		},
		{
			name:     "error - a fill outside the sub's sets starts nothing, names the field, and a good fill after it starts the sub",
			turns:    [][]*agentv1.ToolCall{{start("s1", `{"scope": "elsewhere"}`)}, {start("s2", `{"scope": "b"}`)}},
			want:     []string{"error: scope: outside what this sub may reach", "Test-1/Worker-1"},
			children: []*agentv1.Task{{Scope: "b", FinishConditions: "pre-done"}},
		},
		{
			name:  "error - a fill of several fields outside names each, in order",
			offer: Offer(worker, prefilled, "scope", "finish_conditions"),
			turns: [][]*agentv1.ToolCall{{start("s1", `{"scope": "elsewhere", "finish_conditions": "done"}`)}},
			want:  []string{"error: scope, finish_conditions: outside what this sub may reach"},
		},
		{
			name:  "error - a pre-fill outside, where the Agent fills nothing, names the pre-fill's Charter",
			offer: Offer(worker, Fixed(&agentv1.Task{Scope: "elsewhere"})),
			turns: [][]*agentv1.ToolCall{{start("s1", `{}`)}},
			want:  []string{"error: the pre-fill's Charter: outside what this sub may reach"},
		},
		{
			name: "error - a Place pick outside the sub's sets is refused as a narrowing is",
			offer: func() agent.Tool {
				op := worker
				op.Place = func(*agentv1.Task) []data.Asset {
					return []data.Asset{{Set: schemasName, Kind: papersKind, Ref: schemaRef, Path: schemaPath}}
				}
				return Offer(op, prefilled, "scope")
			}(),
			turns: [][]*agentv1.ToolCall{{start("s1", `{"scope": "b"}`)}},
			want:  []string{"error: scope: outside what this sub may reach"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tool := tt.offer
			if tool.Name == "" {
				tool = Offer(worker, prefilled, "scope")
			}
			for _, mark := range grantMarks {
				if strings.Contains(tool.Schema, mark) || strings.Contains(tool.Description, mark) {
					t.Errorf("the offered tool's schema %s or description %q holds %q", tool.Schema, tool.Description, mark)
				}
			}
			var replies []*agentv1.CallModelOutput
			calls := 0
			for _, turn := range tt.turns {
				replies, calls = append(replies, reply("", turn...)), calls+len(turn)
			}
			got := subsCase{
				tools:   []agent.Toolset{agent.Command, agent.Filesystem, Offered(tool)},
				replies: append(replies, quitReply("started")),
				origin:  &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
				edit: granting([]grant.Set{{Name: "held", Access: []grant.Access{
					{Kind: papersKind, Scope: reposRoot + "a", Level: grant.Read, Deliver: grant.Custody},
				}}}),
			}.run(t)
			if got.resume == nil {
				t.Fatalf("want continue-as-new, got %v", got.err)
			}
			var outs []string
			for _, out := range toolOutputs(got.resume)[:calls] {
				text, _, _ := strings.Cut(out.GetOutput(), "\n")
				if out.GetError() {
					text = "error: " + text
				} else if id, ok := strings.CutPrefix(text, `{"id":"`); ok {
					text = strings.TrimSuffix(id, `"}`)
				}
				outs = append(outs, text)
			}
			if !slices.Equal(outs, tt.want) {
				t.Errorf("outputs %q, want %q", outs, tt.want)
			}
			if len(got.children) != len(tt.children) {
				t.Fatalf("started %d children, want %d", len(got.children), len(tt.children))
			}
			for i, child := range got.children {
				if !proto.Equal(child.args[0].(*agentv1.Task), tt.children[i]) {
					t.Errorf("child %d's Charter %v, want %v", i+1, child.args[0], tt.children[i])
				}
			}
			// A refused call writes no Subs entry and reserves no slice.
			if n := len(got.status.GetSubs().GetSubs()); n != len(tt.children) {
				t.Errorf("Subs holds %d entries, want %d", n, len(tt.children))
			}
			if n := len(got.status.GetSpend().GetSlices()); n != len(tt.children) {
				t.Errorf("Spend holds %d slices, want %d", n, len(tt.children))
			}
			for i, in := range got.inputs {
				whole, err := protojson.Marshal(in)
				if err != nil {
					t.Fatal(err)
				}
				for _, mark := range grantMarks {
					if strings.Contains(string(whole), mark) {
						t.Errorf("model call %d holds %q", i, mark)
					}
				}
			}
		})
	}
}

// The offering records Outside alone, and only where the sub's resolution
// refuses: an offering of a sub without Grants records the bytes it recorded
// before.
func TestOffer_Filled(t *testing.T) {
	worker := workerOperant()
	narrowing(&worker)
	unrecordable := worker
	unrecordable.Narrow = func(*agentv1.Task) []grant.Access {
		return []grant.Access{{Kind: papersKind, Scope: reposRoot + "\xff", Level: grant.Read, Deliver: grant.Placed}}
	}
	tests := []struct {
		name string
		op   testOperant
		fill string
		want string
	}{
		{name: "success - a sub without Grants", op: workerOperant(), fill: "elsewhere", want: `{"Charter":"CgllbHNld2hlcmU=","Panicked":false,"Panic":"","Unmarshalable":""}`},
		{name: "success - a fill inside the sub's sets", op: worker, fill: "b", want: `{"Charter":"CgFi","Panicked":false,"Panic":"","Unmarshalable":""}`},
		{name: "error - a fill outside the sub's sets", op: worker, fill: "elsewhere", want: `{"Charter":"CgllbHNld2hlcmU=","Panicked":false,"Panic":"","Unmarshalable":"","Outside":true}`},
		{name: "error - a fill whose narrowing cannot be recorded, as the sub's start refuses it", op: unrecordable, fill: "b", want: `{"Charter":"CgFi","Panicked":false,"Panic":"","Unmarshalable":"","Outside":true}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fill := &agentv1.Task{Scope: tt.fill}
			o := offerOf(tt.op, Fixed(&agentv1.Task{}), []fillPath{{fill.ProtoReflect().Descriptor().Fields().ByName("scope")}})
			got, err := json.Marshal(o.filled(&agentv1.Task{}, fill))
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != tt.want {
				t.Errorf("recorded %s, want %s", got, tt.want)
			}
		})
	}
}
