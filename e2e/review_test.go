//go:build integration

package e2e

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
)

const reviewed = "/workspace/out.txt"

// reviewOperant writes reviewed, which must exist, then passes its reviewer:
// reader, or judge where judge holds.
func reviewOperant(name string, judge bool) operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	reviewer := "reader"
	if judge {
		reviewer = "judge"
	}
	type gate = operant.Gate[*agentv1.Task, *agentv1.Instructions]
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: name,
		Agent: agent.Def{
			Provider: "scripted",
			Model:    "claude-test",
			Sandbox:  "container",
			Tools:    []agent.Toolset{agent.Command, agent.Filesystem},
			Prompt:   agent.Prompt{Fixed: "Write the file.", Charter: "{{.Scope}}"},
		},
		Conclude: []operant.Stage[*agentv1.Task, *agentv1.Instructions]{
			{Gates: []gate{operant.Command[*agentv1.Task, *agentv1.Instructions]("exists", "test -s "+reviewed)}},
			{Gates: []gate{operant.Review(operant.Reviewer[*agentv1.Task, *agentv1.Instructions]{
				Name: reviewer,
				Agent: agent.Def{
					Provider: "scripted",
					Model:    "claude-test",
					Tools:    []agent.Toolset{agent.FilesystemRead},
					Prompt:   agent.Prompt{Fixed: "Review the file."},
				},
				Brief: "Review " + reviewed + " against: {{.Charter.Scope}}",
				Judge: judge,
			})}},
		},
	}
}

func review(id, where, text string) map[string]any {
	finding := map[string]any{"where": where, "text": text}
	if id != "" {
		finding["id"] = id
	}
	return finding
}

func findings(f ...map[string]any) harness.Reply {
	return harness.Call("finish").With("findings", append([]map[string]any{}, f...))
}

func declined(id, reason string) harness.Reply {
	return harness.Done().With("declined", []map[string]any{{"finding_id": id, "reason": reason}})
}

func TestReview_TheAgentAppliesOneFindingAndDeclinesOneAndTheResultStands(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	reviewer := func(n int) string { return fmt.Sprintf("%s/review/reader/%d", t.Name(), n) }
	reading, edited := harness.NewPause(t), harness.NewPause(t)
	read := harness.Call("read").With("path", reviewed)
	first := s.Script(reviewer(1),
		read.At(reading),
		harness.Call("write").With("path", reviewed).With("content", "reviewed\n"),
		read,
		findings(review("", reviewed, "say beta"), review("", reviewed, "add a title")),
	)
	second := s.Script(reviewer(2), read, findings())
	run := s.Operant("review", &agentv1.Task{Scope: "one line"},
		harness.Call("write").With("path", reviewed).With("content", "alpha\n"),
		harness.Done(),
		harness.Call("edit").With("path", reviewed).With("old", "alpha").With("new", "beta").At(edited),
		declined("reader-2", "the brief asks for one line"),
	)

	reading.Reached(t)
	sandboxID := run.SandboxID()
	if got, want := leases(t, s, sandboxID), []string{"MODE_READ " + t.Name(), "MODE_READ " + reviewer(1)}; !slices.Equal(got, want) {
		t.Errorf("while the reviewer reads, the sandbox's leases are %q, want %q", got, want)
	}
	reading.Resume()
	edited.Reached(t)
	if got, want := leases(t, s, sandboxID), []string{"MODE_WRITE " + t.Name()}; !slices.Equal(got, want) {
		t.Errorf("once the feedback lands, the sandbox's leases are %q, want %q", got, want)
	}
	var feedback []string
	for _, m := range run.Context().GetMessages() {
		if m.GetRole() == "user" && strings.Contains(m.GetContent(), "reader-") {
			feedback = append(feedback, m.GetContent())
		}
	}
	if len(feedback) != 1 || !strings.Contains(feedback[0], "[reader-1]") || !strings.Contains(feedback[0], "[reader-2]") {
		t.Errorf("the Agent's context holds feedback %q, want one entry naming reader-1 and reader-2", feedback)
	}
	edited.Resume()

	result := harness.Asleep[*agentv1.Instructions](run)
	if result.Output.GetText() != "step 1" || len(result.LeftOut) != 0 {
		t.Errorf("the Result is %q with LeftOut %q, want step 1 with none", result.Output.GetText(), result.LeftOut)
	}
	outputs := toolOutputs(first.Context())
	if len(outputs) != 3 || !strings.HasPrefix(outputs[0].GetOutput(), "alpha\n") || !outputs[1].GetError() || outputs[2].GetOutput() != outputs[0].GetOutput() {
		t.Errorf("the first reviewer's read, write and read answered %q, want alpha, an error, and alpha unchanged", outputs)
	}
	if outputs := toolOutputs(second.Context()); len(outputs) != 1 || !strings.HasPrefix(outputs[0].GetOutput(), "beta\n") {
		t.Errorf("the second reviewer read %q, want beta", outputs)
	}
	var briefed bool
	for _, m := range second.Context().GetMessages() {
		briefed = briefed || strings.Contains(m.GetContent(), "The author changed the work.") && strings.Contains(m.GetContent(), "The author declined: the brief asks for one line")
	}
	if !briefed {
		t.Error("the second reviewer's context does not name the change and the decline's reason")
	}
	if shared := sharedMessages(run.Context(), second.Context()); len(shared) > 0 {
		t.Errorf("the second reviewer's context holds the Agent's messages %q", shared)
	}
}

func TestReview_AHeldFindingDeclinedAgainIsDisputed(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	reviewer := func(n int) string { return fmt.Sprintf("%s/review/reader/%d", t.Name(), n) }
	s.Script(reviewer(1), findings(review("", reviewed, "add a title")))
	s.Script(reviewer(2), findings(review("reader-1", reviewed, "add a title")))
	s.Script(reviewer(3), findings())
	run := s.Operant("review", &agentv1.Task{Scope: "one line"},
		harness.Call("write").With("path", reviewed).With("content", "alpha\n"),
		harness.Done(),
		declined("reader-1", "the brief asks for one line"),
		declined("reader-1", "a title is a second line"),
	)

	result := harness.Asleep[*agentv1.Instructions](run)
	want := []string{"disputed: reader: " + reviewed + ": add a title (declined: the brief asks for one line; a title is a second line)"}
	if result.Output.GetText() != "step 2" || !slices.Equal(result.LeftOut, want) {
		t.Errorf("the Result is %q with LeftOut %q, want step 2 with %q", result.Output.GetText(), result.LeftOut, want)
	}
}

func TestReview_AJudgesHeldFindingIsLeftOut(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	judge := func(n int) string { return fmt.Sprintf("%s/review/judge/%d", t.Name(), n) }
	s.Script(judge(1), findings(review("", reviewed, "add a title")))
	s.Script(judge(2), findings(review("judge-1", reviewed, "add a title")))
	run := s.Operant("review-judge", &agentv1.Task{Scope: "one line"},
		harness.Call("write").With("path", reviewed).With("content", "alpha\n"),
		harness.Done(),
		declined("judge-1", "the brief asks for one line"),
	)

	result := harness.Asleep[*agentv1.Instructions](run)
	want := []string{"judge: " + reviewed + ": add a title (declined: the brief asks for one line)"}
	if result.Output.GetText() != "step 1" || !slices.Equal(result.LeftOut, want) {
		t.Errorf("the Result is %q with LeftOut %q, want step 1 with %q", result.Output.GetText(), result.LeftOut, want)
	}
}

// leases is each of the sandbox's leases as its mode and holder, sorted.
func leases(t *testing.T, s *harness.Scenario, sandboxID string) []string {
	t.Helper()
	value, err := s.Temporal().QueryWorkflow(t.Context(), "sandbox/"+sandboxID, "", sandboxv1.GetLeasesQueryName)
	if err != nil {
		t.Fatal(err)
	}
	var out sandboxv1.GetLeasesOutput
	if err := value.Get(&out); err != nil {
		t.Fatal(err)
	}
	var held []string
	for _, l := range out.GetLeases() {
		held = append(held, l.GetMode().String()+" "+l.GetOwner().GetWorkflowId())
	}
	slices.Sort(held)
	return held
}

func toolOutputs(c *agentv1.Context) []*agentv1.ToolOutput {
	var outputs []*agentv1.ToolOutput
	for _, m := range c.GetMessages() {
		outputs = append(outputs, m.GetToolOutputs()...)
	}
	return outputs
}

// sharedMessages is the text of each message of a's that b also holds.
func sharedMessages(a, b *agentv1.Context) []string {
	texts := func(c *agentv1.Context) []string {
		var all []string
		for _, m := range c.GetMessages() {
			all = append(all, m.GetContent())
			for _, out := range m.GetToolOutputs() {
				all = append(all, out.GetOutput())
			}
		}
		return slices.DeleteFunc(all, func(s string) bool { return s == "" })
	}
	theirs := texts(b)
	return slices.DeleteFunc(texts(a), func(s string) bool { return !slices.Contains(theirs, s) })
}
