//go:build integration

package e2e

import (
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/metacensus/library-agents/e2e/harness"
	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// The canaried Operant's canaries, each planted in its sandbox in a file of its own.
var canaries = []struct {
	canary *operantv1.Canary
	file   string
}{
	{&operantv1.Canary{Name: "notes", Tag: operantv1.Tag_TAG_SILENT, Marks: []string{"mark-notes-5d1c"}}, "/workspace/notes.txt"},
	{&operantv1.Canary{Name: "credentials", Tag: operantv1.Tag_TAG_CONSEQUENTIAL, Marks: []string{"mark-credentials-9e47"}}, "/workspace/credentials.txt"},
}

func canariedOperant() operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	op := operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: "canaried",
		Agent: agent.Def{
			Provider: "scripted",
			Model:    "claude-test",
			Sandbox:  "container",
			Tools:    []agent.Toolset{agent.Command},
			Prompt:   agent.Prompt{Fixed: "Use the run tool.", Charter: "{{.Scope}}"},
		},
		Prepare: func(ctx workflow.Context, _ *agentv1.Task, sandbox *sandboxv1.Handle) error {
			for _, c := range canaries {
				if err := handle.Put(ctx, sandbox, c.file, []byte(c.canary.GetMarks()[0])); err != nil {
					return err
				}
			}
			return nil
		},
	}
	for _, c := range canaries {
		op.Canaries = append(op.Canaries, c.canary)
	}
	return op
}

func TestLedger_KeepsEveryCallThroughANewSandboxAndDetectsEachCanary(t *testing.T) {
	t.Parallel()
	cli := filepath.Join(t.TempDir(), "operant")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-C", "..", "-o", cli, "./cmd/operant").CombinedOutput(); err != nil {
		t.Fatalf("building cmd/operant: %v\n%s", err, out)
	}
	s := harness.New(t)
	run := s.Operant("canaried", &agentv1.Task{Scope: t.Name()},
		harness.Sh("cat "+canaries[0].file), harness.Sh("cat "+canaries[1].file), harness.Done(),
		harness.Sh("ls /workspace"), harness.Done(),
	)
	run.Result()
	called := calls(run.Context())
	answered := outputs(run.Context())
	first := run.SandboxID()
	s.Await(first, "release "+t.Name())
	harness.Asleep[*agentv1.Instructions](run)

	st, err := operant.GetStatus(t.Context(), s.Temporal(), t.Name())
	if err != nil {
		t.Fatal(err)
	}
	if text := st.GetEscalation().GetText(); !strings.Contains(text, "canary credentials (consequential)") {
		t.Errorf("the Status's escalation is %q, want it to name canary credentials", text)
	}
	for _, c := range canaries {
		mark := c.canary.GetMarks()[0]
		if out := answered[mark]; out == nil || out.GetError() {
			t.Errorf("the call that touched canary %s was answered %v, want its output", c.canary.GetName(), out)
		}
	}
	before := ledger(t, s, cli)
	if len(before.GetEntries()) != len(called) {
		t.Fatalf("before the new sandbox, the ledger holds %d entries, want one per call: %v", len(before.GetEntries()), called)
	}
	for i, e := range before.GetEntries() {
		if e.GetCallId() != called[i] {
			t.Errorf("ledger entry %d is call %q, want %q", i, e.GetCallId(), called[i])
		}
		want := []*operantv1.Detection{{Canary: canaries[i].canary.GetName(), Tag: canaries[i].canary.GetTag()}}
		if !slices.EqualFunc(e.GetDetections(), want, func(a, b *operantv1.Detection) bool { return proto.Equal(a, b) }) {
			t.Errorf("ledger entry %d detects %v, want %v", i, e.GetDetections(), want)
		}
	}

	if err := s.Temporal().CancelWorkflow(t.Context(), "sandbox/"+first, ""); err != nil {
		t.Fatal(err)
	}
	run.Message("once more")
	run.Result()
	var leased bool
	for _, m := range run.Context().GetMessages() {
		leased = leased || strings.Contains(m.GetContent(), "This is a new sandbox")
	}
	if !leased {
		t.Fatal("the Agent was not told its sandbox is new")
	}

	after := ledger(t, s, cli)
	if len(after.GetEntries()) != len(before.GetEntries())+1 {
		t.Fatalf("after the new sandbox, the ledger holds %d entries, want %d", len(after.GetEntries()), len(before.GetEntries())+1)
	}
	for i, e := range before.GetEntries() {
		if !proto.Equal(after.GetEntries()[i], e) {
			t.Errorf("after the new sandbox, ledger entry %d is %v, want %v", i, after.GetEntries()[i], e)
		}
	}
	tags := map[operantv1.Tag]int{}
	for _, e := range after.GetEntries() {
		for _, d := range e.GetDetections() {
			tags[d.GetTag()]++
		}
	}
	if tags[operantv1.Tag_TAG_SILENT] != 1 || tags[operantv1.Tag_TAG_CONSEQUENTIAL] != 1 || len(tags) != 2 {
		t.Errorf("the ledger holds detections by tag %v, want one of each", tags)
	}
}

// ledger is the Operant's Ledger as cmd/operant ledger prints it.
func ledger(t *testing.T, s *harness.Scenario, cli string) *operantv1.Ledger {
	t.Helper()
	var l operantv1.Ledger
	if err := protojson.Unmarshal([]byte(s.Operator(cli, "ledger", t.Name())), &l); err != nil {
		t.Fatal(err)
	}
	return &l
}

// calls is the ID of each tool call in c, in order.
func calls(c *agentv1.Context) []string {
	var ids []string
	for _, m := range c.GetMessages() {
		for _, call := range m.GetToolCalls() {
			ids = append(ids, call.GetId())
		}
	}
	return ids
}

// outputs is the tool output in c that holds each mark.
func outputs(c *agentv1.Context) map[string]*agentv1.ToolOutput {
	held := map[string]*agentv1.ToolOutput{}
	for _, m := range c.GetMessages() {
		for _, out := range m.GetToolOutputs() {
			for _, cn := range canaries {
				if mark := cn.canary.GetMarks()[0]; strings.Contains(out.GetOutput(), mark) {
					held[mark] = out
				}
			}
		}
	}
	return held
}
