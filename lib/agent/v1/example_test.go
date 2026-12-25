package agent_test

import (
	"embed"
	"fmt"
	"io/fs"
	"path"
	"strings"

	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

//go:embed testdata/prompt.md
var fixed string

//go:embed testdata/skill
var skills embed.FS

// A definition rendered for one Charter, and the tools it offers.
func ExampleDef() {
	skill, _ := fs.Sub(skills, "testdata/skill") //nolint:errcheck // fs.Sub fails only on an invalid path, and this one is valid
	def := agent.Def{
		Provider: "anthropic",
		Model:    "claude-example",
		Sandbox:  "container",
		Tools:    []agent.Toolset{agent.Command},
		Skills:   []agent.Skill{agent.NewSkill(skill)},
		Prompt: agent.Prompt{
			Fixed:   fixed,
			Charter: "Task: {{.Scope}}\nDone when: {{.FinishConditions}}",
		},
	}
	fmt.Println(def.Validate())
	fmt.Println(strings.SplitN(def.Prompt.Fixed, "\n", 2)[0])

	brief, err := def.Prompt.Render(&agentv1.Task{Scope: "fix #7", FinishConditions: "the tests pass"})
	fmt.Println(brief, err)
	for _, tool := range def.Offered().GetTools() {
		fmt.Print(tool.GetName(), " ")
	}
	fmt.Println()
	// Output:
	// <nil>
	// You are an author. Work in the sandbox, and stop by calling finish or quit.
	// Task: fix #7
	// Done when: the tests pass <nil>
	// run output send stop processes skill
}

// A rule that keeps writes under the Session's working directory, tried
// without an Operant. The Agent can move that directory with cd, so the rule
// is a check and not confinement: hold the boundary in the sandbox.
func ExampleGuard() {
	rule := agent.Guard("write", func(s agent.Scope, a *sandboxv1.WriteArgs) error {
		var cwd agentv1.WorkingDirectory
		if !s.Load(agent.CwdKey, &cwd) {
			return agent.Refuse("no working directory recorded")
		}
		if !strings.HasPrefix(path.Clean(a.GetPath()), cwd.GetPath()+"/") {
			return agent.Refuse("write only under %s", cwd.GetPath())
		}
		return nil
	})
	session := agent.NewSession(nil, map[string]*anypb.Any{})
	_ = session.Save(agent.CwdKey, &agentv1.WorkingDirectory{Path: "/work"}) //nolint:errcheck // a WorkingDirectory always marshals
	scope := agent.NewScope("author", "wf-1", nil, nil, session)
	for _, p := range []string{"/work/main.go", "/work/../etc/passwd"} {
		err := agent.Check([]agent.Rule{rule}, scope, "write", &sandboxv1.WriteArgs{Path: p})
		fmt.Println(p, err)
	}
	// Output:
	// /work/main.go <nil>
	// /work/../etc/passwd write only under /work (type: Refused, retryable: false)
}
