package agent_test

import (
	"embed"
	"fmt"
	"io/fs"
	"strings"

	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

//go:embed testdata/prompt.md
var fixed string

//go:embed testdata/skill
var skills embed.FS

// A definition rendered for one Charter, and the tools it offers.
func ExampleDef() {
	skill, _ := fs.Sub(skills, "testdata/skill")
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

// A rule that keeps writes under the Charter's working directory, tried
// without an Operant.
func ExampleGuard() {
	rule := agent.Guard("write", func(s agent.Scope, a *agentv1.WorkingDirectory) error {
		var cwd agentv1.WorkingDirectory
		if !s.Load(agent.CwdKey, &cwd) {
			return agent.Refuse("no working directory recorded")
		}
		if !strings.HasPrefix(a.GetPath(), cwd.GetPath()+"/") {
			return agent.Refuse("write only under %s", cwd.GetPath())
		}
		return nil
	})
	held, _ := anypb.New(&agentv1.WorkingDirectory{Path: "/work"})
	scope := agent.NewScope("author", "wf-1", nil, nil, agent.NewSession(nil, map[string]*anypb.Any{agent.CwdKey: held}))
	for _, path := range []string{"/work/main.go", "/etc/passwd"} {
		fmt.Println(agent.Check([]agent.Rule{rule}, scope, "write", &agentv1.WorkingDirectory{Path: path}) == nil)
	}
	err := agent.Check([]agent.Rule{rule}, scope, "write", &agentv1.WorkingDirectory{Path: "/etc/passwd"})
	fmt.Println(strings.SplitN(err.Error(), " (", 2)[0])
	// Output:
	// true
	// false
	// write only under /work
}
