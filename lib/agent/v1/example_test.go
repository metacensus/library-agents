package agent_test

import (
	"embed"
	"fmt"
	"io/fs"
	"strings"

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
