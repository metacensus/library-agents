package agent

import (
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

func skillFS(name, description string) fstest.MapFS {
	return fstest.MapFS{"SKILL.md": {Data: []byte("---\nname: " + name + "\ndescription: " + description + "\n---\nBody.\n")}}
}

// valid is a definition Validate accepts, changed by edit.
func valid(edit func(*Def)) Def {
	d := Def{Model: "m", Sandbox: "container", Prompt: Prompt{Fixed: "f"}}
	if edit != nil {
		edit(&d)
	}
	return d
}

// tool is a Tool Validate accepts, changed by edit.
func tool(edit func(*Tool)) Tool {
	t := New("count", "Counts the lines, words and bytes of a file.", `{"type":"object"}`,
		func(workflow.Context, *Session, *emptypb.Empty) (*agentv1.ToolOutput, error) {
			return &agentv1.ToolOutput{}, nil
		})
	if edit != nil {
		edit(&t)
	}
	return t
}

func toolset(name string, tools ...Tool) Toolset {
	return Toolset{Name: name, Tools: tools}
}

func TestDef_Validate(t *testing.T) {
	tests := []struct {
		name    string
		def     Def
		wantErr string
	}{
		{name: "error - an empty model", def: valid(func(d *Def) { d.Model = "" }), wantErr: "no model"},
		{name: "error - an empty sandbox", def: valid(func(d *Def) { d.Sandbox = "" }), wantErr: "no sandbox type"},
		{name: "error - an empty fixed prompt", def: valid(func(d *Def) { d.Prompt.Fixed = "" }), wantErr: "no fixed prompt"},
		{name: "error - a template that does not parse", def: valid(func(d *Def) { d.Prompt.Charter = "{{.Scope" }), wantErr: "charter template"},
		{name: "error - a skill without frontmatter", def: valid(func(d *Def) {
			d.Skills = []Skill{NewSkill(fstest.MapFS{"SKILL.md": {Data: []byte("Body.\n")}})}
		}), wantErr: "no frontmatter"},
		{name: "error - a skill without SKILL.md", def: valid(func(d *Def) { d.Skills = []Skill{NewSkill(fstest.MapFS{})} }), wantErr: "SKILL.md"},
		{name: "error - a skill without a name", def: valid(func(d *Def) { d.Skills = []Skill{NewSkill(skillFS("", "d"))} }), wantErr: "no name"},
		{name: "error - a skill without a description", def: valid(func(d *Def) { d.Skills = []Skill{NewSkill(skillFS("a", ""))} }), wantErr: "no description"},
		{name: "error - two skills of one name", def: valid(func(d *Def) {
			d.Skills = []Skill{NewSkill(skillFS("a", "d")), NewSkill(skillFS("a", "e"))}
		}), wantErr: "skill a listed twice"},
		{name: "error - a toolset listed twice", def: valid(func(d *Def) { d.Tools = []Toolset{Command, Command} }), wantErr: "toolset command listed twice"},
		{name: "error - a toolset without a name", def: valid(func(d *Def) { d.Tools = []Toolset{{Tools: Command.Tools}} }), wantErr: "a toolset has no name"},
		{name: "error - a toolset named out of lower case, digits and -", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("Count_2", tool(nil))} }), wantErr: `toolset "Count_2" is not named`},
		{name: "error - a tool offered twice across toolsets", def: valid(func(d *Def) {
			d.Tools = []Toolset{Command, toolset("count", tool(func(t *Tool) { t.Name = "run" }))}
		}), wantErr: "tool run offered twice"},
		{name: "error - a tool without a name", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Name = "" }))} }), wantErr: "no name"},
		{name: "error - a tool without a schema", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Schema = "" }))} }), wantErr: "no schema"},
		{name: "error - a tool whose schema is not a JSON object", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Schema = `["object"]` }))} }), wantErr: "not a JSON object"},
		{name: "error - a tool whose schema does not parse", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Schema = `{"type":` }))} }), wantErr: "not a JSON object"},
		{name: "error - a tool without Decode", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Decode = nil }))} }), wantErr: "no Decode"},
		{name: "error - a tool without Call", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Call = nil }))} }), wantErr: "no Call"},
		{name: "error - a tool named skill", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Name = "skill" }))} }), wantErr: "the Operant's own"},
		{name: "error - a tool named finish", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Name = "finish" }))} }), wantErr: "the Operant's own"},
		{name: "error - a tool named quit", def: valid(func(d *Def) { d.Tools = []Toolset{toolset("count", tool(func(t *Tool) { t.Name = "quit" }))} }), wantErr: "the Operant's own"},
		{name: "success - the required parts", def: valid(nil)},
		{
			name: "success - every part",
			def: valid(func(d *Def) {
				d.Tools = []Toolset{Command, Filesystem, toolset("count-2", tool(nil))}
				d.Skills = []Skill{NewSkill(skillFS("a", "d")), NewSkill(skillFS("b", "e"))}
				d.Prompt.Charter = "{{.Scope}}"
			}),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.def.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("got %v, want an error containing %q", err, tt.wantErr)
			}
		})
	}
}

func names(tools *agentv1.Tools) []string {
	var out []string
	for _, tool := range tools.GetTools() {
		out = append(out, tool.GetName())
	}
	return out
}

func TestDef_Offered(t *testing.T) {
	skills := []Skill{NewSkill(skillFS("a", "does a")), NewSkill(skillFS("b", "does b"))}
	tests := []struct {
		name string
		def  Def
		want []string
	}{
		{name: "success - nothing", def: Def{}},
		{name: "success - a toolset", def: Def{Tools: []Toolset{Filesystem}}, want: []string{"read", "list", "search", "write", "edit"}},
		{name: "success - toolsets in order", def: Def{Tools: []Toolset{Filesystem, Command}}, want: []string{"read", "list", "search", "write", "edit", "run", "output", "send", "stop", "processes"}},
		{name: "success - skills add skill last", def: Def{Tools: []Toolset{Command}, Skills: skills}, want: []string{"run", "output", "send", "stop", "processes", "skill"}},
		{name: "success - skills alone", def: Def{Skills: skills}, want: []string{"skill"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			offered := tt.def.Offered()
			if got := names(offered); !slices.Equal(got, tt.want) {
				t.Fatalf("offered %v, want %v", got, tt.want)
			}
			if _, err := toTools(offered); err != nil {
				t.Errorf("the model client refuses them: %v", err)
			}
		})
	}
}

func TestDef_Offered_skillTool(t *testing.T) {
	def := Def{Skills: []Skill{NewSkill(skillFS("a", "does a")), NewSkill(skillFS("b", "does b"))}}
	tool := def.Offered().GetTools()[0]
	for _, want := range []string{"- a: does a", "- b: does b"} {
		if !strings.Contains(tool.GetDescription(), want) {
			t.Errorf("description %q lacks %q", tool.GetDescription(), want)
		}
	}
	if want := `"name":{"enum":["a","b"],"type":"string"}`; !strings.Contains(tool.GetInputSchema(), want) {
		t.Errorf("schema %s lacks %s", tool.GetInputSchema(), want)
	}
}

func TestPrompt_Render(t *testing.T) {
	task := &agentv1.Task{Scope: "fix #7", FinishConditions: "tests pass"}
	tests := []struct {
		name    string
		charter string
		task    proto.Message
		want    string
		wantErr string
	}{
		{name: "error - a field not on the Charter", charter: "{{.Issue}}", task: task, wantErr: "can't evaluate field Issue"},
		{name: "error - a path through an unset message", charter: "{{.Context.Messages}}", task: &agentv1.State{}, wantErr: "nil pointer"},
		{name: "error - a template that does not parse", charter: "{{.Scope", task: task, wantErr: "unclosed action"},
		{name: "success - a field filled", charter: "Do {{.Scope}}; done when {{.FinishConditions}}.", task: task, want: "Do fix #7; done when tests pass."},
		{name: "success - an unset message guarded", charter: "{{with .Context}}messages{{else}}none{{end}}", task: &agentv1.State{}, want: "none"},
		{name: "success - no template", charter: "Plain.", task: task, want: "Plain."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Prompt{Charter: tt.charter}.Render(tt.task)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got %v, want an error containing %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("got %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}
