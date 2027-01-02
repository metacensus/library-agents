package agent

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func skillFS(name, description string) fstest.MapFS {
	return fstest.MapFS{"SKILL.md": {Data: []byte("---\nname: " + name + "\ndescription: " + description + "\n---\nBody.\n")}}
}

// valid is a definition Validate accepts, changed by edit.
func valid(edit func(*Def)) Def {
	d := Def{Provider: "p", Model: "m", Sandbox: "container", Prompt: Prompt{Fixed: "f"}}
	if edit != nil {
		edit(&d)
	}
	return d
}

// counts is a toolset of one tool, changed by edit.
func counts(edit func(*Tool)) Toolset {
	tool := New("count", "Counts the lines, words and bytes of a file.", `{"type":"object"}`,
		func(workflow.Context, *Session, *emptypb.Empty) (*agentv1.ToolOutput, error) { return nil, nil })
	if edit != nil {
		edit(&tool)
	}
	return Toolset{Name: "count-2", Tools: []Tool{tool}}
}

func TestDef_Validate(t *testing.T) {
	type testCase struct {
		name    string
		def     Def
		wantErr string
	}
	tests := []testCase{
		{name: "error - a model with no provider", def: valid(func(d *Def) { d.Provider = "" }), wantErr: "a model with no provider and no job"},
		{name: "error - a provider with no model", def: valid(func(d *Def) { d.Model = "" }), wantErr: "a provider with no model"},
		{name: "success - a model with no provider, beside a job", def: valid(func(d *Def) { d.Provider, d.Job.Type = "", "author" })},
		{name: "error - neither provider nor model, and no job", def: valid(func(d *Def) { d.Provider, d.Model = "", "" }), wantErr: "no provider and model, and no job"},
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
		{name: "error - Filesystem and FilesystemRead", def: valid(func(d *Def) { d.Tools = []Toolset{Filesystem, FilesystemRead} }), wantErr: "toolset filesystem listed twice"},
		{name: "error - a toolset listed twice", def: valid(func(d *Def) { d.Tools = []Toolset{Command, Command} }), wantErr: "toolset command listed twice"},
		{name: "error - a job type outside its pattern", def: valid(func(d *Def) { d.Job.Type = "Review" }), wantErr: `job type "Review" is not`},
		{name: "error - a job allowing what is not a provider name", def: valid(func(d *Def) { d.Job.Allow = []string{"p", "a b"} }), wantErr: `job allows "a b", which is not a provider name`},
		{name: "error - a job data class that is no class name", def: valid(func(d *Def) { d.Job.Data = "Not A Class" }), wantErr: `job data "Not A Class"`},
		{name: "error - a job data class with a pinned provider", def: valid(func(d *Def) { d.Job.Data = "confidential" }), wantErr: "a pinned provider is no cleared route"},
		{name: "success - a job data class on a job", def: valid(func(d *Def) { d.Provider, d.Model, d.Job.Type, d.Job.Data = "", "", "review", "confidential" })},
		{name: "error - a job allowing a provider twice", def: valid(func(d *Def) { d.Job.Allow = []string{"p", "q", "p"} }), wantErr: "job allows p twice"},
		{name: "error - a job allowing other providers than the pinned one", def: valid(func(d *Def) { d.Job.Allow = []string{"q"} }), wantErr: "job's allow leaves out p, the pinned provider"},
		{name: "success - the required parts", def: valid(nil)},
		{name: "success - a job that allows every provider", def: valid(func(d *Def) { d.Job.Type = "review-2" })},
		{name: "success - a job allowing providers with no type", def: valid(func(d *Def) { d.Job.Allow = []string{"p"} })},
		{name: "success - a job and no pinned model", def: valid(func(d *Def) { d.Provider, d.Model, d.Job.Type = "", "", "author" })},
		{name: "success - a job and no pinned model, allowing any providers", def: valid(func(d *Def) { d.Provider, d.Model, d.Job = "", "", Job{Type: "author", Allow: []string{"q"}} })},
		{name: "success - a job allowing the pinned provider", def: valid(func(d *Def) { d.Job = Job{Type: "author", Allow: []string{"q", "p"}} })},
		{
			name: "success - every part",
			def: valid(func(d *Def) {
				d.Tools = []Toolset{Command, Filesystem, counts(nil)}
				d.Skills = []Skill{NewSkill(skillFS("a", "d")), NewSkill(skillFS("b", "e"))}
				d.Prompt.Charter = "{{.Scope}}"
			}),
		},
	}
	for name, wantErr := range map[string]string{"": "a toolset has no name", "Count_2": `toolset "Count_2" is not named`, CwdKey: "toolset cwd is named for the Session key"} {
		tests = append(tests, testCase{name: fmt.Sprintf("error - a toolset named %q", name), wantErr: wantErr, def: valid(func(d *Def) {
			d.Tools = []Toolset{{Name: name, Tools: Command.Tools}}
		})})
	}
	for _, bad := range []struct {
		name, wantErr string
		edit          func(*Tool)
	}{
		{"offered by another toolset", "tool run offered twice", func(t *Tool) { t.Name = "run" }},
		{"without a name", "no name", func(t *Tool) { t.Name = "" }},
		{"named skill", "the Operant's own", func(t *Tool) { t.Name = "skill" }},
		{"named finish", "the Operant's own", func(t *Tool) { t.Name = "finish" }},
		{"named quit", "the Operant's own", func(t *Tool) { t.Name = "quit" }},
		{"without a schema", "not a JSON object", func(t *Tool) { t.Schema = "" }},
		{"whose schema is a list", "not a JSON object", func(t *Tool) { t.Schema = `["object"]` }},
		{"whose schema does not parse", "not a JSON object", func(t *Tool) { t.Schema = `{"type":` }},
		{"without Decode", "no Decode", func(t *Tool) { t.Decode = nil }},
		{"without Call", "no Call", func(t *Tool) { t.Call = nil }},
	} {
		tests = append(tests, testCase{name: "error - a tool " + bad.name, wantErr: bad.wantErr, def: valid(func(d *Def) {
			d.Tools = []Toolset{Command, counts(bad.edit)}
		})})
	}
	allows := func(tool string) Rule { return Guard(tool, func(Scope, *emptypb.Empty) error { return nil }) }
	byHand := counts(func(t *Tool) { t.arg = "" })
	for _, rule := range []struct {
		name, wantErr string
		tools         []Toolset
		rule          Rule
	}{
		{name: "error - a zero rule", tools: []Toolset{counts(nil)}, wantErr: "rule 0: a rule Guard did not build"},
		{name: "error - a rule naming skill", tools: []Toolset{counts(nil)}, rule: allows("skill"), wantErr: "rule 0: skill is the Operant's own tool"},
		{name: "error - a rule naming finish", tools: []Toolset{counts(nil)}, rule: allows("finish"), wantErr: "rule 0: finish is the Operant's own tool"},
		{name: "error - a rule naming quit", tools: []Toolset{counts(nil)}, rule: allows("quit"), wantErr: "rule 0: quit is the Operant's own tool"},
		{name: "error - a rule naming a tool no toolset offers", tools: []Toolset{counts(nil)}, rule: allows("write"), wantErr: "rule 0: no toolset offers write"},
		{
			name: "error - a rule over another type than New built the tool for", tools: []Toolset{counts(nil)},
			rule:    Guard("count", func(Scope, *agentv1.Task) error { return nil }),
			wantErr: "rule 0: count takes google.protobuf.Empty, not agent.v1.Task",
		},
		{name: "success - a rule over the type New built the tool for", tools: []Toolset{Command, counts(nil)}, rule: allows("count")},
		{name: "success - a rule on a tool built by hand, its type checked per call", tools: []Toolset{byHand}, rule: Guard("count", func(Scope, *agentv1.Task) error { return nil })},
	} {
		tests = append(tests, testCase{name: rule.name, wantErr: rule.wantErr, def: valid(func(d *Def) {
			d.Tools, d.Policy = rule.tools, []Rule{rule.rule}
		})})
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
		name        string
		def         Def
		want        []string
		wantGuarded []string
	}{
		{name: "success - nothing", def: Def{}},
		{name: "success - a toolset", def: Def{Tools: []Toolset{Filesystem}}, want: []string{"read", "list", "search", "write", "edit"}},
		{name: "success - a read-only toolset", def: Def{Tools: []Toolset{FilesystemRead}}, want: []string{"read", "list", "search"}},
		{name: "success - toolsets in order", def: Def{Tools: []Toolset{Filesystem, Command}}, want: []string{"read", "list", "search", "write", "edit", "run", "output", "send", "stop", "processes"}},
		{name: "success - skills add skill last", def: Def{Tools: []Toolset{Command}, Skills: skills}, want: []string{"run", "output", "send", "stop", "processes", "skill"}},
		{name: "success - skills alone", def: Def{Skills: skills}, want: []string{"skill"}},
		{
			name: "success - each tool a rule names is guarded",
			def: Def{Tools: []Toolset{Command}, Policy: []Rule{
				Guard("send", func(Scope, *sandboxv1.SendArgs) error { return nil }),
				Guard("run", func(Scope, *sandboxv1.RunArgs) error { return nil }),
				Guard("run", func(Scope, *sandboxv1.RunArgs) error { return nil }),
			}},
			want: []string{"run", "output", "send", "stop", "processes"}, wantGuarded: []string{"run", "send"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			offered := tt.def.Offered()
			if got := names(offered); !slices.Equal(got, tt.want) {
				t.Fatalf("offered %v, want %v", got, tt.want)
			}
			var guarded []string
			for _, tool := range offered.GetTools() {
				if tool.GetGuarded() {
					guarded = append(guarded, tool.GetName())
				}
			}
			if !slices.Equal(guarded, tt.wantGuarded) {
				t.Errorf("guarded %v, want %v", guarded, tt.wantGuarded)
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

func TestFilesystemRead(t *testing.T) {
	if !FilesystemRead.ReadOnly || Filesystem.ReadOnly || Command.ReadOnly {
		t.Errorf("ReadOnly: FilesystemRead %t, Filesystem %t, Command %t", FilesystemRead.ReadOnly, Filesystem.ReadOnly, Command.ReadOnly)
	}
	if FilesystemRead.Name != Filesystem.Name {
		t.Errorf("named %q, want %q", FilesystemRead.Name, Filesystem.Name)
	}
	var want []Tool
	for _, name := range []string{"read", "list", "search"} {
		i := slices.IndexFunc(Filesystem.Tools, func(tool Tool) bool { return tool.Name == name })
		if i < 0 {
			t.Fatalf("Filesystem has no tool %s", name)
		}
		want = append(want, Filesystem.Tools[i])
	}
	if len(FilesystemRead.Tools) != len(want) {
		t.Fatalf("%d tools, want %d", len(FilesystemRead.Tools), len(want))
	}
	for i, tool := range FilesystemRead.Tools {
		if tool.Name != want[i].Name || tool.Description != want[i].Description || tool.Schema != want[i].Schema {
			t.Errorf("tool %s differs from Filesystem's", tool.Name)
		}
	}
}

func TestPick_missing(t *testing.T) {
	defer func() {
		if got := recover(); got != "toolset filesystem: no tool nope" {
			t.Errorf("recovered %v", got)
		}
	}()
	pick(Filesystem, "read", "nope")
}
