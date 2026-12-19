package agent

import (
	"os"
	"strings"
	"testing"
	"testing/fstest"
)

func TestDef_LoadSkill(t *testing.T) {
	long := skillFS("long", "a long one")
	long["big.md"] = &fstest.MapFile{Data: []byte(strings.Repeat(strings.Repeat("x", 39)+"\n", 1000))}
	def := Def{Skills: []Skill{
		NewSkill(os.DirFS("testdata/skill")),
		NewSkill(skillFS("other", "another")),
		NewSkill(long),
	}}
	tests := []struct {
		name  string
		input string
		want  string
		// wantWhole is got entire.
		wantWhole string
		wantErr   string
	}{
		{name: "error - input that is not JSON", input: `{"name":`, wantErr: "skill: "},
		{name: "error - an unknown field", input: `{"name":"tidy","path":"x"}`, wantErr: "unknown field"},
		{name: "error - a value of the wrong type", input: `{"name":1}`, wantErr: "skill: "},
		{name: "error - no name", input: `{}`, wantErr: `"" is not among your skills`},
		{name: "error - an unknown skill", input: `{"name":"nope"}`, wantErr: `"nope" is not among your skills`},
		{name: "error - a missing file", input: `{"name":"tidy","file":"references/none.md"}`, wantErr: `has no file "references/none.md"`},
		{name: "error - a directory", input: `{"name":"tidy","file":"references"}`, wantErr: `has no file "references"`},
		{name: "error - a path leaving the skill", input: `{"name":"tidy","file":"../../go.mod"}`, wantErr: `leaves the skill tidy`},
		{name: "error - a sibling the definition has", input: `{"name":"tidy","file":"../other/SKILL.md"}`, wantErr: `leaves the skill tidy`},
		{name: "error - an absolute path", input: `{"name":"tidy","file":"/etc/passwd"}`, wantErr: `leaves the skill tidy`},
		{name: "error - an offset past the last line", input: `{"name":"tidy","offset":7}`, wantErr: "offset 7 is past line 6, the last of SKILL.md"},
		{name: "success - SKILL.md", input: `{"name":"tidy"}`, want: "Read the diff as another's."},
		{name: "success - a reference", input: `{"name":"tidy","file":"references/checklist.md"}`, want: "Nothing in the diff is unmeant."},
		{name: "success - a path to SKILL.md", input: `{"name":"tidy","file":"./references/../SKILL.md"}`, want: "Read the diff as another's."},
		{name: "success - a file within 32 KiB comes back as it is", input: `{"name":"other"}`, wantWhole: "---\nname: other\ndescription: another\n---\nBody.\n"},
		{name: "success - a file past 32 KiB is cut on a line, naming the call reading on", input: `{"name":"long","file":"big.md"}`,
			want: `x` + "\n" + `[lines 1-819 of 1000; cut at 32 KiB; next: skill(name: "long", file: "big.md", offset: 820)]`},
		{name: "success - an offset reads on to the end", input: `{"name":"long","file":"big.md","offset":820}`, want: "x\n[lines 820-1000 of 1000]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := def.LoadSkill(tt.input)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("got %v, want an error containing %q", err, tt.wantErr)
				}
				return
			}
			if tt.wantWhole != "" && got != tt.wantWhole {
				t.Fatalf("got %q, want %q", got, tt.wantWhole)
			}
			if err != nil || !strings.Contains(got, tt.want) {
				t.Fatalf("got %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

func TestNewSkill(t *testing.T) {
	skill := NewSkill(fstest.MapFS{"SKILL.md": {Data: []byte("---\nname: a\ndescription: >-\n  does a\n  twice\n---\nBody.\n")}})
	if err := skill.validate(); err != nil {
		t.Fatal(err)
	}
	if skill.name != "a" || skill.description != "does a twice" {
		t.Errorf("got %q, %q", skill.name, skill.description)
	}
}
