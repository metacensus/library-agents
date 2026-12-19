package agent

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"

	"sigs.k8s.io/yaml"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
)

type Skill struct {
	name, description string
	fsys              fs.FS
	err               error // from NewSkill, reported by Validate
}

func NewSkill(fsys fs.FS) Skill {
	s := Skill{fsys: fsys}
	doc, err := fs.ReadFile(fsys, "SKILL.md")
	if err != nil {
		s.err = err
		return s
	}
	head, ok := bytes.CutPrefix(doc, []byte("---\n"))
	if ok {
		head, _, ok = bytes.Cut(head, []byte("\n---"))
	}
	if !ok {
		s.err = errors.New("SKILL.md has no frontmatter")
		return s
	}
	var front struct{ Name, Description string }
	if err := yaml.Unmarshal(head, &front); err != nil {
		s.err = fmt.Errorf("SKILL.md frontmatter: %w", err)
		return s
	}
	s.name, s.description = front.Name, front.Description
	return s
}

func (s Skill) validate() error {
	switch {
	case s.err != nil:
		return s.err
	case s.name == "":
		return errors.New("SKILL.md has no name")
	case s.description == "":
		return fmt.Errorf("skill %s has no description", s.name)
	}
	return nil
}

// skillTool lists each skill in its description, and makes name an enum of them.
func (d Def) skillTool() *agentv1.Tool {
	var names []string
	var description strings.Builder
	description.WriteString("Loads a skill's instructions, or one file it links. Your skills:")
	for _, s := range d.Skills {
		names = append(names, s.name)
		fmt.Fprintf(&description, "\n- %s: %s", s.name, s.description)
	}
	schema, _ := json.Marshal(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"name":   map[string]any{"type": "string", "enum": names},
			"file":   map[string]any{"type": "string", "description": "Relative to the skill's SKILL.md, which is the default."},
			"offset": map[string]any{"type": "integer", "description": "The first line, from 1; 1 when unset."},
		},
		"required": []string{"name"},
	})
	return &agentv1.Tool{Name: "skill", Description: description.String(), InputSchema: string(schema)}
}

func (d Def) LoadSkill(input string) (string, error) {
	var in struct {
		Name, File string
		Offset     uint64
	}
	dec := json.NewDecoder(strings.NewReader(input))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		return "", fmt.Errorf("skill: %w", err)
	}
	i := slices.IndexFunc(d.Skills, func(s Skill) bool { return s.name == in.Name })
	if i < 0 {
		return "", fmt.Errorf("%q is not among your skills", in.Name)
	}
	file := path.Clean(cmp.Or(in.File, "SKILL.md"))
	if !fs.ValidPath(file) {
		return "", fmt.Errorf("%q leaves the skill %s", in.File, in.Name)
	}
	doc, err := fs.ReadFile(d.Skills[i].fsys, file)
	if err != nil {
		return "", fmt.Errorf("skill %s has no file %q", in.Name, in.File)
	}
	// Lines counted as read counts them: an unended last line is one.
	total := uint64(bytes.Count(doc, []byte("\n")))
	if len(doc) > 0 && doc[len(doc)-1] != '\n' {
		total++
	}
	first := max(in.Offset, 1)
	if first > max(total, 1) {
		return "", fmt.Errorf("offset %d is past line %d, the last of %s", first, total, file)
	}
	text := doc
	for range first - 1 {
		_, text, _ = bytes.Cut(text, []byte("\n"))
	}
	output, _, _ := sandbox.Page(text, first, total, func(offset uint64) string {
		return fmt.Sprintf("next: skill(name: %q, file: %q, offset: %d)", in.Name, file, offset)
	})
	return output, nil
}
