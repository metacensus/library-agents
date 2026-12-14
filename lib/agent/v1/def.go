// Package agent is an Operant's Agent: its definition and the model it calls.
// Def, Toolset and Skill are pinned by spec/operant/v1/operant.md.
package agent

import (
	"errors"
	"fmt"
	"strings"
	"text/template"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

type Def struct {
	Provider string // required: a provider the operant worker serves
	Model    string // required: no default
	Sandbox  string // required: a type the sandboxes worker serves
	Tools    []Toolset
	Skills   []Skill
	Prompt   Prompt
}

type Prompt struct {
	Fixed   string
	Charter string
}

func (p Prompt) parse() (*template.Template, error) {
	return template.New("charter").Parse(p.Charter)
}

func (p Prompt) Render(charter proto.Message) (string, error) {
	t, err := p.parse()
	if err != nil {
		return "", err
	}
	var out strings.Builder
	if err := t.Execute(&out, charter); err != nil {
		return "", err
	}
	return out.String(), nil
}

func (d Def) Validate() error {
	if d.Provider == "" {
		return errors.New("agent: no provider")
	}
	if d.Model == "" {
		return errors.New("agent: no model")
	}
	if d.Sandbox == "" {
		return errors.New("agent: no sandbox type")
	}
	if d.Prompt.Fixed == "" {
		return errors.New("agent: no fixed prompt")
	}
	if _, err := d.Prompt.parse(); err != nil {
		return fmt.Errorf("agent: charter template: %w", err)
	}
	tools := map[string]bool{}
	for _, set := range d.Tools {
		for _, tool := range set.tools {
			if tools[tool.GetName()] {
				return fmt.Errorf("agent: tool %s offered twice", tool.GetName())
			}
			tools[tool.GetName()] = true
		}
	}
	skills := map[string]bool{}
	for i, s := range d.Skills {
		if err := s.validate(); err != nil {
			return fmt.Errorf("agent: skill %d: %w", i, err)
		}
		if skills[s.name] {
			return fmt.Errorf("agent: skill %s listed twice", s.name)
		}
		skills[s.name] = true
	}
	return nil
}

func (d Def) Offered() *agentv1.Tools {
	offered := &agentv1.Tools{}
	for _, set := range d.Tools {
		offered.Tools = append(offered.Tools, set.tools...)
	}
	if len(d.Skills) > 0 {
		offered.Tools = append(offered.Tools, d.skillTool())
	}
	return offered
}
