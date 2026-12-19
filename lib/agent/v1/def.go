// Package agent is an Operant's Agent: its definition and the model it calls.
// Def, Tool, Toolset, Session and Skill are pinned by spec/operant/v1/operant.md.
package agent

import (
	"errors"
	"fmt"
	"regexp"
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

var toolsetName = regexp.MustCompile(`^[a-z0-9-]+$`)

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
	sets, tools := map[string]bool{}, map[string]bool{}
	for _, set := range d.Tools {
		switch {
		case set.Name == "":
			return errors.New("agent: a toolset has no name")
		case !toolsetName.MatchString(set.Name):
			return fmt.Errorf("agent: toolset %q is not named in lower case, digits and -", set.Name)
		case set.Name == CwdKey:
			return fmt.Errorf("agent: toolset %s is named for the Session key every toolset shares", set.Name)
		case sets[set.Name]:
			return fmt.Errorf("agent: toolset %s listed twice", set.Name)
		}
		sets[set.Name] = true
		for _, tool := range set.Tools {
			if err := tool.validate(); err != nil {
				return fmt.Errorf("agent: toolset %s, tool %q: %w", set.Name, tool.Name, err)
			}
			if tools[tool.Name] {
				return fmt.Errorf("agent: tool %s offered twice", tool.Name)
			}
			tools[tool.Name] = true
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
		for _, tool := range set.Tools {
			offered.Tools = append(offered.Tools, &agentv1.Tool{Name: tool.Name, Description: tool.Description, InputSchema: tool.Schema})
		}
	}
	if len(d.Skills) > 0 {
		offered.Tools = append(offered.Tools, d.skillTool())
	}
	return offered
}
