// Package agent is an Operant's Agent: its definition and the model it calls.
// Def, Tool, Toolset, Session and Skill are pinned by spec/operant/v1/operant.md.
package agent

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"text/template"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	"github.com/metacensus/library-agents/internal/toolset"
)

type Def struct {
	Provider string // required: a provider the operant worker serves
	Model    string // required: no default
	Sandbox  string // required: a type the sandboxes worker serves
	Tools    []Toolset
	Policy   []Rule // every rule naming a tool guards its calls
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
	sets, tools := map[string]bool{}, map[string]Tool{}
	for _, set := range d.Tools {
		if err := toolset.CheckName(set.Name); err != nil {
			return fmt.Errorf("agent: %w", err)
		}
		if sets[set.Name] {
			return fmt.Errorf("agent: toolset %s listed twice", set.Name)
		}
		sets[set.Name] = true
		for _, tool := range set.Tools {
			if err := tool.validate(); err != nil {
				return fmt.Errorf("agent: toolset %s, tool %q: %w", set.Name, tool.Name, err)
			}
			if _, ok := tools[tool.Name]; ok {
				return fmt.Errorf("agent: tool %s offered twice", tool.Name)
			}
			tools[tool.Name] = tool
		}
	}
	for i, rule := range d.Policy {
		tool, offered := tools[rule.tool]
		switch {
		case rule.check == nil:
			return fmt.Errorf("agent: rule %d: a rule Guard did not build", i)
		case rule.tool == "skill", rule.tool == "finish", rule.tool == "quit":
			return fmt.Errorf("agent: rule %d: %s is the Operant's own tool, which no rule guards", i, rule.tool)
		case !offered:
			return fmt.Errorf("agent: rule %d: no toolset offers %s", i, rule.tool)
		case tool.arg != "" && tool.arg != rule.arg:
			return fmt.Errorf("agent: rule %d: %s takes %s, not %s", i, rule.tool, tool.arg, rule.arg)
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

// Offered is each toolset's tools, each a rule names marked guarded, then
// skill when Skills is not empty.
func (d Def) Offered() *agentv1.Tools {
	offered := &agentv1.Tools{}
	for _, set := range d.Tools {
		for _, tool := range set.Tools {
			guarded := slices.ContainsFunc(d.Policy, func(r Rule) bool { return r.tool == tool.Name })
			offered.Tools = append(offered.Tools, &agentv1.Tool{Name: tool.Name, Description: tool.Description, InputSchema: tool.Schema, Guarded: guarded})
		}
	}
	if len(d.Skills) > 0 {
		offered.Tools = append(offered.Tools, d.skillTool())
	}
	return offered
}
