// Package agent is an Operant's Agent: its definition and the model it calls.
// Def, Tool, Toolset, Session and Skill are pinned by spec/operant/v1/operant.md.
//
// Each CallModel the operant worker serves adds to two counters, beside the
// activity's own tags, workflow_type among them, which names the calling
// Operant's role. ModelCallsMetric counts calls, tagged model, provider and
// outcome, success or failure. ModelTokensMetric counts the tokens of the calls
// that answered, tagged model, provider and kind: input, cache_creation,
// cache_read or output. The worker serves them at /metrics as
// temporal_agent_model_calls_total and temporal_agent_model_tokens_total.
package agent

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"text/template"

	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	"github.com/metacensus/library-agents/internal/toolset"
)

type Def struct {
	Provider string // with Model, pins the run: a provider the operant worker serves
	Model    string // with Provider; or with Job alone, the one model the worker's model config may choose for it; both empty, it chooses any
	Job      Job
	Sandbox  string // required: a type the sandboxes worker serves
	Tools    []Toolset
	Policy   []Rule
	Skills   []Skill
	Prompt   Prompt
}

// Job is what the Agent is for, which the worker's model config maps to models.
type Job struct {
	Type  string   // "review", "extract", "summarize", "author", "check"
	Allow []string // providers the run's data may go to; empty is every provider served
	Data  string   // the class of the run's data, as confidential; empty is none: only routes the config clears for it are used
}

// jobType is what a Job's Type may hold.
var jobType = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

// dataClass is what a Job's Data, and a route's cleared class, may hold.
var dataClass = regexp.MustCompile(`^[a-z][a-z0-9_-]*$`)

func (j Job) validate(provider string) error {
	if j.Type != "" && !jobType.MatchString(j.Type) {
		return fmt.Errorf("job type %q is not %s", j.Type, jobType)
	}
	if j.Data != "" && !dataClass.MatchString(j.Data) {
		return fmt.Errorf("job data %q is not %s", j.Data, dataClass)
	}
	if j.Data != "" && provider != "" {
		return fmt.Errorf("job data %q with the pinned provider %s: a pinned provider is no cleared route", j.Data, provider)
	}
	for i, p := range j.Allow {
		if !providerName.MatchString(p) {
			return fmt.Errorf("job allows %q, which is not a provider name", p)
		}
		if slices.Contains(j.Allow[:i], p) {
			return fmt.Errorf("job allows %s twice", p)
		}
	}
	if provider != "" && len(j.Allow) > 0 && !slices.Contains(j.Allow, provider) {
		return fmt.Errorf("job's allow leaves out %s, the pinned provider", provider)
	}
	return nil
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
	switch {
	case d.Provider == "" && d.Model == "" && d.Job.Type == "":
		return errors.New("agent: no provider and model, and no job")
	case d.Provider == "" && d.Model != "" && d.Job.Type == "":
		return errors.New("agent: a model with no provider and no job")
	case d.Model == "" && d.Provider != "":
		return errors.New("agent: a provider with no model")
	}
	if err := d.Job.validate(d.Provider); err != nil {
		return fmt.Errorf("agent: %w", err)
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
