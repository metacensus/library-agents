package operant

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// Messaging is the toolset "messaging": escalate, answer and influence.
var Messaging = agent.Toolset{Name: messagingName, InWorkflow: true, Tools: []agent.Tool{escalateTool, answerTool, influenceTool}}

// Escalate is the toolset "messaging" holding escalate alone.
var Escalate = agent.Toolset{Name: messagingName, InWorkflow: true, Tools: []agent.Tool{escalateTool}}

const messagingName = "messaging"

// toSchema is answer's and influence's: a sub's ID and text.
const toSchema = `{"additionalProperties":false,"properties":{"text":{"type":"string"},"to":{"type":"string"}},"required":["to","text"],"type":"object"}`

var (
	escalateTool = agent.New("escalate",
		"Sends text to your delegator. An Operant delegator answers as input; with a plain workflow or none, only a person can.",
		`{"additionalProperties":false,"properties":{"text":{"type":"string"}},"required":["text"],"type":"object"}`,
		escalate)
	answerTool = agent.New("answer",
		"Answers the escalation of a sub-Operant you started. `to` is its ID, as the escalation names it.",
		toSchema,
		answer)
	influenceTool = agent.New("influence",
		"Sends text to a sub-Operant you started, and owes you a new Result. `to` is its ID.",
		toSchema,
		influence)
)

// messenger is the scope of an Operant's run, which the messaging tools refuse without.
func messenger(ctx workflow.Context) (*scope, error) {
	s, ok := ctx.Value(scopeKey{}).(*scope)
	if !ok || s.plain {
		return nil, refuse(NotDelegatorType, "no Operant's run: the messaging tools reach only the delegator and sub-Operants of an Operant")
	}
	return s, nil
}

func escalate(ctx workflow.Context, _ *agent.Session, args *operantv1.EscalateArgs) (*agentv1.ToolOutput, error) {
	s, err := messenger(ctx)
	if err != nil {
		return nil, err
	}
	sent, err := s.escalate(ctx, args.GetText())
	if err != nil {
		return nil, err
	}
	if !sent {
		return &agentv1.ToolOutput{Output: "You have no delegator, so nothing was sent: a person must answer. Their answer arrives as input."}, nil
	}
	return &agentv1.ToolOutput{Output: "Sent to your delegator. An Operant delegator answers as input; a plain workflow drops it, and then only a person can answer."}, nil
}

func answer(ctx workflow.Context, _ *agent.Session, args *operantv1.AnswerArgs) (*agentv1.ToolOutput, error) {
	return tell(ctx, args.GetTo(), operantv1.Kind_KIND_ANSWER, args.GetText())
}

func influence(ctx workflow.Context, _ *agent.Session, args *operantv1.InfluenceArgs) (*agentv1.ToolOutput, error) {
	return tell(ctx, args.GetTo(), operantv1.Kind_KIND_INFLUENCE, args.GetText())
}

func tell(ctx workflow.Context, to string, kind Kind, text string) (*agentv1.ToolOutput, error) {
	s, err := messenger(ctx)
	if err != nil {
		return nil, err
	}
	s.drain()
	sub := s.subs[to]
	switch {
	case sub == nil || sub.GetClosed():
		return &agentv1.ToolOutput{Error: true, Output: fmt.Sprintf("%q is not a sub-Operant of yours that is open. %s", to, s.addresses())}, nil
	case kind == operantv1.Kind_KIND_ANSWER && !sub.GetEscalated():
		return &agentv1.ToolOutput{Error: true, Output: to + " has no open escalation to answer. influence sends it text unasked."}, nil
	}
	ended, err := s.message(ctx, to, kind, text)
	if err != nil {
		return nil, err
	}
	if ended {
		return &agentv1.ToolOutput{Error: true, Output: to + " has ended, and took nothing."}, nil
	}
	return &agentv1.ToolOutput{Output: "Sent to " + to + "."}, nil
}

// addresses lists the sub-Operants a message may name.
func (s *scope) addresses() string {
	var open []string
	subs := slices.Sorted(maps.Keys(s.subs)) //workflowcheck:ignore the keys are sorted, so every replay lists them in one order
	for _, id := range subs {
		if !s.subs[id].GetClosed() {
			open = append(open, id)
		}
	}
	if len(open) == 0 {
		return "You have none."
	}
	return "Valid addresses: " + strings.Join(open, ", ") + "."
}
