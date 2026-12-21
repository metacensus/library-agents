package operant

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// Messaging is the toolset "messaging": escalate(text) to the delegator, and
// answer(to, text) and influence(to, text) to a sub-Operant this Operant
// started. Its Calls run in the Operant's workflow, and refuse outside one.
var Messaging = agent.Toolset{Name: messagingName, InWorkflow: true, Tools: []agent.Tool{escalateTool, answerTool, influenceTool}}

// Escalate is the toolset "messaging" holding escalate alone, for an Operant
// that starts no sub-Operant. Both are named alike, so a Def offering both is
// refused as a toolset listed twice.
var Escalate = agent.Toolset{Name: messagingName, InWorkflow: true, Tools: []agent.Tool{escalateTool}}

const messagingName = "messaging"

var (
	escalateTool = agent.New("escalate",
		"Sends text to your delegator; its answer arrives as input. With no delegator nothing is sent: a person must answer.",
		`{"additionalProperties":false,"properties":{"text":{"type":"string"}},"required":["text"],"type":"object"}`,
		escalate)
	answerTool = agent.New("answer",
		"Answers the escalation of a sub-Operant you started. `to` is its ID, as the escalation names it.",
		`{"additionalProperties":false,"properties":{"text":{"type":"string"},"to":{"type":"string"}},"required":["to","text"],"type":"object"}`,
		answer)
	influenceTool = agent.New("influence",
		"Sends text to a sub-Operant you started, and owes you a new Result. `to` is its ID.",
		`{"additionalProperties":false,"properties":{"text":{"type":"string"},"to":{"type":"string"}},"required":["to","text"],"type":"object"}`,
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
	return &agentv1.ToolOutput{Output: "Sent to your delegator. Its answer arrives as input."}, nil
}

func answer(ctx workflow.Context, _ *agent.Session, args *operantv1.AnswerArgs) (*agentv1.ToolOutput, error) {
	return tell(ctx, args.GetTo(), operantv1.Kind_KIND_ANSWER, args.GetText())
}

func influence(ctx workflow.Context, _ *agent.Session, args *operantv1.InfluenceArgs) (*agentv1.ToolOutput, error) {
	return tell(ctx, args.GetTo(), operantv1.Kind_KIND_INFLUENCE, args.GetText())
}

// tell sends a sub-Operant this Operant started its ANSWER or INFLUENCE. An
// address that is not an open sub, an answer to no escalation, and a sub that
// has ended are the call's error output, and send nothing.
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
	if err := s.message(ctx, to, kind, text); err != nil {
		var ended *temporal.UnknownExternalWorkflowExecutionError
		if errors.As(err, &ended) {
			return &agentv1.ToolOutput{Error: true, Output: to + " has ended, and took nothing."}, nil
		}
		return nil, err
	}
	return &agentv1.ToolOutput{Output: "Sent to " + to + "."}, nil
}

// addresses lists the sub-Operants a message may name.
func (s *scope) addresses() string {
	var open []string
	for _, id := range slices.Sorted(maps.Keys(s.subs)) {
		if !s.subs[id].GetClosed() {
			open = append(open, id)
		}
	}
	if len(open) == 0 {
		return "You have none."
	}
	return "Valid addresses: " + strings.Join(open, ", ") + "."
}
