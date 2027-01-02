package operant

import (
	"errors"
	"fmt"
	"strings"
	"text/template"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/bound"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// Stage is gates that run together. A stage with a finding ends the attempt:
// every finding of that stage reaches the Agent as one inbox entry, no later
// stage runs, and the Agent's next finish starts again at the first stage.
type Stage[C, O proto.Message] struct {
	Gates []Gate[C, O]
}

// Gate is one thing a finish must pass. Command, Check and Review build
// every Gate there is.
type Gate[C, O proto.Message] struct {
	name    string
	command *template.Template                                   // a Command's
	check   func(ctx workflow.Context, round *Round[C, O]) error // a Check's
	review  *Reviewer[C, O]                                      // a Review's
	brief   *template.Template                                   // a Review's, over Round
	err     error                                                // from Command or Review, reported by Register
}

// Command is a hard gate: a shell command, run to its end in the sandbox.
// command is a text/template over the Charter, rendered per attempt; it runs
// from the sandbox's default directory, and cds where it needs. A non-zero
// exit, a non-retryable failure of its activity, or 30 minutes, is its
// finding, carrying its output.
func Command[C, O proto.Message](name, command string) Gate[C, O] {
	t, err := template.New(name).Parse(command)
	return Gate[C, O]{name: name, command: t, err: err}
}

// Check is a hard gate in Go. check is workflow code, may call activities on
// any queue, and may set fields of round.Output. A non-retryable
// ApplicationError is its finding, its message the feedback; any other error
// fails the Operant once its stage's other gates end; nil passes.
func Check[C, O proto.Message](name string, check func(ctx workflow.Context, round *Round[C, O]) error) Gate[C, O] {
	return Gate[C, O]{name: name, check: check}
}

// Round is one attempt to conclude, as a gate sees it.
type Round[C, O proto.Message] struct {
	Charter C
	// Output is the finish under judgment. A Check may set its fields; the
	// Result carries the Output of the attempt whose stages all passed. Each
	// attempt starts from that attempt's finish.
	Output    O
	Artifacts []string // as the Result would carry them
	Sandbox   *sandboxv1.Handle
	// Provider and Model are the route the run holds at this attempt, as its
	// recorded model choice holds it at current; replay reads the same.
	Provider, Model string
	// N counts attempts since the Result was last set, from 1.
	N int
	// Notes carries one attempt's facts from a stage to the stages after it.
	// A gate reads what earlier stages wrote; what it writes joins Notes once
	// its stage passes, gates in the order the Stage lists them. Notes is
	// empty at stage 1 of every attempt.
	Notes map[string]string
}

// render is a Command's command over charter, and "" for a Check.
func (g Gate[C, O]) render(charter C) (string, error) {
	if g.err != nil {
		return "", fmt.Errorf("gate %s: %w", g.name, g.err)
	}
	if g.command == nil {
		return "", nil
	}
	var out strings.Builder
	if err := g.command.Execute(&out, charter); err != nil {
		return "", fmt.Errorf("gate %s: %w", g.name, err)
	}
	return out.String(), nil
}

// run runs the gate to its end for r, and answers its finding as feedback
// for the Agent: "" when it passes.
func (g Gate[C, O]) run(ctx workflow.Context, r *run[C, O], round *Round[C, O]) (string, error) {
	if g.check != nil {
		return refused(g.name, g.check(ctx, round))
	}
	if g.review != nil {
		return r.review(ctx, g, round)
	}
	command, err := g.render(round.Charter)
	if err != nil {
		return feedback(g.name, err.Error()), nil
	}
	exit, err := handle.Run(ctx, round.Sandbox, command, gateDeadline)
	var app *temporal.ApplicationError
	if errors.As(err, &app) && app.Type() == handle.TimeoutType {
		return feedback(g.name, fmt.Sprintf("gate %s timed out after %.0fm", g.name, gateDeadline.Minutes())), nil
	}
	if err != nil {
		return refused(g.name, err)
	}
	if exit.State.GetStatus() == execdv1.Status_STATUS_EXITED && exit.State.GetExit() == 0 {
		return "", nil
	}
	if r.bounds {
		return feedback(g.name, bound.Elide(exit.Pages, exit.Span)), nil
	}
	return feedback(g.name, exit.Output), nil
}

// gateDeadline bounds a gate: past it, its process is stopped and the gate fails.
const gateDeadline = 30 * time.Minute

// refused answers a non-retryable failure as feedback, and nil as a pass; any other fails the Operant.
func refused(name string, err error) (string, error) {
	if why, ok := refusal(err); ok {
		return feedback(name, why), nil
	}
	return "", err
}

// refusal is err's message where err is a non-retryable ApplicationError.
func refusal(err error) (string, bool) {
	var app *temporal.ApplicationError
	if errors.As(err, &app) && app.NonRetryable() {
		return app.Message(), true
	}
	return "", false
}

func feedback(name, output string) string {
	return fmt.Sprintf("Gate %s failed:\n%s", name, output)
}
