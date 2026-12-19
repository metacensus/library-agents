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
	sandbox "github.com/metacensus/library-agents/lib/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

type Gate[C proto.Message] struct {
	name    string
	command *template.Template
	err     error // from Command, reported by Register
}

func Command[C proto.Message](name, command string) Gate[C] {
	t, err := template.New(name).Parse(command)
	return Gate[C]{name: name, command: t, err: err}
}

func (g Gate[C]) render(charter C) (string, error) {
	if g.err != nil {
		return "", fmt.Errorf("gate %s: %w", g.name, g.err)
	}
	var out strings.Builder
	if err := g.command.Execute(&out, charter); err != nil {
		return "", fmt.Errorf("gate %s: %w", g.name, err)
	}
	return out.String(), nil
}

// run runs the gate until its command ends, and answers its failure as
// feedback for the Agent: "" when it passes. Where bound holds, the feedback
// keeps the head and tail of the output across every page.
func (g Gate[C]) run(ctx workflow.Context, charter C, h *sandboxv1.Handle, bound bool) (string, error) {
	command, err := g.render(charter)
	if err != nil {
		return feedback(g.name, err.Error()), nil
	}
	exit, err := handle.Run(ctx, h, command, gateDeadline)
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
	if bound {
		exit.Output = sandbox.Elide(exit.Output)
	}
	return feedback(g.name, exit.Output), nil
}

// gateDeadline bounds a gate: past it, its process is stopped and the gate fails.
const gateDeadline = 30 * time.Minute

// refused answers a non-retryable failure as feedback; any other fails the Operant.
func refused(name string, err error) (string, error) {
	var app *temporal.ApplicationError
	if errors.As(err, &app) && app.NonRetryable() {
		return feedback(name, app.Message()), nil
	}
	return "", err
}

func feedback(name, output string) string {
	return fmt.Sprintf("Gate %s failed:\n%s", name, output)
}
