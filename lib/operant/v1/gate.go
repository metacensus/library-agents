package operant

import (
	"errors"
	"fmt"
	"strings"
	"text/template"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

type Gate[C Charter] struct {
	name    string
	command *template.Template
	err     error // from Command, reported by Register
}

func Command[C Charter](name, command string) Gate[C] {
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
// feedback for the Agent: "" when it passes.
func (g Gate[C]) run(ctx workflow.Context, charter C, queue string) (string, error) {
	command, err := g.render(charter)
	if err != nil {
		return feedback(g.name, err.Error()), nil
	}
	r, err := sandboxv1.Run(ctx, &sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: command}}, sandboxv1.NewRunActivityOptions().WithTaskQueue(queue))
	if err != nil {
		return refused(g.name, err)
	}
	deadline := workflow.Now(ctx).Add(gateDeadline)
	state, output, cursor := r.GetState(), []string{r.GetOutput()}, r.GetCursor()
	for state.GetStatus() == execdv1.Status_STATUS_RUNNING {
		if !workflow.Now(ctx).Before(deadline) {
			_, err := sandboxv1.Stop(ctx, &sandboxv1.StopArgs{Process: r.GetProcess()}, sandboxv1.NewStopActivityOptions().WithTaskQueue(queue))
			if _, err := refused(g.name, err); err != nil {
				return "", err
			}
			return feedback(g.name, fmt.Sprintf("gate %s timed out after %.0fm", g.name, gateDeadline.Minutes())), nil
		}
		wait := max(1, min(gateWaitSeconds, uint32(deadline.Sub(workflow.Now(ctx)).Seconds())))
		o, err := sandboxv1.Output(ctx, &sandboxv1.OutputInput{Args: &sandboxv1.OutputArgs{Process: r.GetProcess(), Wait: wait}, Since: cursor},
			sandboxv1.NewOutputActivityOptions().WithTaskQueue(queue))
		if err != nil {
			return refused(g.name, err)
		}
		state, cursor = o.GetState(), o.GetCursor()
		output = append(output, o.GetOutput())
	}
	if state.GetStatus() == execdv1.Status_STATUS_EXITED && state.GetExit() == 0 {
		return "", nil
	}
	return feedback(g.name, strings.Join(output, "\n")), nil
}

const (
	// gateDeadline bounds a gate: past it, its process is stopped and the gate fails.
	gateDeadline = 30 * time.Minute
	// gateWaitSeconds is each Output call's wait, cut to Output's own deadline.
	gateWaitSeconds = 600
)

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
