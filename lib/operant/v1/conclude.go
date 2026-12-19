package operant

import (
	"errors"
	"fmt"
	"slices"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

// conclude judges a stop: it returns true having called setResult, once a
// finish's gates pass and, where it runs, After returns nil, or false having
// added their feedback to the inbox. A quit, a one-shot Operant's, skips the gates.
func (r *run[C, O]) conclude(ctx workflow.Context, stop *stop[O]) (concluded bool, err error) {
	result := &operantv1.Result{Quit: stop.quit}
	if stop.quit == "" {
		failures, err := r.gates(ctx)
		if err != nil {
			return false, err
		}
		if len(failures) > 0 {
			for _, f := range failures {
				r.inbox.add(feedbackEntry(f))
			}
			return false, nil
		}
		// [] names none; nil keeps the last Result's.
		artifacts := stop.artifacts
		if artifacts == nil {
			artifacts = r.result.GetArtifacts()
		}
		output := &anypb.Any{}
		if err := anypb.MarshalFrom(output, stop.output, proto.MarshalOptions{Deterministic: true}); err != nil {
			return false, err
		}
		// LeftOut is the judge's, so empty until one runs.
		result = &operantv1.Result{Output: output, Artifacts: artifacts}
	}
	if r.releases && r.op.After != nil {
		err := r.op.After(ctx, r.charter, &Result[O]{Output: stop.output, Quit: stop.quit, Artifacts: result.GetArtifacts()}, r.handle())
		// A quit stands even when refused: the Agent could only quit again.
		var app *temporal.ApplicationError
		refused := errors.As(err, &app) && app.NonRetryable()
		if refused && stop.quit == "" {
			r.inbox.add(feedbackEntry("Your finish was refused:\n" + app.Message()))
			return false, nil
		}
		if err != nil && !refused {
			return false, err
		}
	}
	if err := r.setResult(ctx, result); err != nil {
		return false, err
	}
	return true, nil
}

// setResult is the one place a Result is set.
func (r *run[C, O]) setResult(_ workflow.Context, result *operantv1.Result) error {
	r.result = result
	return nil
}

// gates runs every gate at once, and answers each failure's feedback.
func (r *run[C, O]) gates(ctx workflow.Context) ([]string, error) {
	feedback := make([]string, len(r.op.Gates))
	var failed error
	wg := workflow.NewWaitGroup(ctx)
	for i, g := range r.op.Gates {
		wg.Add(1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer wg.Done()
			var err error
			if feedback[i], err = g.run(ctx, r.charter, r.handle(), r.bounds); err != nil && failed == nil {
				failed = err
			}
		})
	}
	wg.Wait(ctx)
	if failed != nil {
		return nil, failed
	}
	return slices.DeleteFunc(feedback, func(f string) bool { return f == "" }), nil
}

// giveUp ends a one-shot run whose relets ran out as if its Agent had quit.
// After runs with no sandbox, and whatever error it returns, the run ends.
func (r *run[C, O]) giveUp(ctx workflow.Context) error {
	if err := r.setResult(ctx, &operantv1.Result{Quit: fmt.Sprintf(gaveUp, r.lostSandbox, maxRelets)}); err != nil {
		return err
	}
	if r.op.After == nil {
		return nil
	}
	if err := r.op.After(ctx, r.charter, &Result[O]{Quit: r.result.GetQuit()}, r.handle()); err != nil {
		workflow.GetLogger(ctx).Error("After failed on a quit with no sandbox", "error", err)
	}
	return nil
}
