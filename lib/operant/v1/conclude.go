package operant

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
)

// conclude judges a stop: it returns true having called setResult, once a
// finish passes every stage and, where it runs, After returns nil, or false
// having added one feedback entry, the findings of the stage that failed or
// After's. A quit, a one-shot Operant's, skips the stages.
func (r *run[C, O]) conclude(ctx workflow.Context, stop *stop[O]) (concluded bool, err error) {
	// Read where a run's first conclusion begins, and branched on by nothing:
	// it marks where the next change to concluding may branch.
	if r.concluded == 0 {
		workflow.GetVersion(ctx, stagesChange, workflow.DefaultVersion, 1)
	}
	if stop.quit != "" {
		// A quit stands even when refused: the Agent could only quit again.
		if r.releases && r.op.After != nil {
			err := r.op.After(ctx, r.charter, &Result[O]{Quit: stop.quit}, r.handle())
			if _, ok := refusal(err); err != nil && !ok {
				return false, err
			}
		}
		return true, r.setResult(ctx, &operantv1.Result{Quit: stop.quit})
	}
	r.attempt++
	r.conclusions++
	r.concluded++
	// [] names none; nil keeps the last Result's.
	artifacts := stop.artifacts
	if artifacts == nil {
		artifacts = r.result.GetArtifacts()
	}
	round := Round[C, O]{Charter: r.charter, Output: stop.output, Artifacts: artifacts, Sandbox: r.handle(), N: int(r.attempt), Notes: map[string]string{}}
	var findings []string
	for _, stage := range r.op.Conclude {
		if findings, err = stage.run(ctx, &round, r.bounds); err != nil || len(findings) > 0 {
			break
		}
	}
	if err != nil {
		return false, err
	}
	if len(findings) == 0 && r.releases && r.op.After != nil {
		err := r.op.After(ctx, r.charter, &Result[O]{Output: round.Output, Artifacts: artifacts}, r.handle())
		why, ok := refusal(err)
		if err != nil && !ok {
			return false, err
		}
		if ok {
			findings = []string{"Your finish was refused:\n" + why}
		}
	}
	if len(findings) > 0 {
		r.inbox.add(feedbackEntry(strings.Join(findings, "\n\n")))
		return false, nil
	}
	output := &anypb.Any{}
	if err := anypb.MarshalFrom(output, round.Output, proto.MarshalOptions{Deterministic: true}); err != nil {
		return false, err
	}
	r.attempt = 0
	// LeftOut is the judge's, so empty until one runs.
	return true, r.setResult(ctx, &operantv1.Result{Output: output, Artifacts: artifacts})
}

// setResult is the one place a Result is set.
func (r *run[C, O]) setResult(_ workflow.Context, result *operantv1.Result) error {
	r.result = result
	return nil
}

// run runs every gate of the stage at once, each on its own copy of round's
// Notes, and answers each finding's feedback in the Stage's order. Where none
// fails, what each gate wrote joins round's Notes, in that order too.
func (s Stage[C, O]) run(ctx workflow.Context, round *Round[C, O], bounded bool) ([]string, error) {
	feedback := make([]string, len(s.Gates))
	rounds := make([]Round[C, O], len(s.Gates))
	var failed error
	wg := workflow.NewWaitGroup(ctx)
	for i, g := range s.Gates {
		rounds[i] = *round
		rounds[i].Notes = maps.Clone(round.Notes)
		wg.Add(1)
		workflow.Go(ctx, func(ctx workflow.Context) {
			defer wg.Done()
			var err error
			if feedback[i], err = g.run(ctx, &rounds[i], bounded); err != nil && failed == nil {
				failed = err
			}
		})
	}
	wg.Wait(ctx)
	if failed != nil {
		return nil, failed
	}
	feedback = slices.DeleteFunc(feedback, func(f string) bool { return f == "" })
	if len(feedback) == 0 {
		before := maps.Clone(round.Notes)
		for _, gated := range rounds {
			for k, v := range gated.Notes {
				if was, ok := before[k]; !ok || was != v {
					round.Notes[k] = v
				}
			}
		}
	}
	return feedback, nil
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
