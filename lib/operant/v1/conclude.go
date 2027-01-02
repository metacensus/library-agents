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
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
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
			err := r.op.After(ctx, r.charter, r.routed(&Result[O]{Quit: stop.quit}), r.handle())
			if _, ok := refusal(err); err != nil && !ok {
				return false, err
			}
		}
		return true, r.setResult(ctx, &operantv1.Result{Quit: stop.quit})
	}
	r.attempt++
	r.conclusions++
	r.concluded++
	if err := r.decline(ctx, stop.declined); err != nil {
		return false, err
	}
	// Reviewers read beside this Operant, so its write lease becomes a read lease.
	if r.readWrite && r.op.reviews() {
		if err := r.swap(ctx, sandboxv1.Mode_MODE_READ); err != nil {
			return false, err
		}
	}
	// [] names none; nil keeps the last Result's.
	artifacts := stop.artifacts
	if artifacts == nil {
		artifacts = r.result.GetArtifacts()
	}
	provider, model := r.route()
	round := Round[C, O]{Charter: r.charter, Output: stop.output, Artifacts: artifacts, Sandbox: r.handle(), Provider: provider, Model: model, N: int(r.attempt), Notes: map[string]string{}}
	var findings []string
	for _, stage := range r.op.Conclude {
		if findings, err = stage.run(ctx, r, &round); err != nil || len(findings) > 0 {
			break
		}
	}
	if err != nil {
		return false, err
	}
	if len(findings) == 0 && r.releases && r.op.After != nil {
		err := r.op.After(ctx, r.charter, r.routed(&Result[O]{Output: round.Output, LeftOut: r.leftOut, Artifacts: artifacts}), r.handle())
		why, ok := refusal(err)
		if err != nil && !ok {
			return false, err
		}
		if ok {
			findings = []string{"Your finish was refused:\n" + why}
		}
	}
	if len(findings) > 0 {
		// The Agent writes again, so the lease is a write lease before it wakes.
		if r.lease.GetMode() == sandboxv1.Mode_MODE_READ {
			if err := r.swap(ctx, sandboxv1.Mode_MODE_WRITE); err != nil {
				return false, err
			}
		}
		r.inbox.add(feedbackEntry(strings.Join(findings, "\n\n")))
		return false, nil
	}
	output := &anypb.Any{}
	if err := anypb.MarshalFrom(output, round.Output, proto.MarshalOptions{Deterministic: true}); err != nil {
		return false, err
	}
	if err := r.escalateDisputes(ctx); err != nil {
		return false, err
	}
	return true, r.setResult(ctx, &operantv1.Result{Output: output, LeftOut: r.leftOut, Artifacts: artifacts})
}

// setResult is the one place a Result is set, and signals it to the
// delegator. What a conclusion keeps between attempts starts again from it.
func (r *run[C, O]) setResult(ctx workflow.Context, result *operantv1.Result) error {
	r.result, r.owes = result, false
	if !r.wrapping {
		r.report(ctx, result, "")
	}
	r.attempt, r.standing, r.settled, r.leftOut, r.next = 0, nil, nil, nil, nil
	return nil
}

// run runs every gate of the stage at once, each on its own copy of round's
// Notes, and answers each finding's feedback in the Stage's order. Where none
// fails, what each gate wrote joins round's Notes, in that order too.
func (s Stage[C, O]) run(ctx workflow.Context, r *run[C, O], round *Round[C, O]) ([]string, error) {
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
			if feedback[i], err = g.run(ctx, r, &rounds[i]); err != nil && failed == nil {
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
			//workflowcheck:ignore each key is written once per gate, so the Notes come out the same in any order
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
	logWake(ctx, "lost", "", r.lostSandbox, 0, false)
	if err := r.setResult(ctx, &operantv1.Result{Quit: fmt.Sprintf(gaveUp, r.lostSandbox, maxRelets)}); err != nil {
		return err
	}
	if r.op.After == nil {
		return nil
	}
	if err := r.op.After(ctx, r.charter, r.routed(&Result[O]{Quit: r.result.GetQuit()}), r.handle()); err != nil {
		workflow.GetLogger(ctx).Error("After failed on a quit with no sandbox", "error", err)
	}
	return nil
}

// route is the provider and model the run calls: its recorded choice's route at
// current, which a move advances, or the run's own where it holds no choice.
func (r *run[C, O]) route() (provider, model string) {
	if cur := agent.CurrentRoute(r.agent.State().GetModelChoice()); cur != nil {
		return cur.GetProvider(), cur.GetModel()
	}
	return r.agent.State().GetProvider(), r.agent.State().GetModel()
}

// routed sets the route the run holds on a Result After reads.
func (r *run[C, O]) routed(res *Result[O]) *Result[O] {
	res.Provider, res.Model = r.route()
	return res
}
