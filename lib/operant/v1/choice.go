package operant

import (
	"fmt"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
)

// modelChoiceChange gates the choice of a definition that names a job and
// pins no model (spec Conventions).
const modelChoiceChange = "model-choice-v1"

// chooseModel asks the worker's model config, on the run's own task queue,
// which models job may use, only model's where it is not empty. Its answer
// holds at least one route.
func chooseModel(ctx workflow.Context, job agent.Job, model string) (*agentv1.ModelChoice, error) {
	info := workflow.GetInfo(ctx)
	options := agentv1.NewChooseModelActivityOptions().WithTaskQueue(info.TaskQueueName)
	choice, err := agentv1.ChooseModel(ctx, &agentv1.ChooseModelInput{Operant: info.WorkflowType.Name, Job: job.Type, Allow: job.Allow, Model: model, Data: job.Data}, options)
	if err != nil {
		return nil, err
	}
	if len(choice.GetOrder()) == 0 {
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("no route for job %q", job.Type), agent.NoRouteType, nil)
	}
	return choice, nil
}

// clearanceChange gates the data class check of a run continued as new whose
// recorded choice is pinned; a run before it keeps its recorded choice unasked.
const clearanceChange = "model-clearance-v1"

// uncleared fails a run whose asked data class the recorded choice was not
// cleared for, and which takes no new choice.
func uncleared(job, data string) error {
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf("no cleared route for job %q and data %q: the run's recorded choice is not cleared for it", job, data), agent.NoRouteType, nil)
}

// rechoose asks again for the job of a recorded choice that is not pinned,
// with the running definition's Allow, Data and model pin. It takes the
// answer only where its first route is on the provider the run holds, as a
// change of provider fails a revived run, so the recorded choice's first route
// is always the run's. From route-move-v1 it takes the answer where the
// recorded flex allows its first route from the recorded first route, on any
// provider, and the run starts it at its first route, as a choice is new
// (MOVE_CAUSE_COST); otherwise it keeps the recorded choice, its current route
// and its moves. A definition that now pins a provider asks nothing, so an
// empty Allow never widens a run, and a choice that fails other than by a
// cancel leaves the recorded one. Where the definition's data class is not
// empty and differs from the recorded choice's, the recorded choice is not
// cleared for it, so a run that cannot take a new choice, by a failed ask, a
// first route on another provider or a pinned flex, fails as NoRoute.
func (r *run[C, O]) rechoose(ctx workflow.Context, state *agentv1.State) error {
	pinned := state.GetModelChoice().GetFlex() == agentv1.Flex_FLEX_PINNED
	if pinned && workflow.GetVersion(ctx, clearanceChange, workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return nil
	}
	job := state.GetModelChoice().GetJob()
	// Recorded, so a definition that changes while the run is in flight never reaches its replay.
	var ask *agentv1.ChooseModelInput
	if err := workflow.SideEffect(ctx, func(workflow.Context) any {
		if r.op.Agent.Provider != "" {
			return &agentv1.ChooseModelInput{}
		}
		return &agentv1.ChooseModelInput{Job: job, Allow: r.op.Agent.Job.Allow, Model: r.op.Agent.Model, Data: r.op.Agent.Job.Data}
	}).Get(&ask); err != nil {
		return err
	}
	if ask.GetJob() == "" {
		return nil
	}
	changed := ask.GetData() != "" && ask.GetData() != state.GetModelChoice().GetData()
	if pinned {
		if changed {
			return uncleared(job, ask.GetData())
		}
		return nil
	}
	choice, err := chooseModel(ctx, agent.Job{Type: ask.GetJob(), Allow: ask.GetAllow(), Data: ask.GetData()}, ask.GetModel())
	if err != nil {
		if temporal.IsCanceledError(err) || ctx.Err() != nil {
			return err
		}
		if changed {
			return uncleared(job, ask.GetData())
		}
		workflow.GetLogger(ctx).Warn("no model choice: the run keeps its recorded one", "job", job, "error", err)
		return nil
	}
	first := choice.GetOrder()[0]
	takes := first.GetProvider() == state.GetProvider()
	if r.moves {
		recorded := state.GetModelChoice().GetOrder()
		takes = len(recorded) > 0 && agent.FlexAllows(state.GetModelChoice().GetFlex(), recorded[0], first)
	}
	if takes {
		state.Provider, state.Model, state.ModelChoice = first.GetProvider(), first.GetModel(), choice
	} else if changed {
		return uncleared(job, ask.GetData())
	}
	return nil
}
