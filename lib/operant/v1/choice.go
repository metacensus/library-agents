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

// rechoose keeps a choice whose flex is pinned, asking nothing, and asks again
// for any other's job, with the running definition's Allow, Data and model pin. It takes the
// answer only where its first route is on the provider the run holds, as a
// change of provider fails a revived run, so the recorded choice's first route
// is always the run's. A definition that now pins a provider asks nothing, so an
// empty Allow never widens a run, and a choice that fails other than by a
// cancel leaves the recorded one.
func (r *run[C, O]) rechoose(ctx workflow.Context, state *agentv1.State) error {
	if state.GetModelChoice().GetFlex() == agentv1.Flex_FLEX_PINNED {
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
	choice, err := chooseModel(ctx, agent.Job{Type: ask.GetJob(), Allow: ask.GetAllow(), Data: ask.GetData()}, ask.GetModel())
	if err != nil {
		if temporal.IsCanceledError(err) || ctx.Err() != nil {
			return err
		}
		workflow.GetLogger(ctx).Warn("no model choice: the run keeps its recorded one", "job", job, "error", err)
		return nil
	}
	if first := choice.GetOrder()[0]; first.GetProvider() == state.GetProvider() {
		state.Model, state.ModelChoice = first.GetModel(), choice
	}
	return nil
}
