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
// which models job may use. Its answer holds at least one route.
func chooseModel(ctx workflow.Context, job agent.Job) (*agentv1.ModelChoice, error) {
	info := workflow.GetInfo(ctx)
	options := agentv1.NewChooseModelActivityOptions().WithTaskQueue(info.TaskQueueName)
	choice, err := agentv1.ChooseModel(ctx, &agentv1.ChooseModelInput{Operant: info.WorkflowType.Name, Job: job.Type, Allow: job.Allow}, options)
	if err != nil {
		return nil, err
	}
	if len(choice.GetOrder()) == 0 {
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("no route for job %q", job.Type), agent.NoRouteType, nil)
	}
	return choice, nil
}

// rechoose asks again for the job state's choice records, and records the
// answer. The run takes the new first route only on the provider it holds, as
// a change of provider fails a revived run. A choice that fails other than by
// a cancel leaves the recorded one and its route.
func (r *run[C, O]) rechoose(ctx workflow.Context, state *agentv1.State) error {
	job := state.GetModelChoice().GetJob()
	choice, err := chooseModel(ctx, agent.Job{Type: job, Allow: r.op.Agent.Job.Allow})
	if err != nil {
		if temporal.IsCanceledError(err) || ctx.Err() != nil {
			return err
		}
		workflow.GetLogger(ctx).Warn("no model choice: the run keeps its recorded one", "job", job, "error", err)
		return nil
	}
	if first := choice.GetOrder()[0]; first.GetProvider() == state.GetProvider() {
		state.Model = first.GetModel()
	}
	state.ModelChoice = choice
	return nil
}
