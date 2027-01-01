package operant

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

const (
	// reviveChange gates what a revived run records at its start (spec Closing).
	reviveChange = "revive-v1"
	// ProviderChangedType is the type of the ApplicationError a revived run
	// fails with when the running definition names, or its model config
	// chooses, another provider than the archived run used.
	ProviderChangedType = "ProviderChanged"
	// reviver is who a revival's Message is from where ReviveOptions names none.
	reviver = "operator"
)

// The errors Revive returns, besides ErrNotArchived.
var (
	// ErrReviveRunning is a revival of an ID that is running.
	ErrReviveRunning = errors.New("operant: the Operant is running")
	// ErrTranscriptGone is a revival whose record's transcript does not read.
	ErrTranscriptGone = errors.New("operant: the archived transcript does not read")
	// ErrOneShot is a revival of a one-shot Operant's record.
	ErrOneShot = errors.New("operant: a one-shot Operant is not revived")
)

// ReviveOptions are what a revival adds to the archive it starts from.
type ReviveOptions struct {
	// Text is the Message the revived Agent reads after its notices.
	Text string
	// From is who sent Text, as a Message's from; empty is "operator".
	From string
}

// Revive starts a new run of the closed Operant id, under the same ID, from its
// latest archive record, and returns the new run's ID. The run is a root, on a
// new sandbox, with its context whole (spec Closing). It returns ErrNotArchived
// where the ID has no record, ErrTranscriptGone where the record's transcript
// does not read, ErrOneShot for a one-shot Operant's record, and
// ErrReviveRunning where the ID is running. A change of provider fails the new
// run as ProviderChanged, after Revive has returned.
func Revive(ctx context.Context, c client.Client, store transcript.Store, id string, opts ReviveOptions) (runID string, err error) {
	record, err := LatestArchive(ctx, store, id)
	if err != nil {
		return "", err
	}
	if record.GetResume().GetOneShot() {
		return "", fmt.Errorf("%s: %w", id, ErrOneShot)
	}
	if _, err := transcript.ReadAll(ctx, store, record.GetResume().GetAgent().GetTranscript()); err != nil {
		if errors.Is(err, transcript.ErrMissing) || errors.Is(err, transcript.ErrTampered) || errors.Is(err, transcript.ErrLength) {
			return "", fmt.Errorf("%s: %w: %w", id, ErrTranscriptGone, err)
		}
		return "", fmt.Errorf("%s: read the archived transcript: %w", id, err)
	}
	charter := &commonpb.Payload{}
	if err := record.GetCharter().UnmarshalTo(charter); err != nil {
		return "", fmt.Errorf("%s: archived Charter: %w", id, err)
	}
	// The delegator may have ended or moved on, so a revived run names none, and its escalation, one it raised to it, is closed.
	resume := proto.CloneOf(record.GetResume())
	resume.RevivedFrom, resume.Held, resume.Escalation = record.GetArchivedAt(), false, nil
	resume.Entries = append(resume.Entries, &operantv1.Entry{Kind: operantv1.Kind_KIND_MESSAGE, From: cmp.Or(opts.From, reviver), Text: opts.Text})
	var origin *operantv1.Origin
	if kept := record.GetOrigin(); kept.GetDepth() != 0 || kept.GetBudget() != nil {
		origin = &operantv1.Origin{Depth: kept.GetDepth(), Budget: kept.GetBudget()}
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                                       id,
		TaskQueue:                                record.GetTaskQueue(),
		WorkflowIDReusePolicy:                    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		WorkflowIDConflictPolicy:                 enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}, record.GetName(), converter.NewRawValue(charter), resume, origin)
	switch {
	case temporal.IsWorkflowExecutionAlreadyStartedError(err):
		return "", fmt.Errorf("%s: %w", id, ErrReviveRunning)
	case err != nil:
		return "", err
	}
	return run.GetRunID(), nil
}

// revive is the start of a revived run, resume being its Resume: the running
// definition's provider, model, tools, Close and Idle, recorded once, replace
// the archived run's, the provider and model chosen where it pins none, and a
// Revived entry names the time away before the revival's Message, the last
// entry resume holds. A provider that changed fails the run, which no reply
// of the other's reads back.
func (r *run[C, O]) revive(ctx workflow.Context, resume *operantv1.Resume) error {
	var picked *operantv1.Resume
	err := workflow.SideEffect(ctx, func(workflow.Context) any {
		def := r.def()
		out := &operantv1.Resume{Agent: &agentv1.State{
			Provider: def.Provider, Model: def.Model,
			Tools: &agentv1.Tools{Tools: append(def.Offered().GetTools(), stopTools[O](r.op.reviews())...)},
		}, Close: r.op.Close}
		if r.op.Idle > 0 {
			out.Idle = durationpb.New(r.op.Idle)
		}
		return out
	}).Get(&picked)
	if err != nil {
		return err
	}
	state := resume.GetAgent()
	provider, model := picked.GetAgent().GetProvider(), picked.GetAgent().GetModel()
	// A pick that holds no provider, as recorded, chooses as a first run does; a pinned one leaves the run no choice.
	if r.chooses {
		keeps := r.moves && provider == "" && keepsChoice(state.GetModelChoice(), r.op.Agent, picked.GetAgent().GetModel())
		if keeps {
			// From route-move-v1 the run revives on the route it ended on, asking the config nothing.
			route := agent.CurrentRoute(state.GetModelChoice())
			provider, model = route.GetProvider(), route.GetModel()
		} else {
			state.ModelChoice = nil
		}
		if provider == "" {
			choice, err := chooseModel(ctx, r.op.Agent.Job, picked.GetAgent().GetModel())
			if err != nil {
				return err
			}
			provider, model, state.ModelChoice = choice.GetOrder()[0].GetProvider(), choice.GetOrder()[0].GetModel(), choice
		}
	}
	if was := state.GetProvider(); was != provider {
		return temporal.NewNonRetryableApplicationError(fmt.Sprintf("the archived run used provider %q, and the revived run's is %q", was, provider), ProviderChangedType, nil)
	}
	state.Model, state.Tools = model, picked.GetAgent().GetTools()
	resume.Close, resume.Idle = picked.GetClose(), picked.GetIdle()
	text := "You were archived " + ago(workflow.Now(ctx).Sub(resume.GetRevivedFrom().AsTime()))
	if len(r.reaches.GetAssets()) > 0 {
		text += "; the files placed for you are back."
	} else {
		text += "."
	}
	entry := &operantv1.Entry{Kind: operantv1.Kind_KIND_REVIVED, Text: text}
	r.inbox.entries = slices.Insert(r.inbox.entries, max(len(r.inbox.entries)-1, 0), entry)
	return nil
}

// ago is d in its largest whole unit of days, hours or minutes, followed by "ago".
func ago(d time.Duration) string {
	n, unit := int(d/time.Minute), "minute"
	switch {
	case d >= 24*time.Hour:
		n, unit = int(d/(24*time.Hour)), "day"
	case d >= time.Hour:
		n, unit = int(d/time.Hour), "hour"
	case n == 0:
		return "moments ago"
	}
	if n != 1 {
		unit += "s"
	}
	return fmt.Sprintf("%d %s ago", n, unit)
}

// keepsChoice reports whether a revived run may keep its recorded choice: it
// holds one, and the running definition's Job.Data, Allow and model pin still
// fit it. The route it ended on was cleared, allowed and served when it was
// recorded, so a definition that asks for more than the choice holds chooses
// again.
func keepsChoice(choice *agentv1.ModelChoice, def agent.Def, model string) bool {
	route := agent.CurrentRoute(choice)
	switch {
	case route == nil:
		return false
	case def.Job.Data != "" && def.Job.Data != choice.GetData():
		return false
	case len(def.Job.Allow) > 0 && !slices.Contains(def.Job.Allow, route.GetProvider()):
		return false
	}
	return model == "" || !slices.ContainsFunc(choice.GetOrder(), func(r *agentv1.Route) bool { return r.GetModel() != model })
}
