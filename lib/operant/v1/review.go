package operant

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"text/template"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/operant/v1/internal/loop"
)

// Reviewer is a soft gate's definition. Each attempt starts one, cold: its
// Agent's context is Agent.Prompt.Fixed, then Brief, then what became of the
// findings it raised last attempt. It leases the Operant's sandbox for
// reading, is offered only ReadOnly toolsets and its skills, messages no one,
// and finishes with its findings. Quitting, or 50 turns with no finish, is
// one finding, "could not review: …"; its workflow failing fails the Operant.
type Reviewer[C, O proto.Message] struct {
	// Name is lower case, digits and '-', unique among the Operant's gates.
	Name string
	// Agent.Sandbox and Agent.Prompt.Charter stay empty: the sandbox is the
	// Operant's, and Brief is the reviewer's first input.
	Agent agent.Def
	// Brief is a text/template over Round[C, O].
	Brief string
	// Judge makes a finding the Agent declines and this reviewer holds an
	// entry of Result.LeftOut, where another reviewer's would return as feedback.
	Judge bool
}

// Review is a soft gate: r's findings return to the Agent, which changes the
// work or declines each with a reason r reconsiders.
func Review[C, O proto.Message](r Reviewer[C, O]) Gate[C, O] {
	t, err := template.New(r.Name).Parse(r.Brief)
	return Gate[C, O]{name: r.Name, review: &r, brief: t, err: err}
}

var reviewerName = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

// reviewTurns bounds a reviewer's turns with no verdict.
const reviewTurns = 50

// validate refuses a reviewer its workflow cannot run, its brief rendered over round.
func (rv Reviewer[C, O]) validate(round *Round[C, O], brief *template.Template) error {
	if !reviewerName.MatchString(rv.Name) {
		return fmt.Errorf("reviewer %q: its name is not %s", rv.Name, reviewerName)
	}
	def := rv.Agent
	switch {
	case def.Sandbox != "":
		return fmt.Errorf("reviewer %s: its Agent sets a Sandbox", rv.Name)
	case def.Prompt.Charter != "":
		return fmt.Errorf("reviewer %s: its Agent sets a Charter template", rv.Name)
	case len(def.Policy) > 0:
		return fmt.Errorf("reviewer %s: its Agent lists a Policy, and reviewers are not guarded", rv.Name)
	}
	for _, set := range def.Tools {
		if !set.ReadOnly {
			return fmt.Errorf("reviewer %s: toolset %s is not ReadOnly", rv.Name, set.Name)
		}
	}
	// Def.Validate requires a sandbox type; a reviewer reads the Operant's.
	def.Sandbox = "the Operant's"
	if err := def.Validate(); err != nil {
		return fmt.Errorf("reviewer %s: %w", rv.Name, err)
	}
	if err := brief.Execute(&strings.Builder{}, round); err != nil {
		return fmt.Errorf("reviewer %s: brief: %w", rv.Name, err)
	}
	return nil
}

func reviewWorkflow(operant, reviewer string) string {
	return operant + "/review/" + reviewer
}

// review runs g's reviewer as a child for this attempt, and answers the
// findings that stand once it has, as feedback.
func (r *run[C, O]) review(ctx workflow.Context, g Gate[C, O], round *Round[C, O]) (string, error) {
	var brief strings.Builder
	if err := g.brief.Execute(&brief, round); err != nil {
		return feedback(g.name, err.Error()), nil
	}
	in := &operantv1.ReviewInput{
		OperantId: r.me.GetWorkflowId(), Reviewer: g.name, Conclusion: r.conclusions, SandboxId: r.sandboxID, Brief: brief.String(),
		Standing: of(r.standing, g.name), Settled: of(r.settled, g.name), Counted: r.reviews,
	}
	ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		WorkflowID:        fmt.Sprintf("%s/review/%s/%d", in.GetOperantId(), in.GetReviewer(), in.GetConclusion()),
		ParentClosePolicy: enumspb.PARENT_CLOSE_POLICY_REQUEST_CANCEL,
	})
	var review *operantv1.Review
	for {
		review = nil
		if err := workflow.ExecuteChildWorkflow(ctx, reviewWorkflow(r.op.Name, g.name), in).Get(ctx, &review); err != nil {
			return "", err
		}
		if !r.reviews {
			break
		}
		r.spend.Spent += review.GetSpent()
		if !review.GetLimited() {
			break
		}
		// The reviewer starts cold again, as every attempt's does: its Agent's context ended with its workflow.
		if err := r.awaitGrant(ctx); err != nil {
			return "", err
		}
	}
	standing := r.reviewed(g.name, g.review.Judge, review)
	if len(standing) == 0 {
		return "", nil
	}
	noun := "findings"
	if len(standing) == 1 {
		noun = "finding"
	}
	lines := []string{fmt.Sprintf(`Review %s raised %d %s. Change the work, or decline a finding in finish's "declined" with your reason; its reviewer reconsiders it.`, g.name, len(standing), noun)}
	for _, s := range standing {
		held := ""
		if s.GetDeclined() {
			held = "(held against your reason) "
		}
		lines = append(lines, fmt.Sprintf("- [%s] %s%s", s.GetFinding().GetId(), held, about(s.GetFinding())))
	}
	return strings.Join(lines, "\n"), nil
}

// reviewed puts reviewer's findings in place of those it raised before, and
// answers them: one returned with a standing id is held, one without takes
// the reviewer's next id, and a standing one not returned is dropped. A
// judge's finding held against a decline leaves the gate for LeftOut.
func (r *run[C, O]) reviewed(reviewer string, judge bool, review *operantv1.Review) []*operantv1.Standing {
	var standing []*operantv1.Standing
	for _, f := range review.GetFindings() {
		i := slices.IndexFunc(r.standing, func(s *operantv1.Standing) bool {
			return s.GetReviewer() == reviewer && f.GetId() != "" && s.GetFinding().GetId() == f.GetId()
		})
		if i < 0 {
			if r.next == nil {
				r.next = map[string]uint32{}
			}
			n := max(r.next[reviewer], 1)
			r.next[reviewer] = n + 1
			standing = append(standing, &operantv1.Standing{Finding: &operantv1.Finding{Id: fmt.Sprintf("%s-%d", reviewer, n), Where: f.GetWhere(), Text: f.GetText()}, Reviewer: reviewer})
			continue
		}
		s := r.standing[i]
		s.Finding = &operantv1.Finding{Id: f.GetId(), Where: f.GetWhere(), Text: f.GetText()}
		if s.GetDeclined() {
			if judge {
				r.settled = append(r.settled, s)
				r.leftOut = append(r.leftOut, leftOut(s))
				continue
			}
			s.Held++
		}
		standing = append(standing, s)
	}
	r.standing = append(slices.DeleteFunc(r.standing, func(s *operantv1.Standing) bool { return s.GetReviewer() == reviewer }), standing...)
	return standing
}

// decline marks each standing finding the finish declined, and takes the
// rest as addressed. One its reviewer held against a decline before, and
// declined again, is a disagreement: it leaves the gate.
func (r *run[C, O]) decline(ctx workflow.Context, declined []*operantv1.Decline) error {
	for _, s := range r.standing {
		s.Declined = false
	}
	for _, d := range declined {
		// Working refused a finish whose declines name no standing finding.
		i := slices.IndexFunc(r.standing, func(s *operantv1.Standing) bool { return s.GetFinding().GetId() == d.GetFindingId() })
		s := r.standing[i]
		s.Declined, s.Reasons = true, append(s.Reasons, d.GetReason())
		if s.GetHeld() == 0 {
			continue
		}
		r.standing = slices.Delete(r.standing, i, i+1)
		r.settled = append(r.settled, s)
		if err := r.disagree(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

// disagree records a finding its reviewer held and the Agent declined twice,
// in the next Result's LeftOut.
func (r *run[C, O]) disagree(_ workflow.Context, d *operantv1.Standing) error {
	r.leftOut = append(r.leftOut, disputed(d))
	return nil
}

func disputed(d *operantv1.Standing) string { return "disputed: " + leftOut(d) }

// escalateDisputes sends the delegator each disagreement of the conclusion
// that is about to set the Result, in the order they arose, each line once, on
// a context the loss of a lease does not cancel. The settled findings carry
// across continue-as-new, so a disagreement of an earlier attempt is sent too.
func (r *run[C, O]) escalateDisputes(ctx workflow.Context) error {
	ctx, _ = workflow.NewDisconnectedContext(ctx)
	sent := map[string]bool{}
	for _, line := range r.leftOut {
		i := slices.IndexFunc(r.settled, func(d *operantv1.Standing) bool { return disputed(d) == line })
		if i < 0 || sent[line] {
			continue
		}
		sent[line] = true
		if _, err := r.escalate(ctx, line+"\nNot waiting: the Result is set with this line in LeftOut.", r.settled[i]); err != nil {
			return err
		}
	}
	return nil
}

// leftOut is a finding that left its gate declined, as LeftOut reads it.
func leftOut(s *operantv1.Standing) string {
	return fmt.Sprintf("%s: %s (declined: %s)", s.GetReviewer(), about(s.GetFinding()), strings.Join(s.GetReasons(), "; "))
}

// declines refuses a finish unless each decline names a standing finding
// once and gives a reason, listing the standing ids.
func (r *run[C, O]) declines(declined []*operantv1.Decline) error {
	ids := idsOf(r.standing)
	seen := map[string]bool{}
	for _, d := range declined {
		id, why := d.GetFindingId(), ""
		switch {
		case !slices.Contains(ids, id):
			why = fmt.Sprintf("%q names no standing finding", id)
		case seen[id]:
			why = id + " is declined twice"
		case d.GetReason() == "":
			why = id + " has no reason"
		}
		if why != "" {
			return fmt.Errorf("finish: declined: %s; standing: %s", why, listed(ids))
		}
		seen[id] = true
	}
	return nil
}

// idsOf is each standing finding's id, in order.
func idsOf(standing []*operantv1.Standing) []string {
	ids := make([]string, len(standing))
	for i, s := range standing {
		ids[i] = s.GetFinding().GetId()
	}
	return ids
}

func listed(ids []string) string {
	if len(ids) == 0 {
		return "none"
	}
	return strings.Join(ids, ", ")
}

// of is reviewer's findings among all.
func of(all []*operantv1.Standing, reviewer string) []*operantv1.Standing {
	var mine []*operantv1.Standing
	for _, s := range all {
		if s.GetReviewer() == reviewer {
			mine = append(mine, s)
		}
	}
	return mine
}

// about is a finding as the Agent and its reviewer read it: where, then what.
func about(f *operantv1.Finding) string {
	if f.GetWhere() == "" {
		return f.GetText()
	}
	return f.GetWhere() + ": " + f.GetText()
}

// workflow is the reviewer's, for one attempt: it reads the Operant's
// sandbox on a read lease, released on every end, and completes with its
// findings. Its lease is held through the Operant's own lease code.
func (rv Reviewer[C, O]) workflow(ctx workflow.Context, in *operantv1.ReviewInput) (*operantv1.Review, error) {
	chooses := workflow.GetVersion(ctx, modelChoiceChange, workflow.DefaultVersion, 1) == 1
	holder := &run[C, O]{
		me:        &sandboxv1.Identity{WorkflowId: workflow.GetInfo(ctx).WorkflowExecution.ID},
		sandboxID: in.GetSandboxId(),
		grant:     workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseGrantSignalName),
		deny:      workflow.GetSignalChannel(ctx, sandboxv1.SandboxLeaseDenySignalName),
	}
	defer holder.sendRelease(ctx)
	deadline := workflow.Now(ctx).Add(leaseWait)
	if err := holder.requestLease(ctx, holder.sandboxID, sandboxv1.Mode_MODE_READ); err != nil {
		return nil, err
	}
	for holder.lease == nil {
		if err := holder.await(ctx, holder.grant, deadline, "no answer to the lease request", holder.granted); err != nil {
			return nil, err
		}
	}
	ctx, cancel := workflow.WithCancel(ctx)
	defer cancel()
	holder.keep(ctx, cancel)
	review, err := rv.read(ctx, in, holder.handle(), chooses)
	if holder.lost != nil {
		return nil, holder.lost
	}
	return review, err
}

// read runs the reviewer's Agent until it finishes, quits, or reaches
// reviewTurns, its model chosen where chooses holds and its definition pins none.
func (rv Reviewer[C, O]) read(ctx workflow.Context, in *operantv1.ReviewInput, sandbox *sandboxv1.Handle, chooses bool) (review *operantv1.Review, err error) {
	def := rv.Agent
	// Where the Operant counts its calls, a review reports what they spent,
	// and one refused at the provider's spend limit ends it, limited.
	var spent uint64
	defer func() {
		if review != nil && in.GetCounted() {
			review.Spent = spent
		}
	}()
	// Recorded once, as an Operant's Agent is.
	var state *agentv1.State
	err = workflow.SideEffect(ctx, func(workflow.Context) any {
		return &agentv1.State{
			Provider: def.Provider,
			Model:    def.Model,
			Tools:    &agentv1.Tools{Tools: append(def.Offered().GetTools(), reviewerStopTools()...)},
			Context:  &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: def.Prompt.Fixed}}},
		}
	}).Get(&state)
	if err != nil {
		return nil, err
	}
	// A recorded State with no provider, never the running definition, decides whether the reviewer chooses.
	if chooses && state.GetProvider() == "" {
		choice, err := chooseModel(ctx, def.Job, state.GetModel())
		if err != nil {
			return nil, err
		}
		state.Provider, state.Model, state.ModelChoice = choice.GetOrder()[0].GetProvider(), choice.GetOrder()[0].GetModel(), choice
	}
	a, err := loop.NewAgent(ctx, def, state, sandbox, nil)
	if err != nil {
		return nil, err
	}
	input := []string{in.GetBrief()}
	if s := section(in.GetStanding(), in.GetSettled()); s != "" {
		input = append(input, s)
	}
	for turns := 1; ; turns++ {
		var found *operantv1.Review
		reply, call, err := a.Turn(ctx, input, func(call *agentv1.ToolCall) (bool, error) {
			got, err := decodeReview(call, in.GetStanding())
			found = got
			return got != nil, err
		})
		if in.GetCounted() {
			// Counted before the refusal ends the review; a review that fails otherwise reports nothing.
			spent += tokens(a.Used())
			if spendLimited(err) {
				return &operantv1.Review{Limited: true}, nil
			}
		}
		if err != nil {
			return nil, err
		}
		if call != nil {
			return found, nil
		}
		input = nil
		if len(reply.GetToolCalls()) == 0 {
			input = []string{reminder}
		}
		if turns >= reviewTurns {
			return couldNotReview(fmt.Sprintf("no verdict in %d turns", reviewTurns)), nil
		}
	}
}

func couldNotReview(why string) *operantv1.Review {
	return &operantv1.Review{Findings: []*operantv1.Finding{{Text: "could not review: " + why}}}
}

// section is the library's account to a reviewer of its findings from the
// last attempt, and "" where it has none.
func section(standing, settled []*operantv1.Standing) string {
	if len(standing) == 0 && len(settled) == 0 {
		return ""
	}
	var lines []string
	if len(standing) > 0 {
		lines = append(lines, "Your findings from the last attempt, and what the author did about each:")
		for _, s := range standing {
			did := "  The author changed the work."
			if s.GetDeclined() {
				did = "  The author declined: " + s.GetReasons()[len(s.GetReasons())-1]
			}
			lines = append(lines, item(s.GetFinding()), did)
		}
	}
	if len(settled) > 0 {
		lines = append(lines, "Settled, not to be raised again:")
		for _, s := range settled {
			lines = append(lines, item(s.GetFinding()))
		}
	}
	lines = append(lines, "Finish with every finding that stands now. Repeat a finding's id to hold it; leave it out to drop it. A finding with no id is new.")
	return strings.Join(lines, "\n")
}

func item(f *operantv1.Finding) string {
	return fmt.Sprintf("- [%s] %s", f.GetId(), about(f))
}

func reviewerStopTools() []*agentv1.Tool {
	finding := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"id":    map[string]any{"type": "string", "description": "A standing finding's, to hold it; omitted, the finding is new."},
			"where": map[string]any{"type": "string", "description": "A path, or a path and line; omitted, the work as a whole."},
			"text":  map[string]any{"type": "string"},
		},
		"required":             []string{"text"},
		"additionalProperties": false,
	}
	finish, _ := json.Marshal(map[string]any{ //nolint:errcheck // a map of strings, slices and maps always marshals
		"type":       "object",
		"properties": map[string]any{"findings": map[string]any{"type": "array", "items": finding}},
		"required":   []string{"findings"},
	})
	quit, _ := json.Marshal(map[string]any{ //nolint:errcheck // a map of strings, slices and maps always marshals
		"type":       "object",
		"properties": map[string]any{"reason": map[string]any{"type": "string"}},
		"required":   []string{"reason"},
	})
	return []*agentv1.Tool{
		{Name: "finish", Description: "Stops with every finding that stands against the work; [] passes it.", InputSchema: string(finish)},
		{Name: "quit", Description: "Stops without a verdict, giving the reason the work cannot be reviewed.", InputSchema: string(quit)},
	}
}

// decodeReview decodes a reviewer's finish or quit call strictly, and
// answers nil for any other. A finding's id must name one of standing, once.
func decodeReview(call *agentv1.ToolCall, standing []*operantv1.Standing) (*operantv1.Review, error) {
	dec := json.NewDecoder(strings.NewReader(call.GetInput()))
	dec.DisallowUnknownFields()
	switch call.GetName() {
	case "finish":
		var in struct {
			Findings []struct{ ID, Where, Text string }
		}
		if err := dec.Decode(&in); err != nil {
			return nil, fmt.Errorf("finish: %w", err)
		}
		if in.Findings == nil {
			return nil, errors.New("finish needs findings")
		}
		ids := idsOf(standing)
		review := &operantv1.Review{}
		held := map[string]bool{}
		for _, f := range in.Findings {
			switch {
			case f.Text == "":
				return nil, errors.New("finish: a finding has no text")
			case f.ID != "" && !slices.Contains(ids, f.ID) || held[f.ID]:
				return nil, fmt.Errorf("finish: %q is no standing finding, or is held twice; standing: %s", f.ID, listed(ids))
			}
			if f.ID != "" {
				held[f.ID] = true
			}
			review.Findings = append(review.Findings, &operantv1.Finding{Id: f.ID, Where: f.Where, Text: f.Text})
		}
		return review, nil
	case "quit":
		var in struct{ Reason string }
		if err := dec.Decode(&in); err != nil {
			return nil, fmt.Errorf("quit: %w", err)
		}
		if in.Reason == "" {
			return nil, errors.New("quit needs reason")
		}
		return couldNotReview(in.Reason), nil
	}
	return nil, nil
}
