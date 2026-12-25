package operant

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agentmocks "github.com/metacensus/library-agents/mocks/agent/v1"
	sandboxmocks "github.com/metacensus/library-agents/mocks/sandbox/v1"
)

// The budget's figures, each distinctive, so no other text holds one.
const (
	budget  = 7919
	granted = 104729
)

var (
	// overspent spends 8014, past the budget in one call.
	overspent = &agentv1.Usage{InputTokens: 3001, CacheCreationInputTokens: 2003, CacheReadInputTokens: 1301, OutputTokens: 1709}
	// spentAgain spends 7312.
	spentAgain = &agentv1.Usage{InputTokens: 1811, CacheCreationInputTokens: 1823, CacheReadInputTokens: 1831, OutputTokens: 1847}
)

func spending(out *agentv1.CallModelOutput, u *agentv1.Usage) *agentv1.CallModelOutput {
	out.Usage = u
	return out
}

func TestOperant_Budget(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	skill := call("s1", "skill", `{"name": "review"}`)
	tests := []struct {
		name   string
		origin *operantv1.Origin
		resume *operantv1.Resume
		// beforeBudget runs as a run started before budget-v1.
		beforeBudget bool
		// closes closes sb-1 while the Agent's make build runs.
		closes bool
		// grantBefore sends a grant before the run starts, and wantAtCall is the Status while the first model call runs.
		grantBefore bool
		wantAtCall  *operantv1.Spend
		replies     []*agentv1.CallModelOutput
		// grantAt sends a grant at that time, and grantDuring while the i-th model call runs.
		grantAt     time.Duration
		grantDuring map[int]bool
		// messageAt sends Alice's Message at that time.
		messageAt time.Duration
		// wantAt is the Status at an hour, and wantSpend the Status at the end, which Resume holds too.
		wantAt    *operantv1.Spend
		wantSpend *operantv1.Spend
		// wantCalledAt is when each model call ran, from the start.
		wantCalledAt []time.Duration
		wantSaid     map[int][]string
		wantPhase    operantv1.Phase
		wantReported uint64
	}{
		{
			name:         "success - with no budget every call runs, its spend counted",
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			wantSpend:    &operantv1.Spend{Spent: 15326},
			wantCalledAt: []time.Duration{0, 0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - at zero the run waits on a grant, reading what arrives only once granted",
			origin:       &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			messageAt:    90 * time.Minute,
			grantAt:      2 * time.Hour,
			wantAt:       &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Spent: 15326},
			wantCalledAt: []time.Duration{0, 2 * time.Hour},
			wantSaid:     map[int][]string{1: {"Read the diff first.", "Message from alice:\nonce more"}},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a grant before zero raises the budget, and the run never waits",
			origin:       &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			grantDuring:  map[int]bool{0: true},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Spent: 15326},
			wantCalledAt: []time.Duration{0, 0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a day at zero continues as new, still waiting",
			origin:       &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent)},
			wantAt:       &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			wantCalledAt: []time.Duration{0},
			wantPhase:    operantv1.Phase_PHASE_WORKING,
		},
		{
			name: "success - a run resumed at zero waits before its first call",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Entries: []*operantv1.Entry{message("resumed")},
				Phase:   operantv1.Phase_PHASE_WORKING,
				Spend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			},
			origin:    &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			wantAt:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			wantSpend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			wantPhase: operantv1.Phase_PHASE_WORKING,
		},
		{
			name:         "success - a call whose turn fails after the model returns is counted",
			replies:      []*agentv1.CallModelOutput{spending(reply("", call("c1", "run", `{"command": "make build"}`)), overspent)},
			closes:       true,
			wantSpend:    &operantv1.Spend{Spent: 8014},
			wantCalledAt: []time.Duration{0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a grant to a run with no budget leaves it unlimited",
			replies:      []*agentv1.CallModelOutput{spending(reply("", finish("done")), spentAgain)},
			grantAt:      2 * time.Hour,
			wantSpend:    &operantv1.Spend{Spent: 7312},
			wantCalledAt: []time.Duration{0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name: "success - a run resumed at zero whose grant is pending works at once, no longer requested",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Entries: []*operantv1.Entry{message("resumed")},
				Phase:   operantv1.Phase_PHASE_WORKING,
				Spend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			},
			origin:       &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			grantBefore:  true,
			replies:      []*agentv1.CallModelOutput{spending(reply("", finish("done")), spentAgain)},
			wantAtCall:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Spent: 8014},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Spent: 15326},
			wantCalledAt: []time.Duration{0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a run started before budget-v1 makes every call and holds no spend",
			origin:       &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			beforeBudget: true,
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			wantCalledAt: []time.Duration{0, 0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a sub-Operant reports its spend with its Result",
			origin:       &operantv1.Origin{Delegator: delegatorID, Depth: 1},
			replies:      []*agentv1.CallModelOutput{spending(reply("", finish("done")), spentAgain)},
			wantSpend:    &operantv1.Spend{Spent: 7312},
			wantCalledAt: []time.Duration{0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
			wantReported: 7312,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartTime(start)
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			t.Setenv("MODEL_PROVIDERS", "")
			agents := agentmocks.NewMockAgentsActivities(t)
			agentv1.RegisterAgentsActivities(env, agents)
			if tt.closes {
				commands := sandboxmocks.NewMockCommandsActivities(t)
				sandboxv1.RegisterCommandsActivities(env, commands)
				commands.EXPECT().Run(mock.Anything, mock.Anything).Run(func(context.Context, *sandboxv1.RunInput) {
					env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{
						SandboxId: "sb-1", Cause: sandboxv1.DenyCause_DENY_CAUSE_SANDBOX_CLOSED, Reason: "sandbox closed",
					})
				}).Return(&sandboxv1.RunResult{Process: "p1"}, nil).Once()
			}
			op := definition()
			op.Conclude = nil
			Register(env, op)
			if tt.beforeBudget {
				env.OnGetVersion(budgetChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}

			var heard []*agentv1.CallModelInput
			var calledAt []time.Duration
			var atCall *operantv1.Status
			agents.EXPECT().CallModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
				if tt.grantDuring[len(heard)] {
					env.SignalWorkflow(BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted})
				}
				if len(heard) == 0 {
					atCall = queryStatus(t, env)
				}
				heard = append(heard, proto.Clone(in).(*agentv1.CallModelInput))
				calledAt = append(calledAt, env.Now().Sub(start))
				if len(heard) > len(tt.replies) {
					return nil, temporal.NewNonRetryableApplicationError("the script has no more turns", "Unscripted", nil)
				}
				return tt.replies[len(heard)-1], nil
			}).Maybe()
			var requested []*sandboxv1.RequestInput
			serveSandbox(t, env, signals, &requested)
			var reported []*operantv1.OperantResult
			signals.on(env, delegatorID, ResultSignalName, func(arg any) error {
				reported = append(reported, arg.(*operantv1.OperantResult))
				return nil
			}).Maybe()
			if tt.messageAt > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(MessageSignalName, &operantv1.MessageInput{From: "alice", Text: "once more"})
				}, tt.messageAt)
			}
			if tt.grantAt > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted})
				}, tt.grantAt)
			}
			var at *operantv1.Status
			env.RegisterDelayedCallback(func() { at = queryStatus(t, env) }, time.Hour)

			args := []any{charter(charterJSON)}
			if tt.resume != nil {
				resume, err := converter.GetDefaultDataConverter().ToPayload(tt.resume)
				if err != nil {
					t.Fatal(err)
				}
				args = append(args, converter.NewRawValue(resume))
			} else if tt.origin != nil {
				args = append(args, nil)
			}
			if tt.origin != nil {
				args = append(args, tt.origin)
			}
			if tt.grantBefore {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted})
				}, 0)
			}
			env.ExecuteWorkflow("Test", args...)
			signals.Wait()

			var can *workflow.ContinueAsNewError
			if err := env.GetWorkflowError(); !errors.As(err, &can) {
				t.Fatalf("want continue-as-new, got %v", err)
			}
			var next converter.RawValue
			var resume *operantv1.Resume
			var origin *operantv1.Origin
			into := []any{&next, &resume}
			if len(can.Input.GetPayloads()) == 3 {
				into = append(into, &origin)
			}
			if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, into...); err != nil {
				t.Fatal(err)
			}
			if !proto.Equal(origin, tt.origin) {
				t.Errorf("the next run's Origin is %v, want %v", origin, tt.origin)
			}
			if resume.GetPhase() != tt.wantPhase {
				t.Errorf("resumes %v, want %v", resume.GetPhase(), tt.wantPhase)
			}
			if !proto.Equal(resume.GetSpend(), tt.wantSpend) {
				t.Errorf("Resume.spend is %v, want %v", resume.GetSpend(), tt.wantSpend)
			}
			if st := queryStatus(t, env); !proto.Equal(st.GetSpend(), tt.wantSpend) {
				t.Errorf("Status.spend is %v, want %v", st.GetSpend(), tt.wantSpend)
			}
			if tt.wantAtCall != nil && !proto.Equal(atCall.GetSpend(), tt.wantAtCall) {
				t.Errorf("Status.spend during the first call is %v, want %v", atCall.GetSpend(), tt.wantAtCall)
			}
			if tt.wantAt != nil && !proto.Equal(at.GetSpend(), tt.wantAt) {
				t.Errorf("Status.spend at an hour is %v, want %v", at.GetSpend(), tt.wantAt)
			}
			if len(calledAt) != len(tt.wantCalledAt) {
				t.Fatalf("called the model at %v, want %v", calledAt, tt.wantCalledAt)
			}
			for i := range calledAt {
				if calledAt[i] != tt.wantCalledAt[i] {
					t.Errorf("model call %d ran at %v, want %v", i, calledAt[i], tt.wantCalledAt[i])
				}
			}
			for i, want := range tt.wantSaid {
				for _, w := range want {
					if !strings.Contains(said(heard[i].GetContext()), w) {
						t.Errorf("model call %d does not read %q", i, w)
					}
				}
			}
			if tt.wantReported != 0 && (len(reported) == 0 || reported[len(reported)-1].GetSpent() != tt.wantReported) {
				t.Errorf("reported %v, want spent %d", reported, tt.wantReported)
			}
			assertNoFigure(t, heard, resume)
		})
	}
}

// assertNoFigure holds every figure of the budget, its spend and its grants,
// and the words only they bring, out of all the Agent receives: each model
// call's input, prompt, tools and tool results included, and the Agent the
// next run resumes. "budget" is not among the words: the image budget's
// refusal legitimately names it.
func assertNoFigure(t *testing.T, heard []*agentv1.CallModelInput, resume *operantv1.Resume) {
	t.Helper()
	var all []string
	for _, in := range heard {
		all = append(all, protojson.Format(in))
	}
	all = append(all, protojson.Format(resume.GetAgent()))
	for _, e := range resume.GetEntries() {
		all = append(all, render(e))
	}
	text := strings.Join(all, "\n")
	figures := []uint64{budget, granted, budget + granted, 8014, 7312, 15326, budget + granted - 15326}
	for _, u := range []*agentv1.Usage{overspent, spentAgain} {
		figures = append(figures, u.GetInputTokens(), u.GetCacheCreationInputTokens(), u.GetCacheReadInputTokens(), u.GetOutputTokens())
	}
	for _, f := range figures {
		if s := strconv.FormatUint(f, 10); strings.Contains(text, s) {
			t.Errorf("the Agent receives %s", s)
		}
	}
	for _, word := range []string{"grant", "spend", "spent"} {
		if strings.Contains(strings.ToLower(text), word) {
			t.Errorf("the Agent receives %q", word)
		}
	}
}

func queryStatus(t *testing.T, env *testsuite.TestWorkflowEnvironment) *operantv1.Status {
	t.Helper()
	value, err := env.QueryWorkflow(GetStatusQueryName)
	if err != nil {
		t.Fatal(err)
	}
	var st *operantv1.Status
	if err := value.Get(&st); err != nil {
		t.Fatal(err)
	}
	return st
}
