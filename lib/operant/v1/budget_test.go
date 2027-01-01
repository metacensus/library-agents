package operant

import (
	"context"
	"errors"
	"fmt"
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
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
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

// limitedText is what the provider says at its spend limit, which no Agent reads.
const limitedText = "You have reached your specified API usage limits."

// atLimit is CallModel's error when the provider refuses a call at its spend limit.
func atLimit() error {
	return temporal.NewNonRetryableApplicationError("spend limit reached", agent.SpendLimitType, errors.New(limitedText))
}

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
		// version, where set, is the budget-v1 version the run reads.
		version workflow.Version
		// closes closes sb-1 while the Agent's make build runs.
		closes bool
		// grantBefore sends a grant before the run starts, and wantAtCall is the Status while the first model call runs.
		grantBefore bool
		wantAtCall  *operantv1.Spend
		replies     []*agentv1.CallModelOutput
		// grantAt sends a grant at that time, nudgeAt one of a single token,
		// and grantDuring while the i-th model call runs.
		grantAt, nudgeAt time.Duration
		grantDuring      map[int]bool
		// limitedAt is each model call the provider refuses at its spend
		// limit, which takes no reply, and liftAt sends the delegator's grant of no tokens.
		limitedAt map[int]bool
		liftAt    time.Duration
		// wantAgain is each model call that sends the call before it again, its input unchanged.
		wantAgain []int
		// wantFailed is the type the run fails with, where it does not continue as new.
		wantFailed string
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
		// wantAsked is each BudgetRequest the run sent its delegator.
		wantAsked []*operantv1.BudgetRequest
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
			version:      workflow.DefaultVersion,
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			wantCalledAt: []time.Duration{0, 0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a sub at zero asks its delegator once for the wait",
			origin:       &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}},
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			grantAt:      2 * time.Hour,
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Spent: 15326},
			wantCalledAt: []time.Duration{0, 2 * time.Hour},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
			wantReported: 15326,
			wantAsked:    []*operantv1.BudgetRequest{{From: workflowID, Spent: 8014, Budget: &operantv1.Budget{Tokens: budget}}},
		},
		{
			name:         "success - a grant that leaves a sub at zero asks again",
			origin:       &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}},
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			nudgeAt:      90 * time.Minute,
			grantAt:      2 * time.Hour,
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + 1 + granted}, Spent: 15326},
			wantCalledAt: []time.Duration{0, 2 * time.Hour},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
			wantReported: 15326,
			wantAsked:    []*operantv1.BudgetRequest{{From: workflowID, Spent: 8014, Budget: &operantv1.Budget{Tokens: budget}}, {From: workflowID, Spent: 8014, Budget: &operantv1.Budget{Tokens: budget + 1}}},
		},
		{
			name: "success - a sub resumed at zero asks again at its first wait",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}}},
				Entries: []*operantv1.Entry{message("resumed")},
				Phase:   operantv1.Phase_PHASE_WORKING,
				Spend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			},
			origin:    &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}},
			wantSpend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 8014, Requested: true},
			wantPhase: operantv1.Phase_PHASE_WORKING,
			wantAsked: []*operantv1.BudgetRequest{{From: workflowID, Spent: 8014, Budget: &operantv1.Budget{Tokens: budget}}},
		},
		{
			name:         "success - a sub at budget-v1's first version waits at zero and asks nothing",
			origin:       &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}},
			version:      1,
			replies:      []*agentv1.CallModelOutput{spending(reply("", skill), overspent), spending(reply("", finish("done")), spentAgain)},
			grantAt:      2 * time.Hour,
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Spent: 15326},
			wantCalledAt: []time.Duration{0, 2 * time.Hour},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
			wantReported: 15326,
		},
		{
			name:         "success - a call the provider refuses at its limit waits on a grant, then runs again on the same context",
			origin:       &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			replies:      []*agentv1.CallModelOutput{spending(reply("", finish("done")), spentAgain)},
			limitedAt:    map[int]bool{0: true},
			grantAt:      2 * time.Hour,
			wantAt:       &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Requested: true},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Spent: 7312},
			wantCalledAt: []time.Duration{0, 2 * time.Hour},
			wantAgain:    []int{1},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a run with no budget at the provider's limit waits on a grant, which lifts it unlimited, reading what arrives only then",
			replies:      []*agentv1.CallModelOutput{spending(reply("", finish("done")), spentAgain)},
			limitedAt:    map[int]bool{0: true},
			messageAt:    90 * time.Minute,
			grantAt:      2 * time.Hour,
			wantAt:       &operantv1.Spend{Requested: true},
			wantSpend:    &operantv1.Spend{Spent: 7312},
			wantCalledAt: []time.Duration{0, 2 * time.Hour},
			wantSaid:     map[int][]string{1: {"Message from alice:\nonce more"}},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a day at the provider's limit continues as new, still waiting",
			limitedAt:    map[int]bool{0: true},
			wantAt:       &operantv1.Spend{Requested: true},
			wantSpend:    &operantv1.Spend{Requested: true},
			wantCalledAt: []time.Duration{0},
			wantPhase:    operantv1.Phase_PHASE_WORKING,
		},
		{
			name: "success - a run resumed from a wait at the provider's limit calls the model again at once",
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}, {Role: "user", Content: "resumed"}}}},
				Phase: operantv1.Phase_PHASE_WORKING,
				Spend: &operantv1.Spend{Requested: true},
			},
			replies:      []*agentv1.CallModelOutput{spending(reply("", finish("done")), spentAgain)},
			wantAtCall:   &operantv1.Spend{},
			wantSpend:    &operantv1.Spend{Spent: 7312},
			wantCalledAt: []time.Duration{0},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
		},
		{
			name:         "success - a sub at the provider's limit asks its delegator, whose grant of no tokens lifts it",
			origin:       &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}},
			replies:      []*agentv1.CallModelOutput{spending(reply("", finish("done")), spentAgain)},
			limitedAt:    map[int]bool{0: true},
			liftAt:       2 * time.Hour,
			wantAt:       &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Requested: true},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: 7312},
			wantCalledAt: []time.Duration{0, 2 * time.Hour},
			wantAgain:    []int{1},
			wantPhase:    operantv1.Phase_PHASE_ASLEEP,
			wantReported: 7312,
			wantAsked:    []*operantv1.BudgetRequest{{From: workflowID, Budget: &operantv1.Budget{Tokens: budget}}},
		},
		{
			name:         "error - a run at budget-v1's second version fails at the provider's limit",
			origin:       &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}},
			version:      slicesVersion,
			limitedAt:    map[int]bool{0: true},
			wantCalledAt: []time.Duration{0},
			wantFailed:   agent.SpendLimitType,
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
			agents := agentmocks.NewMockAgentsActivities(t)
			registerModel(env, agents)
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
			Register(env, unconfigured, op)
			if tt.version != 0 {
				env.OnGetVersion(budgetChange, workflow.DefaultVersion, carriedVersion).Return(tt.version)
			}

			var heard []*agentv1.CallModelInput
			var calledAt []time.Duration
			var atCall *operantv1.Status
			limited := 0
			agents.EXPECT().CallModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
				// The query runs on this activity's goroutine, so it reads before a
				// signal starts the workflow's coroutines again.
				if len(heard) == 0 {
					atCall = queryStatus(t, env)
				}
				if tt.grantDuring[len(heard)] {
					env.SignalWorkflow(BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted})
				}
				heard = append(heard, proto.Clone(in).(*agentv1.CallModelInput))
				calledAt = append(calledAt, env.Now().Sub(start))
				if tt.limitedAt[len(heard)-1] {
					limited++
					return nil, atLimit()
				}
				if len(heard)-limited > len(tt.replies) {
					return nil, temporal.NewNonRetryableApplicationError("the script has no more turns", "Unscripted", nil)
				}
				return tt.replies[len(heard)-limited-1], nil
			}).Maybe()
			var requested []*sandboxv1.RequestInput
			serveSandbox(t, env, signals, &requested)
			var reported []*operantv1.OperantResult
			signals.on(env, delegatorID, ResultSignalName, func(arg any) error {
				reported = append(reported, arg.(*operantv1.OperantResult))
				return nil
			}).Maybe()
			var asked []*operantv1.BudgetRequest
			signals.on(env, delegatorID, BudgetRequestSignalName, func(arg any) error {
				asked = append(asked, arg.(*operantv1.BudgetRequest))
				return nil
			}).Maybe()
			if tt.nudgeAt > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(BudgetGrantSignalName, &operantv1.BudgetGrant{From: delegatorID, Tokens: 1})
				}, tt.nudgeAt)
			}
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
			if tt.liftAt > 0 {
				env.RegisterDelayedCallback(func() {
					env.SignalWorkflow(BudgetGrantSignalName, &operantv1.BudgetGrant{From: delegatorID})
				}, tt.liftAt)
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

			if tt.wantFailed != "" {
				var app *temporal.ApplicationError
				if err := env.GetWorkflowError(); !errors.As(err, &app) || app.Type() != tt.wantFailed {
					t.Fatalf("want a failure of type %s, got %v", tt.wantFailed, err)
				}
				if len(calledAt) != len(tt.wantCalledAt) {
					t.Errorf("called the model at %v, want %v", calledAt, tt.wantCalledAt)
				}
				return
			}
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
			if got := uncarried(resume.GetSpend()); !proto.Equal(got, tt.wantSpend) {
				t.Errorf("Resume.spend is %v, want %v", got, tt.wantSpend)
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
			for _, i := range tt.wantAgain {
				// Whole: the context, or the transcript's ref and the increment it appends.
				if !proto.Equal(heard[i], heard[i-1]) {
					t.Errorf("model call %d sends %v, want the input of the call before it, %v", i, heard[i], heard[i-1])
				}
			}
			if tt.wantReported != 0 && (len(reported) == 0 || reported[len(reported)-1].GetSpent() != tt.wantReported) {
				t.Errorf("reported %v, want spent %d", reported, tt.wantReported)
			}
			if len(asked) != len(tt.wantAsked) {
				t.Fatalf("asked %v, want %v", asked, tt.wantAsked)
			}
			for i := range asked {
				if !proto.Equal(asked[i], tt.wantAsked[i]) {
					t.Errorf("request %d is %v, want %v", i, asked[i], tt.wantAsked[i])
				}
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
func assertNoFigure(t *testing.T, heard []*agentv1.CallModelInput, resume *operantv1.Resume, more ...uint64) {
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
	figures := append([]uint64{budget, granted, budget + granted, 8014, 7312, 15326, budget + granted - 15326}, more...)
	for _, u := range []*agentv1.Usage{overspent, spentAgain} {
		figures = append(figures, u.GetInputTokens(), u.GetCacheCreationInputTokens(), u.GetCacheReadInputTokens(), u.GetOutputTokens())
	}
	for _, f := range figures {
		if s := strconv.FormatUint(f, 10); strings.Contains(text, s) {
			t.Errorf("the Agent receives %s", s)
		}
	}
	if strings.Contains(text, limitedText) {
		t.Errorf("the Agent receives the provider's %q", limitedText)
	}
	for _, word := range []string{"grant", "spend", "spent", "slice", "usage"} {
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

// timed is a signal the test sends the run at a time, as a sub or a person would.
type timed struct {
	at   time.Duration
	name string
	arg  proto.Message
}

func TestOperant_FundsSubs(t *testing.T) {
	const (
		w1 = workflowID + "/Worker-1"
		w2 = workflowID + "/Worker-2"
		// The slices the default gives two subs started at once from budget: a half, then a third of what remains.
		half, third = 3959, 1320
		// charged is what a closed sub reports spent.
		charged = 1009
	)
	starts := reply("", call("s1", "start_worker", `{"scope": "a"}`), call("s2", "start_worker", `{"scope": "b"}`))
	root := &operantv1.Origin{Budget: &operantv1.Budget{Tokens: budget}}
	sub := &operantv1.Origin{Delegator: delegatorID, Depth: 1, Budget: &operantv1.Budget{Tokens: budget}}
	all := func(remainder uint64, _ int) uint64 { return remainder }
	asking := func(from string) timed {
		return timed{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: from, Spent: half}}
	}
	// drained is the request of a sub that drew the whole of a slice of all.
	drained := func(from string) timed {
		return timed{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: from, Spent: budget}}
	}
	// carrying resumes a delegator holding spend, with w1 started.
	carrying := func(spend *operantv1.Spend) *operantv1.Resume {
		return &operantv1.Resume{
			Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
				Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}},
				Session: map[string]*anypb.Any{SubsKey: wrapped(&operantv1.Subs{Subs: map[string]*operantv1.Sub{w1: {Name: "Worker", Start: 1, Offered: true}}})}},
			Spend: spend,
		}
	}
	held := func(s ...uint64) map[string]uint64 { return map[string]uint64{w1: s[0], w2: s[1]} }
	tests := []struct {
		name    string
		origin  *operantv1.Origin
		slice   func(uint64, int) uint64
		version workflow.Version
		// uncrossed reads the budget-crossing version as its default, before the change.
		uncrossed bool
		replies   []*agentv1.CallModelOutput
		// check, where set, is the definition's one gate, which starts subs by hand.
		check func(ctx workflow.Context) error
		// oneShotWorker registers Worker one-shot, and resume, where set, resumes the run.
		oneShotWorker bool
		resume        *operantv1.Resume
		signals       []timed
		// wantBudgets is each sub's Origin.budget, wantAt the Spend at two
		// hours, and wantSpend the Spend the next run resumes with.
		wantBudgets  []*operantv1.Budget
		wantGranted  map[string][]uint64
		wantAsked    []*operantv1.BudgetRequest
		wantAt       *operantv1.Spend
		wantSpend    *operantv1.Spend
		wantReported uint64
		// wantCarried, where set, is what Resume.spend holds of the requests, lifts and flags a continue-as-new carries.
		wantCarried *operantv1.Spend
	}{
		{
			name:        "success - each sub starts with a slice of the remainder, a half then a third",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third)},
		},
		{
			name:        "success - the definition's Slice sizes each",
			origin:      root,
			slice:       func(uint64, int) uint64 { return 101 },
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			wantBudgets: []*operantv1.Budget{{Tokens: 101}, {Tokens: 101}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: 202, Slices: held(101, 101)},
		},
		{
			name:        "success - an unlimited delegator starts unlimited subs",
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			wantBudgets: []*operantv1.Budget{nil, nil},
			wantSpend:   &operantv1.Spend{},
		},
		{
			name:        "success - a delegator at budget-v1's first version starts unlimited subs",
			origin:      root,
			version:     1,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{asking(w1)},
			wantBudgets: []*operantv1.Budget{nil, nil},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}},
		},
		{
			name:        "success - a sub's request is granted a slice of the remainder",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{asking(w1)},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			// What remains, 2640, over the two live subs and the delegator.
			wantGranted: map[string][]uint64{w1: {880}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third + 880, Slices: held(half+880, third)},
		},
		{
			// Root, this run as the middle, and a leaf: the middle asks with its whole budget plus the leaf's deficit,
			// at or past the slice the root holds for it, so the root funds it as short of tokens, not lifts it.
			name:    "success - a middle delegator short of tokens for its leaf asks past its own slice, and the root's grant funds the leaf",
			origin:  sub,
			replies: []*agentv1.CallModelOutput{starts, reply("")},
			signals: []timed{
				{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: half + 3001}},
				{3 * time.Hour, BudgetGrantSignalName, &operantv1.BudgetGrant{From: delegatorID, Tokens: granted}},
			},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantAsked:   []*operantv1.BudgetRequest{{From: workflowID, Spent: budget + 3001, Budget: &operantv1.Budget{Tokens: budget}}},
			// What it drew past its slice, 3001, plus the new remainder, 107369, over the two live subs and the middle.
			wantGranted: map[string][]uint64{w1: {3001 + 35789}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third), Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Reserved: half + third + 3001 + 35789, Slices: held(half+3001+35789, third)},
		},
		{
			name:    "success - a request under the sub's slice, at the provider's limit, is never funded, and a person's grant lifts it with none",
			origin:  root,
			replies: []*agentv1.CallModelOutput{starts, reply("")},
			signals: []timed{
				{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: 1}},
				{3 * time.Hour, BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted}},
			},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantGranted: map[string][]uint64{w1: {0}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third), Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Reserved: half + third, Slices: held(half, third)},
		},
		{
			name:    "success - a delegator holding a sub at the provider's limit asks its own delegator, whose grant of no tokens lifts both",
			origin:  sub,
			replies: []*agentv1.CallModelOutput{starts, reply("")},
			signals: []timed{
				{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: 1}},
				{3 * time.Hour, BudgetGrantSignalName, &operantv1.BudgetGrant{From: delegatorID}},
			},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantGranted: map[string][]uint64{w1: {0}},
			wantAsked:   []*operantv1.BudgetRequest{{From: workflowID, Spent: half + third, Budget: &operantv1.Budget{Tokens: budget}}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third), Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third)},
		},
		{
			name:    "success - a sub held at the provider's limit that ends no longer holds the run waiting",
			origin:  root,
			replies: []*agentv1.CallModelOutput{starts, reply(""), reply("")},
			signals: []timed{
				{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: 1}},
				{3 * time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Failed: "cancelled"}},
			},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third), Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: third, Slices: map[string]uint64{w2: third}},
		},
		{
			name:    "success - an unlimited delegator's sub held at the provider's limit that ends no longer holds it waiting",
			replies: []*agentv1.CallModelOutput{starts, reply(""), reply("")},
			signals: []timed{
				asking(w1),
				{3 * time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Failed: "cancelled"}},
			},
			wantBudgets: []*operantv1.Budget{nil, nil},
			wantAt:      &operantv1.Spend{Requested: true},
			wantSpend:   &operantv1.Spend{},
		},
		{
			name:    "success - an unlimited delegator holds a sub's request, which a grant lifts",
			replies: []*agentv1.CallModelOutput{starts, reply("")},
			signals: []timed{
				asking(w1),
				{3 * time.Hour, BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted}},
			},
			wantBudgets: []*operantv1.Budget{nil, nil},
			wantGranted: map[string][]uint64{w1: {0}},
			wantAt:      &operantv1.Spend{Requested: true},
			wantSpend:   &operantv1.Spend{},
		},
		{
			name:        "success - a delegator at budget-v1's second version funds a request under the sub's slice",
			origin:      root,
			version:     slicesVersion,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: 1}}},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantGranted: map[string][]uint64{w1: {880}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third + 880, Slices: held(half+880, third)},
		},
		{
			// The second request carries the budget the sub held before the first's grant landed.
			name:   "success - a request that crosses a grant in flight is answered from the grant, not read as limited",
			origin: root, replies: []*agentv1.CallModelOutput{starts, reply("")},
			signals: []timed{
				asking(w1),
				{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: half, Budget: &operantv1.Budget{Tokens: half}}},
			},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantGranted: map[string][]uint64{w1: {880}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third + 880, Slices: held(half+880, third)},
		},
		{
			name:      "success - a delegator before budget-crossing reads a crossing request by its figure, held as limited",
			origin:    root,
			uncrossed: true,
			replies:   []*agentv1.CallModelOutput{starts, reply("")},
			signals: []timed{
				asking(w1),
				{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: half, Budget: &operantv1.Budget{Tokens: half}}},
			},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantGranted: map[string][]uint64{w1: {880}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third + 880, Slices: held(half+880, third), Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third + 880, Slices: held(half+880, third), Requested: true},
		},
		{
			name:        "success - a request the remainder cannot fund waits for a person at a root, whose grant funds it",
			origin:      root,
			slice:       all,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{drained(w1), {3 * time.Hour, BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted}}},
			wantBudgets: []*operantv1.Budget{{Tokens: budget}, {Tokens: 0}},
			wantGranted: map[string][]uint64{w1: {granted}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: budget, Slices: held(budget, 0), Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Reserved: budget + granted, Slices: held(budget+granted, 0)},
		},
		{
			name:        "success - a delegator that cannot fund a request asks its own delegator",
			origin:      sub,
			slice:       all,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{drained(w1)},
			wantBudgets: []*operantv1.Budget{{Tokens: budget}, {Tokens: 0}},
			// What it has drawn: its slices to its subs.
			wantAsked: []*operantv1.BudgetRequest{{From: workflowID, Spent: budget, Budget: &operantv1.Budget{Tokens: budget}}},
			wantAt:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: budget, Slices: held(budget, 0), Requested: true},
			wantSpend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: budget, Slices: held(budget, 0), Requested: true},
			// The request, and each sub's one-shot flag, ride the continue-as-new.
			wantCarried: &operantv1.Spend{Pending: []*operantv1.SubRequest{{Id: w1, Drawn: budget}}, OneShots: map[string]bool{w1: false, w2: false}},
		},
		{
			name:        "success - a closed sub returns its slice, and what it spent is charged",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply(""), reply("")},
			signals:     []timed{{time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Failed: "cancelled", Spent: charged}}},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: charged, Reserved: third, Slices: map[string]uint64{w2: third}},
		},
		{
			name:        "success - an end naming another start returns nothing",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{{time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 2, Failed: "late", Spent: charged}}},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third)},
		},
		{
			name:        "success - a request from a sub this run does not fund is dropped",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{asking(workflowID + "/Worker-9")},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third)},
		},
		{
			name:        "success - a request past its slice is granted what it drew past it too",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: half + 503}}},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			// 503 drawn past its slice, and 880 of what remains, 2640, over the two live subs and the delegator.
			wantGranted: map[string][]uint64{w1: {1383}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third + 1383, Slices: held(half+1383, third)},
		},
		{
			name:        "success - a request the remainder cannot lift past zero waits, granted nothing",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{{time.Hour, BudgetRequestSignalName, &operantv1.BudgetRequest{From: w1, Spent: half + 3001}}},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third), Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third), Requested: true},
		},
		{
			name:        "success - a delegator at zero reads a sub's end, whose slice funds its next turn",
			origin:      root,
			slice:       all,
			replies:     []*agentv1.CallModelOutput{starts, reply("")},
			signals:     []timed{{time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Failed: "cancelled", Spent: charged}}},
			wantBudgets: []*operantv1.Budget{{Tokens: budget}, {Tokens: 0}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: charged, Slices: map[string]uint64{w2: 0}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: charged, Slices: map[string]uint64{w2: 0}},
		},
		{
			name:          "success - a one-shot sub's Result ends it, returning its slice and charging what it spent",
			origin:        root,
			oneShotWorker: true,
			replies:       []*agentv1.CallModelOutput{starts, reply(""), reply("")},
			signals:       []timed{{time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Result: &operantv1.Result{Quit: "worked"}, Spent: charged}}},
			wantBudgets:   []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantSpend:     &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: charged, Reserved: third, Slices: map[string]uint64{w2: third}},
		},
		{
			name:        "success - a Result of a sub that is not one-shot keeps its slice",
			origin:      root,
			replies:     []*agentv1.CallModelOutput{starts, reply(""), reply("")},
			signals:     []timed{{time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Result: &operantv1.Result{Quit: "worked"}, Spent: charged}}},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third)},
		},
		{
			name:          "success - a resumed delegator still ends a one-shot sub on its Result",
			origin:        root,
			oneShotWorker: true,
			resume: &operantv1.Resume{
				Agent: &agentv1.State{Provider: "test", Model: "claude-test", Tools: definition().Agent.Offered(),
					Context: &agentv1.Context{Messages: []*agentv1.Message{{Role: "system", Content: "You are an author."}}},
					Session: map[string]*anypb.Any{SubsKey: wrapped(&operantv1.Subs{Subs: map[string]*operantv1.Sub{w1: {Name: "Worker", Start: 1, Offered: true}}})}},
				Spend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half, Slices: map[string]uint64{w1: half}},
			},
			replies:   []*agentv1.CallModelOutput{quitReply("read")},
			signals:   []timed{{time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Result: &operantv1.Result{Quit: "worked"}, Spent: charged}}},
			wantSpend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: charged, Slices: map[string]uint64{}},
		},
		{
			name:      "success - a resumed delegator ends a one-shot sub on its Result by the flag its resume carries",
			origin:    root,
			resume:    carrying(&operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half, Slices: map[string]uint64{w1: half}, OneShots: map[string]bool{w1: true}}),
			replies:   []*agentv1.CallModelOutput{quitReply("read")},
			signals:   []timed{{time.Hour, ResultSignalName, &operantv1.OperantResult{From: w1, Start: 1, Result: &operantv1.Result{Quit: "worked"}, Spent: charged}}},
			wantSpend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: charged, Slices: map[string]uint64{}},
		},
		{
			name:    "success - a resumed delegator answers the sub's request its resume carries",
			origin:  root,
			resume:  carrying(&operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half, Slices: map[string]uint64{w1: half}, Pending: []*operantv1.SubRequest{{Id: w1, Drawn: half + 500}}}),
			replies: []*agentv1.CallModelOutput{quitReply("read")},
			signals: []timed{{3 * time.Hour, MessageSignalName, &operantv1.MessageInput{From: "alice", Text: "once more"}}},
			// What it drew past its slice, 500, plus the remainder over the one live sub and the delegator.
			wantGranted: map[string][]uint64{w1: {500 + 1980}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + 500 + 1980, Slices: map[string]uint64{w1: half + 500 + 1980}},
		},
		{
			name:        "success - a resumed delegator holds a sub at the provider's limit until a grant reaches it, then lifts it with none",
			origin:      root,
			resume:      carrying(&operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half, Slices: map[string]uint64{w1: half}, Lifts: []string{w1}}),
			replies:     []*agentv1.CallModelOutput{quitReply("read")},
			signals:     []timed{{3 * time.Hour, BudgetGrantSignalName, &operantv1.BudgetGrant{From: "alice", Tokens: granted}}, {4 * time.Hour, MessageSignalName, &operantv1.MessageInput{From: "alice", Text: "once more"}}},
			wantGranted: map[string][]uint64{w1: {0}},
			wantAt:      &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half, Slices: map[string]uint64{w1: half}, Requested: true},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget + granted}, Reserved: half, Slices: map[string]uint64{w1: half}},
		},
		{
			name:   "success - a key started again before its end is reported charges the earlier slice whole",
			origin: root,
			check: func(ctx workflow.Context) error {
				first, err := startWorker(ctx, "k")
				if err != nil {
					return err
				}
				if err := first.Close(ctx); err != nil {
					return err
				}
				_, err = startWorker(ctx, "k")
				return err
			},
			replies:     []*agentv1.CallModelOutput{reply("", finish("done"))},
			wantBudgets: []*operantv1.Budget{{Tokens: half}, {Tokens: 1980}},
			// What remains once the first slice is charged, 3960, over the one live sub and the delegator.
			wantSpend: &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: half, Reserved: 1980, Slices: map[string]uint64{workflowID + "/Worker-k": 1980}},
		},
		{
			name:   "success - a sub an operator terminates returns its slice, and none of it is charged",
			origin: root,
			check: func(ctx workflow.Context) error {
				_, err := startWorker(ctx, "terminated")
				return err
			},
			replies:     []*agentv1.CallModelOutput{reply("", finish("done"))},
			wantBudgets: []*operantv1.Budget{{Tokens: half}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}},
		},
		{
			name:   "success - a sub that reported and was then terminated charges what it reported",
			origin: root,
			check: func(ctx workflow.Context) error {
				_, err := startWorker(ctx, "reported-terminated")
				return err
			},
			replies:     []*agentv1.CallModelOutput{reply("", finish("done"))},
			wantBudgets: []*operantv1.Budget{{Tokens: half}},
			wantSpend:   &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Spent: charged},
		},
		{
			name:         "success - a delegator reports its subs' slices as spent",
			origin:       sub,
			replies:      []*agentv1.CallModelOutput{starts, quitReply("enough")},
			wantBudgets:  []*operantv1.Budget{{Tokens: half}, {Tokens: third}},
			wantSpend:    &operantv1.Spend{Budget: &operantv1.Budget{Tokens: budget}, Reserved: half + third, Slices: held(half, third)},
			wantReported: half + third,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			agents := agentmocks.NewMockAgentsActivities(t)
			registerModel(env, agents)
			worker := workerOperant()
			worker.OneShot = tt.oneShotWorker
			Register(env, unconfigured, worker)
			op := definition()
			op.Conclude = nil
			op.Agent.Tools = offerWorker(Fixed(&agentv1.Task{}))
			op.Slice = tt.slice
			if tt.check != nil {
				op.Conclude = []testStage{{Gates: []testGate{Check("start", func(ctx workflow.Context, _ *testRound) error { return tt.check(ctx) })}}}
			}
			Register(env, unconfigured, op)
			fakeWorker(env)
			if tt.version != 0 {
				env.OnGetVersion(budgetChange, workflow.DefaultVersion, carriedVersion).Return(tt.version)
			}
			if tt.uncrossed {
				env.OnGetVersion(crossingChange, workflow.DefaultVersion, 1).Return(workflow.DefaultVersion)
			}
			var heard []*agentv1.CallModelInput
			agents.EXPECT().CallModel(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
				heard = append(heard, proto.Clone(in).(*agentv1.CallModelInput))
				if len(heard) > len(tt.replies) {
					return nil, temporal.NewNonRetryableApplicationError("the script has no more turns", "Unscripted", nil)
				}
				return tt.replies[len(heard)-1], nil
			})
			var requested []*sandboxv1.RequestInput
			serveSandbox(t, env, signals, &requested)
			var reported []*operantv1.OperantResult
			signals.on(env, delegatorID, ResultSignalName, func(arg any) error {
				reported = append(reported, arg.(*operantv1.OperantResult))
				return nil
			}).Maybe()
			var asked []*operantv1.BudgetRequest
			signals.on(env, delegatorID, BudgetRequestSignalName, func(arg any) error {
				asked = append(asked, arg.(*operantv1.BudgetRequest))
				return nil
			}).Maybe()
			// A resumed delegator's subs run in no env of this test, so the grants to them are answered here.
			for id := range tt.wantGranted {
				if tt.resume != nil {
					signals.on(env, id, BudgetGrantSignalName, func(any) error { return nil })
				}
			}
			for _, s := range tt.signals {
				env.RegisterDelayedCallback(func() { env.SignalWorkflow(s.name, s.arg) }, s.at)
			}
			var at *operantv1.Status
			env.RegisterDelayedCallback(func() { at = queryStatus(t, env) }, 2*time.Hour)
			args := []any{charter(charterJSON)}
			if tt.resume != nil {
				raw, err := converter.GetDefaultDataConverter().ToPayload(tt.resume)
				if err != nil {
					t.Fatal(err)
				}
				args = append(args, converter.NewRawValue(raw), tt.origin)
			} else if tt.origin != nil {
				args = append(args, nil, tt.origin)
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
			if tt.origin != nil {
				into = append(into, &origin)
			}
			if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, into...); err != nil {
				t.Fatal(err)
			}
			if len(signals.children) != len(tt.wantBudgets) {
				t.Fatalf("started %d subs, want %d", len(signals.children), len(tt.wantBudgets))
			}
			for i, child := range signals.children {
				if got := child.args[2].(*operantv1.Origin).GetBudget(); !proto.Equal(got, tt.wantBudgets[i]) {
					t.Errorf("sub %d starts with %v, want %v", i, got, tt.wantBudgets[i])
				}
			}
			if got := uncarried(resume.GetSpend()); !proto.Equal(got, tt.wantSpend) {
				t.Errorf("Resume.spend is %v, want %v", got, tt.wantSpend)
			}
			if tt.wantCarried != nil {
				got := &operantv1.Spend{Pending: resume.GetSpend().GetPending(), Lifts: resume.GetSpend().GetLifts(), OneShots: resume.GetSpend().GetOneShots()}
				if !proto.Equal(got, tt.wantCarried) {
					t.Errorf("Resume.spend carries %v, want %v", got, tt.wantCarried)
				}
			}
			if tt.wantAt != nil && !proto.Equal(uncarried(at.GetSpend()), tt.wantAt) {
				t.Errorf("Status.spend at two hours is %v, want %v", at.GetSpend(), tt.wantAt)
			}
			if fmt.Sprint(signals.granted) != fmt.Sprint(tt.wantGranted) {
				t.Errorf("granted %v, want %v", signals.granted, tt.wantGranted)
			}
			if len(asked) != len(tt.wantAsked) {
				t.Fatalf("asked %v, want %v", asked, tt.wantAsked)
			}
			for i := range asked {
				if !proto.Equal(asked[i], tt.wantAsked[i]) {
					t.Errorf("request %d is %v, want %v", i, asked[i], tt.wantAsked[i])
				}
			}
			if tt.wantReported != 0 && (len(reported) == 0 || reported[len(reported)-1].GetSpent() != tt.wantReported) {
				t.Errorf("reported %v, want spent %d", reported, tt.wantReported)
			}
			assertNoFigure(t, heard, resume, half, third, half+third, 880, 1383, 1980, charged, budget+granted+budget)
		})
	}
}

// renderSubResult reads a sub's Result, and never the spend its OperantResult carries.
func TestRenderSubResult_HoldsNoFigure(t *testing.T) {
	for _, in := range []*operantv1.OperantResult{
		{From: "Lead-1/Worker-1", Result: &operantv1.Result{Quit: "worked"}, Spent: 15326},
		{From: "Lead-1/Worker-1", Failed: "cancelled", Spent: 15326},
		// A sub that ends at the provider's spend limit, as it does before budget-v1's version 3.
		{From: "Lead-1/Worker-1", Failed: reason(atLimit()), Spent: 15326},
	} {
		text := render(&operantv1.Entry{Kind: operantv1.Kind_KIND_SUB_RESULT, From: in.GetFrom(), Payload: wrapped(in)})
		if strings.Contains(text, "15326") || strings.Contains(text, limitedText) {
			t.Errorf("the entry reads %q", text)
		}
		for _, word := range []string{"spent", "spend", "limit", "usage", "grant"} {
			if strings.Contains(strings.ToLower(text), word) {
				t.Errorf("the entry reads %q", text)
			}
		}
	}
}

// uncarried is spend without the requests, lifts and one-shot flags a continue-as-new carries.
func uncarried(spend *operantv1.Spend) *operantv1.Spend {
	if spend == nil {
		return nil
	}
	spend = proto.CloneOf(spend)
	spend.Pending, spend.Lifts, spend.OneShots = nil, nil, nil
	return spend
}
