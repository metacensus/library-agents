package agent

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/temporal"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

func TestFlexAllows(t *testing.T) {
	first := &agentv1.Route{Provider: "a", Model: "opus", Tier: "frontier"}
	tests := []struct {
		name string
		flex agentv1.Flex
		to   *agentv1.Route
		want bool
	}{
		{name: "same-model, the model on another provider", flex: agentv1.Flex_FLEX_SAME_MODEL, to: &agentv1.Route{Provider: "b", Model: "opus"}, want: true},
		{name: "same-model, another model", flex: agentv1.Flex_FLEX_SAME_MODEL, to: &agentv1.Route{Provider: "b", Model: "sonnet", Tier: "frontier"}},
		{name: "same-tier, the tier", flex: agentv1.Flex_FLEX_SAME_TIER, to: &agentv1.Route{Provider: "b", Model: "sonnet", Tier: "frontier"}, want: true},
		{name: "same-tier, another tier", flex: agentv1.Flex_FLEX_SAME_TIER, to: &agentv1.Route{Provider: "b", Model: "opus", Tier: "small"}},
		{name: "any-capable", flex: agentv1.Flex_FLEX_ANY_CAPABLE, to: &agentv1.Route{Provider: "b", Model: "haiku"}, want: true},
		{name: "pinned", flex: agentv1.Flex_FLEX_PINNED, to: &agentv1.Route{Provider: "b", Model: "opus", Tier: "frontier"}},
		{name: "unspecified", flex: agentv1.Flex_FLEX_UNSPECIFIED, to: &agentv1.Route{Provider: "b", Model: "opus", Tier: "frontier"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := FlexAllows(tt.flex, first, tt.to); got != tt.want {
				t.Errorf("FlexAllows = %t, want %t", got, tt.want)
			}
		})
	}
	t.Run("same-tier compares no empty tier", func(t *testing.T) {
		if FlexAllows(agentv1.Flex_FLEX_SAME_TIER, &agentv1.Route{}, &agentv1.Route{}) {
			t.Error("two routes with no tier were the same tier")
		}
	})
}

func TestNextRoute(t *testing.T) {
	order := []*agentv1.Route{
		{Provider: "a", Model: "opus", Tier: "frontier"},
		{Provider: "a", Model: "opus-2", Tier: "frontier"},
		{Provider: "b", Model: "opus", Tier: "frontier"},
		{Provider: "c", Model: "haiku", Tier: "small"},
	}
	unavailable, spend := agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE, agentv1.MoveCause_MOVE_CAUSE_SPEND_LIMIT
	tests := []struct {
		name    string
		flex    agentv1.Flex
		current uint32
		cause   agentv1.MoveCause
		want    int
		ok      bool
	}{
		{name: "any-capable moves to the next route", flex: agentv1.Flex_FLEX_ANY_CAPABLE, cause: unavailable, want: 1, ok: true},
		{name: "same-model skips routes of another model", flex: agentv1.Flex_FLEX_SAME_MODEL, cause: unavailable, want: 2, ok: true},
		{name: "same-tier skips routes of another tier", flex: agentv1.Flex_FLEX_SAME_TIER, current: 2, cause: unavailable, ok: false},
		{name: "a spend limit skips routes of the provider it failed on", flex: agentv1.Flex_FLEX_ANY_CAPABLE, cause: spend, want: 2, ok: true},
		{name: "moves go forward only, so the last route has none", flex: agentv1.Flex_FLEX_ANY_CAPABLE, current: 3, cause: unavailable},
		{name: "pinned never moves", flex: agentv1.Flex_FLEX_PINNED, cause: unavailable},
		{name: "a current past the order moves nowhere", flex: agentv1.Flex_FLEX_ANY_CAPABLE, current: 9, cause: unavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := NextRoute(&agentv1.ModelChoice{Flex: tt.flex, Order: order, Current: tt.current}, tt.cause)
			if got != tt.want || ok != tt.ok {
				t.Errorf("NextRoute = %d, %t, want %d, %t", got, ok, tt.want, tt.ok)
			}
		})
	}
}

func TestMoveCauseOf(t *testing.T) {
	// The workflow's ActivityError wraps the failure; these wrap it the same way.
	activityError := func(cause error) error {
		return fmt.Errorf("activity error: %w", cause)
	}
	tests := []struct {
		name string
		err  error
		want agentv1.MoveCause
	}{
		{name: "Unavailable", err: temporal.NewApplicationError("down", UnavailableType), want: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE},
		{name: "Unavailable inside an ActivityError", err: activityError(temporal.NewApplicationError("down", UnavailableType)), want: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE},
		{name: "a window's timeout", err: activityError(temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, nil)), want: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE},
		{name: "a timeout whose last attempt was Unavailable", err: activityError(temporal.NewTimeoutError(enumspb.TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, temporal.NewApplicationError("down", UnavailableType))), want: agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE},
		{name: "SpendLimit", err: activityError(temporal.NewNonRetryableApplicationError("limit", SpendLimitType, nil)), want: agentv1.MoveCause_MOVE_CAUSE_SPEND_LIMIT},
		{name: "RouteRejected", err: activityError(temporal.NewNonRetryableApplicationError("no", RouteRejectedType, nil))},
		{name: "a mismatch", err: activityError(temporal.NewNonRetryableApplicationError("no", "ModelMismatch", nil))},
		{name: "a cancel", err: activityError(temporal.NewCanceledError())},
		{name: "a plain error", err: errors.New("boom")},
		{name: "a context cancel", err: fmt.Errorf("call: %w", context.Canceled)},
		{name: "no error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := MoveCauseOf(tt.err); got != tt.want {
				t.Errorf("MoveCauseOf = %v, want %v", got, tt.want)
			}
		})
	}
}

// Moves are a function of the recorded choice, so a config that is no file
// drives them exactly as the file does: the same jobs, as routes in memory and
// as testdata/model-config.yaml, choose alike and so move alike on every
// failure, and no move under a data class reaches a route not cleared for it.
func TestNextRoute_anyConfig(t *testing.T) {
	memory := memoryConfig{
		"extract": {Flex: agentv1.Flex_FLEX_ANY_CAPABLE, Order: []Route{
			{Provider: "anthropic", Model: "claude-sonnet-5-5", Cleared: []string{"general"}},
			{Provider: "scripted", Model: "claude-sonnet-5-5", Cleared: []string{"general", "confidential"}},
			{Provider: "scripted", Model: "claude-haiku-5-5"},
		}},
		"pin": {Flex: agentv1.Flex_FLEX_SAME_MODEL, Order: []Route{
			{Provider: "anthropic", Model: "claude-opus-5-5"}, {Provider: "scripted", Model: "claude-opus-5-5"},
		}},
	}
	file, err := fileConfig(t, filepath.Join("testdata", "model-config.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cleared := map[string][]string{"scripted/claude-sonnet-5-5": {"general", "confidential"}, "anthropic/claude-sonnet-5-5": {"general"}}
	tests := []struct {
		name string
		in   *agentv1.ChooseModelInput
		// want is each route's index the run reaches by failing as Unavailable, and again as SpendLimit, from the first.
		wantUnavailable, wantSpend []int
	}{
		{name: "success - any-capable, with no class, moves through every route, and a spend limit leaves the provider it failed on once", in: &agentv1.ChooseModelInput{Job: "extract"}, wantUnavailable: []int{1, 2}, wantSpend: []int{1}},
		{name: "success - a general class keeps the two cleared routes and moves between them", in: &agentv1.ChooseModelInput{Job: "extract", Data: "general"}, wantUnavailable: []int{1}, wantSpend: []int{1}},
		{name: "success - a confidential class keeps one route and has nowhere to move", in: &agentv1.ChooseModelInput{Job: "extract", Data: "confidential"}},
		{name: "success - a pinned model moves to the same model on another provider", in: &agentv1.ChooseModelInput{Job: "pin", Model: "claude-opus-5-5"}, wantUnavailable: []int{1}, wantSpend: []int{1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var walks [][]int
			for _, c := range []ModelConfig{memory, file} {
				p, err := newServing(t, map[string]string{"MODEL_CONFIG": c.Name()}, c)
				if err != nil {
					t.Fatal(err)
				}
				choice, err := p.ChooseModel(t.Context(), tt.in)
				if err != nil {
					t.Fatal(err)
				}
				for _, cause := range []agentv1.MoveCause{agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE, agentv1.MoveCause_MOVE_CAUSE_SPEND_LIMIT} {
					var walk []int
					for choice.Current = 0; ; {
						next, ok := NextRoute(choice, cause)
						if !ok {
							break
						}
						route := choice.GetOrder()[next]
						if tt.in.GetData() != "" && !slices.Contains(cleared[route.GetProvider()+"/"+route.GetModel()], tt.in.GetData()) {
							t.Errorf("%s: a move reached %s/%s, not cleared for %q", c.Name(), route.GetProvider(), route.GetModel(), tt.in.GetData())
						}
						walk, choice.Current = append(walk, next), uint32(next)
					}
					walks = append(walks, walk)
				}
			}
			if !slices.Equal(walks[0], walks[2]) || !slices.Equal(walks[1], walks[3]) {
				t.Errorf("memory moved %v and %v, file moved %v and %v", walks[0], walks[1], walks[2], walks[3])
			}
			if !slices.Equal(walks[0], tt.wantUnavailable) || !slices.Equal(walks[1], tt.wantSpend) {
				t.Errorf("moved %v and %v, want %v and %v", walks[0], walks[1], tt.wantUnavailable, tt.wantSpend)
			}
		})
	}
}
