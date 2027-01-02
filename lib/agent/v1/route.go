package agent

import (
	"errors"

	"go.temporal.io/sdk/temporal"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// FlexAllows reports whether a run whose first route is from may move to
// route to under flex: FLEX_SAME_MODEL to one of the same model,
// FLEX_SAME_TIER to one of the same non-empty tier, FLEX_ANY_CAPABLE to any,
// and FLEX_PINNED, or a flex unset, to none.
func FlexAllows(flex agentv1.Flex, from, to *agentv1.Route) bool {
	switch flex {
	case agentv1.Flex_FLEX_SAME_MODEL:
		return from.GetModel() == to.GetModel()
	case agentv1.Flex_FLEX_SAME_TIER:
		return from.GetTier() != "" && from.GetTier() == to.GetTier()
	case agentv1.Flex_FLEX_ANY_CAPABLE:
		return true
	default:
		return false
	}
}

// CurrentRoute is the route of choice a run calls, its order at current, or
// nil where the choice holds none. A current past the order is the first
// route.
func CurrentRoute(choice *agentv1.ModelChoice) *agentv1.Route {
	order := choice.GetOrder()
	if len(order) == 0 {
		return nil
	}
	if i := int(choice.GetCurrent()); i < len(order) {
		return order[i]
	}
	return order[0]
}

// NextRoute is the index of the route a run on choice's current route moves
// to on a failure of cause: the first route after it that the choice's flex
// allows from the first route and, for MOVE_CAUSE_SPEND_LIMIT, that is on
// another provider than the current route's. Routes move forward only. It
// reads nothing but the choice.
func NextRoute(choice *agentv1.ModelChoice, cause agentv1.MoveCause) (int, bool) {
	order := choice.GetOrder()
	current := int(choice.GetCurrent())
	if current >= len(order) {
		return 0, false
	}
	for i := current + 1; i < len(order); i++ {
		if !FlexAllows(choice.GetFlex(), order[0], order[i]) {
			continue
		}
		if cause == agentv1.MoveCause_MOVE_CAUSE_SPEND_LIMIT && order[i].GetProvider() == order[current].GetProvider() {
			continue
		}
		return i, true
	}
	return 0, false
}

// MoveCauseOf is the cause a failed model call moves a run for: Unavailable
// for an error of that type and for a timeout of the call's window, which
// carries no type of its own; SpendLimit for that type; none, unspecified,
// for a cancel and for every other failure.
func MoveCauseOf(err error) agentv1.MoveCause {
	if err == nil || temporal.IsCanceledError(err) {
		return agentv1.MoveCause_MOVE_CAUSE_UNSPECIFIED
	}
	var app *temporal.ApplicationError
	if errors.As(err, &app) {
		switch app.Type() {
		case UnavailableType:
			return agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE
		case SpendLimitType:
			return agentv1.MoveCause_MOVE_CAUSE_SPEND_LIMIT
		}
		return agentv1.MoveCause_MOVE_CAUSE_UNSPECIFIED
	}
	if temporal.IsTimeoutError(err) {
		return agentv1.MoveCause_MOVE_CAUSE_UNAVAILABLE
	}
	return agentv1.MoveCause_MOVE_CAUSE_UNSPECIFIED
}
