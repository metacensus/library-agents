package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"

	"go.temporal.io/sdk/temporal"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// A ModelConfig answers which models a job may use. An application provides
// one to the fx group model-configs, and MODEL_CONFIG names the one the
// worker reads. Routes may do I/O: ChooseModel calls it as an activity and
// records the answer, so replay never calls it. An error it returns retries,
// unless it wraps a non-retryable temporal.ApplicationError, whose type
// ChooseModel keeps.
type ModelConfig interface {
	// Name is what MODEL_CONFIG selects, and what ModelChoice.config records.
	Name() string
	// Routes is the routes for q's job, before the worker keeps the ones its
	// run's allow and its providers permit.
	Routes(ctx context.Context, q RouteQuery) (Routes, error)
}

// RouteQuery is what a ModelConfig is asked.
type RouteQuery struct {
	// Operant is the workflow type: an Operant's name, or a reviewer's
	// <operant>/review/<name>.
	Operant string
	// Job is the definition's Job.Type.
	Job string
	// Allow is the providers the run's data may go to; empty is every one.
	Allow []string
}

// Routes is a ModelConfig's answer.
type Routes struct {
	// Revision is the config's version as it answered, such as a file's sha256.
	Revision string
	// Flex is how far a run may move from the first route of Order.
	Flex agentv1.Flex
	// Order is the routes the job may use, first the one a run starts on.
	Order []Route
}

// Route is one model a provider serves.
type Route struct {
	Provider, Model string
}

// Refusal types of ChooseModel, non-retryable.
const (
	// NoModelConfigType is the type of the error ChooseModel returns where the
	// worker reads no config.
	NoModelConfigType = "NoModelConfig"
	// NoRouteType is the type of the error ChooseModel returns where no route
	// of the config's answer is allowed and served.
	NoRouteType = "NoRoute"
)

// modelConfig selects the config MODEL_CONFIG names from configs: none when
// it is unset, and an error when it names one the worker lacks or two share.
func modelConfig(configs []ModelConfig) (ModelConfig, error) {
	byName := map[string]ModelConfig{}
	for _, c := range configs {
		if !providerName.MatchString(c.Name()) {
			return nil, fmt.Errorf("model config %q: a name holds only letters, digits, - and _", c.Name())
		}
		if byName[c.Name()] != nil {
			return nil, fmt.Errorf("model config %q is given twice", c.Name())
		}
		byName[c.Name()] = c
	}
	name := os.Getenv("MODEL_CONFIG")
	if name == "" {
		return nil, nil
	}
	c, ok := byName[name]
	if !ok {
		return nil, fmt.Errorf("MODEL_CONFIG: %q is not a model config this worker has", name)
	}
	return c, nil
}

// ChooseModel asks the worker's model config for the job's routes and keeps
// those whose provider the run allows and the worker serves, in order.
func (p *providers) ChooseModel(ctx context.Context, in *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
	if p.config == nil {
		return nil, temporal.NewNonRetryableApplicationError("the worker reads no model config", NoModelConfigType, nil)
	}
	routes, err := p.config.Routes(ctx, RouteQuery{Operant: in.GetOperant(), Job: in.GetJob(), Allow: in.GetAllow()})
	if err != nil {
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) && appErr.NonRetryable() {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), appErr.Type(), err)
		}
		return nil, temporal.NewApplicationError("model config: "+err.Error(), "ModelConfig", err)
	}
	choice := &agentv1.ModelChoice{Job: in.GetJob(), Flex: routes.Flex, Config: p.config.Name(), Revision: routes.Revision}
	for _, r := range routes.Order {
		if _, ok := p.served[r.Provider]; !ok {
			continue
		}
		if len(in.GetAllow()) > 0 && !slices.Contains(in.GetAllow(), r.Provider) {
			continue
		}
		choice.Order = append(choice.Order, &agentv1.Route{Provider: r.Provider, Model: r.Model})
	}
	if len(choice.Order) == 0 {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("no route for job %q in an allowed, served provider", in.GetJob()), NoRouteType, nil)
	}
	return choice, nil
}
