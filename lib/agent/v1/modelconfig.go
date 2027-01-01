package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/types/known/durationpb"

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
	// Data is the definition's data class; empty is none. ChooseModel keeps
	// only the routes cleared for it, so a config may answer every route.
	Data string
	// Model is the one model the caller pins the job to, the maker's id; empty
	// pins none.
	Model string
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

// Route is one model a provider serves, with what decides a call to it.
type Route struct {
	Provider string
	// Model is the maker's id; the adapter sends its provider's spelling.
	Model string
	// Tier is what FLEX_SAME_TIER compares for equality; empty matches none.
	Tier string
	// Effort is low, medium, high, xhigh or max; empty is the model's default.
	Effort string
	// MaxOutput is the most tokens a reply may hold; zero is the adapter's default.
	MaxOutput uint32
	// Timeout bounds one attempt; zero is the adapter's.
	Timeout  time.Duration
	Endpoint string
	// ZDR: the OpenRouter adapter holds the call to strict zero data
	// retention on Endpoint; other providers receive it in CallModelInput.zdr.
	ZDR bool
	// Cleared is the data classes the config clears this route for, and the
	// only ones it is kept under: a route of none carries no classed data.
	// It is never recorded in the choice.
	Cleared []string
	Price   Price
}

// Price is USD per million tokens.
type Price struct {
	Input, CacheWrite, CacheRead, Output float64
}

// proto is r as ModelChoice records it.
func (r Route) proto() *agentv1.Route {
	out := &agentv1.Route{
		Provider: r.Provider, Model: r.Model, Tier: r.Tier, Effort: r.Effort, MaxOutput: r.MaxOutput,
		Endpoint: r.Endpoint, Zdr: r.ZDR,
	}
	if r.Timeout > 0 {
		out.Timeout = durationpb.New(r.Timeout)
	}
	if r.Price != (Price{}) {
		out.Price = &agentv1.Price{Input: r.Price.Input, CacheWrite: r.Price.CacheWrite, CacheRead: r.Price.CacheRead, Output: r.Price.Output}
	}
	return out
}

var efforts = []string{"low", "medium", "high", "xhigh", "max"}

// validate refuses a route no adapter could send, and one with no tier under
// flex same-tier, which compares tiers.
func (r Route) validate(flex agentv1.Flex) error {
	if flex == agentv1.Flex_FLEX_SAME_TIER && r.Tier == "" {
		return fmt.Errorf("route %s %s: no tier, which flex same-tier compares", r.Provider, r.Model)
	}
	if r.Effort != "" && !slices.Contains(efforts, r.Effort) {
		return fmt.Errorf("route %s %s: effort %q is not low, medium, high, xhigh or max", r.Provider, r.Model, r.Effort)
	}
	for i, c := range r.Cleared {
		if !dataClass.MatchString(c) {
			return fmt.Errorf("route %s %s: cleared %q is not %s", r.Provider, r.Model, c, dataClass)
		}
		if slices.Contains(r.Cleared[:i], c) {
			return fmt.Errorf("route %s %s: cleared %q is listed twice", r.Provider, r.Model, c)
		}
	}
	return nil
}

// Refusal types of ChooseModel, non-retryable.
const (
	// BadRouteType is the type of the error ChooseModel returns where a
	// config's route is not one an adapter could send.
	BadRouteType = "BadRoute"
	// NoModelConfigType is the type of the error ChooseModel returns where the
	// worker reads no config.
	NoModelConfigType = "NoModelConfig"
	// NoRouteType is the type of the error ChooseModel returns where no route
	// of the config's answer is allowed and served.
	NoRouteType = "NoRoute"
)

// modelConfig selects the config called name (MODEL_CONFIG) from configs: none
// when name is empty, an error when it is absent or two configs share a name.
func modelConfig(configs []ModelConfig, name string) (ModelConfig, error) {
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
// those whose provider the run allows, the worker serves and, where the input
// names a data class, the config clears for it, in order. Where
// the input pins a model, it keeps only that model's routes, by exact id, and
// records flex FLEX_SAME_MODEL.
func (p *providers) ChooseModel(ctx context.Context, in *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
	if p.config == nil {
		return nil, temporal.NewNonRetryableApplicationError("the worker reads no model config", NoModelConfigType, nil)
	}
	routes, err := p.config.Routes(ctx, RouteQuery{Operant: in.GetOperant(), Job: in.GetJob(), Allow: in.GetAllow(), Data: in.GetData(), Model: in.GetModel()})
	if err != nil {
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) && appErr.NonRetryable() {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), appErr.Type(), err)
		}
		return nil, temporal.NewApplicationError("model config: "+err.Error(), "ModelConfig", err)
	}
	choice := &agentv1.ModelChoice{Job: in.GetJob(), Flex: routes.Flex, Config: p.config.Name(), Revision: routes.Revision, Data: in.GetData()}
	if in.GetModel() != "" {
		choice.Flex = agentv1.Flex_FLEX_SAME_MODEL
	}
	for _, r := range routes.Order {
		if err := r.validate(routes.Flex); err != nil {
			return nil, temporal.NewNonRetryableApplicationError(err.Error(), BadRouteType, err)
		}
		if in.GetModel() != "" && r.Model != in.GetModel() {
			continue
		}
		if _, ok := p.served[r.Provider]; !ok {
			continue
		}
		if len(in.GetAllow()) > 0 && !slices.Contains(in.GetAllow(), r.Provider) {
			continue
		}
		if in.GetData() != "" && !slices.Contains(r.Cleared, in.GetData()) {
			continue
		}
		choice.Order = append(choice.Order, r.proto())
	}
	if len(choice.Order) == 0 {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("no route for job %q in an allowed, served provider%s", in.GetJob(), clearedFor(in.GetData())), NoRouteType, nil)
	}
	return choice, nil
}

// clearedFor is the clause of NoRoute's message naming the data class.
func clearedFor(data string) string {
	if data == "" {
		return ""
	}
	return fmt.Sprintf(", cleared for data %q", data)
}
