package agent

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.uber.org/fx"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// A Provider sends one request to its models, with the key read from its
// key file for that call. A failure past which another model would answer
// carries one of two types: Unavailable, retryable, for a transport error, the
// call's own timeout, a 429 or a 5xx; RouteRejected, non-retryable, for a 401,
// 403 or 404. A spent limit is SpendLimit, and any other failure is neither.
type Provider interface {
	Name() string
	CallModel(ctx context.Context, key string, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error)
}

// UnavailableType is the type of the retryable error a Provider's CallModel
// returns for a transport error, its own timeout, a 429 or a 5xx.
const UnavailableType = "Unavailable"

// SpendLimitType is the type of the non-retryable error a Provider's
// CallModel returns when the provider refuses a call at a spend limit, which
// no retry lifts.
const SpendLimitType = "SpendLimit"

// RouteRejectedType is the type of the non-retryable error a Provider's
// CallModel returns when the provider rejects the route itself, with a 401, 403
// or 404, which no retry and no later call of that route lifts.
const RouteRejectedType = "RouteRejected"

// Refusal is the details of a Refusal error; Category is empty when the response names none.
type Refusal struct {
	Category string `json:"category"`
}

// builtinProvider serves a run recorded before its provider was.
const builtinProvider = "anthropic"

// highResolution is each provider's models on the high-resolution image tier
// (spec/sandbox/v1/filesystem-toolset.md § Conventions), a snapshot named
// without its date; every other model is on the standard tier.
var highResolution = map[string][]string{
	builtinProvider: {
		"claude-opus-4-7", "claude-opus-4-8", "claude-opus-5", "claude-opus-5-5", "claude-opus-5-6",
		"claude-sonnet-5", "claude-sonnet-5-5", "claude-sonnet-5-6", "claude-haiku-5-5",
		"claude-fable-5", "claude-fable-5-1", "claude-fable-5-2",
		"claude-mythos-5", "claude-mythos-5-1", "claude-mythos-5-2", "claude-mythos-preview",
	},
}

var snapshotDate = regexp.MustCompile(`-\d{8}$`)

// imageLimits is the image tier of provider's model.
func imageLimits(provider, model string) *sandboxv1.ImageLimits {
	if isOpenRouter(provider) {
		provider, model = builtinProvider, anthropicModel(model)
	}
	if slices.Contains(highResolution[cmp.Or(provider, builtinProvider)], snapshotDate.ReplaceAllString(model, "")) {
		return &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}
	}
	return &sandboxv1.ImageLimits{LongEdge: 1568, VisualTokens: 1568}
}

// providers sends each call to the provider it names, with that provider's
// key file read again.
type providers struct {
	served map[string]served
	config ModelConfig // nil where the worker reads none
}

type served struct {
	provider Provider
	keyFile  string
	slots    chan struct{} // nil where the provider is uncapped
}

// providerName is what a provider's Name may hold, so its key file variable
// can be set.
var providerName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// ProvidersIn is every Provider in the fx group providers.
type ProvidersIn struct {
	fx.In
	Providers []Provider    `group:"providers"`
	Configs   []ModelConfig `group:"model-configs"`
	Config    *config.Config
}

// NewProviders is the operant worker's CallModel and ChooseModel. It serves the providers
// MODEL_PROVIDERS lists, each keyed by the file MODEL_PROVIDER_<NAME>_KEY_FILE
// names, <NAME> upper-cased with - as _, and caps the calls in flight on each
// key at the positive integer MODEL_PROVIDER_<NAME>_CONCURRENCY names, none
// where it is unset. It refuses at startup what it cannot
// serve as listed, and any group member, listed or not, that is given twice
// or whose name cannot be such a <NAME>. It reads the model config MODEL_CONFIG
// names from the group model-configs, none when unset, and refuses a name the
// group lacks and a config given twice.
func NewProviders(in ProvidersIn) (agentv1.AgentsActivities, error) {
	byName := map[string]Provider{}
	for _, p := range in.Providers {
		if !providerName.MatchString(p.Name()) {
			return nil, fmt.Errorf("provider %q: a name holds only letters, digits, - and _", p.Name())
		}
		if byName[p.Name()] != nil {
			return nil, fmt.Errorf("provider %q is given twice", p.Name())
		}
		byName[p.Name()] = p
	}
	serving := map[string]served{}
	keys := map[string]string{}
	for _, mp := range in.Config.Model.Providers {
		name := mp.Name
		if _, ok := serving[name]; ok {
			return nil, fmt.Errorf("MODEL_PROVIDERS lists %q twice", name)
		}
		p, ok := byName[name]
		if !ok {
			return nil, fmt.Errorf("MODEL_PROVIDERS: %q is not a provider this worker has", name)
		}
		key := mp.KeyVar
		if other, ok := keys[key]; ok {
			return nil, fmt.Errorf("MODEL_PROVIDERS: %q and %q both read %s", other, name, key)
		}
		keys[key] = name
		file := mp.KeyFile
		if file == "" {
			return nil, fmt.Errorf("%s is required", key)
		}
		if _, err := readKey(file); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		var slots chan struct{}
		if mp.Concurrency != "" {
			n, err := strconv.Atoi(mp.Concurrency)
			if err != nil || n < 1 {
				return nil, fmt.Errorf("%s: %q is not a positive integer", mp.ConcurrencyVar, mp.Concurrency)
			}
			slots = make(chan struct{}, n)
		}
		serving[name] = served{provider: p, keyFile: file, slots: slots}
	}
	if len(serving) == 0 {
		return nil, errors.New("MODEL_PROVIDERS lists no provider")
	}
	mc, err := modelConfig(in.Configs, in.Config.Model.Config)
	if err != nil {
		return nil, err
	}
	return &providers{served: serving, config: mc}, nil
}

// CallModel reads the key at each call, so a rotated file takes effect
// without a restart. A key it cannot read retries, as a rotation does not
// last. A capped provider's call waits for a slot inside its context, and a
// wait the context ends fails as the context's error, as an adapter's call
// it ends does.
func (p *providers) CallModel(ctx context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	name := cmp.Or(in.GetProvider(), builtinProvider)
	s, ok := p.served[name]
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("provider not served: %s", name), "ProviderNotServed", nil)
	}
	if s.slots != nil {
		select {
		case s.slots <- struct{}{}:
			defer func() { <-s.slots }()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	key, err := readKey(s.keyFile)
	if err != nil {
		return nil, temporal.NewApplicationError("key unreadable", "KeyUnreadable", err)
	}
	return s.provider.CallModel(ctx, key, in)
}

// readKey reads a key file, trimmed of the newline an editor or secret store leaves.
func readKey(file string) (string, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return "", err
	}
	key := strings.TrimSpace(string(data))
	if key == "" {
		return "", fmt.Errorf("%s is empty", file)
	}
	return key, nil
}
