package agent

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"go.temporal.io/sdk/temporal"
	"go.uber.org/fx"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// A Provider sends one request to its models, with the key read from its
// key file for that call.
type Provider interface {
	Name() string
	CallModel(ctx context.Context, key string, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error)
}

// builtinProvider serves a run recorded before its provider was.
const builtinProvider = "anthropic"

// Providers is the operant worker's CallModel: each call goes to the
// provider it names, with that provider's key file read again.
type Providers struct {
	served map[string]served
}

type served struct {
	provider Provider
	keyFile  string
}

// ProvidersIn is every Provider in the fx group providers.
type ProvidersIn struct {
	fx.In
	Providers []Provider `group:"providers"`
}

// NewProviders serves the providers MODEL_PROVIDERS lists, each keyed by the
// file MODEL_PROVIDER_<NAME>_KEY_FILE names, <NAME> upper-cased with - as _.
// It refuses a listed provider no group member names, and a key file that is
// unreadable or empty.
func NewProviders(in ProvidersIn) (*Providers, error) {
	list := os.Getenv("MODEL_PROVIDERS")
	if list == "" {
		return nil, errors.New("MODEL_PROVIDERS is required")
	}
	byName := map[string]Provider{}
	for _, p := range in.Providers {
		if byName[p.Name()] != nil {
			return nil, fmt.Errorf("provider %q is given twice", p.Name())
		}
		byName[p.Name()] = p
	}
	serving := map[string]served{}
	keys := map[string]string{}
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		p, ok := byName[name]
		if !ok {
			return nil, fmt.Errorf("MODEL_PROVIDERS: %q is not a provider this worker has", name)
		}
		key := "MODEL_PROVIDER_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_")) + "_KEY_FILE"
		if other, ok := keys[key]; ok && other != name {
			return nil, fmt.Errorf("MODEL_PROVIDERS: %q and %q both read %s", other, name, key)
		}
		keys[key] = name
		file := os.Getenv(key)
		if file == "" {
			return nil, fmt.Errorf("%s is required", key)
		}
		if _, err := readKey(file); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		serving[name] = served{provider: p, keyFile: file}
	}
	return &Providers{served: serving}, nil
}

// CallModel reads the key at each call, so a rotated file takes effect
// without a restart. A key it cannot read retries, as a rotation does not
// last.
func (p *Providers) CallModel(ctx context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	name := cmp.Or(in.GetProvider(), builtinProvider)
	s, ok := p.served[name]
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("provider not served: %s", name), "ProviderNotServed", nil)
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
