package agent

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/workers/config/configtest"
)

// fake answers with its name and the key it was given.
type fake string

func (f fake) Name() string { return string(f) }

func (f fake) CallModel(_ context.Context, key string, _ *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{Role: "assistant", Content: string(f) + ":" + key}}, nil
}

func TestNewProviders(t *testing.T) {
	dir := t.TempDir()
	keyFile := func(name, data string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	key, empty := keyFile("key", "k\n"), keyFile("empty", " \n")
	tests := []struct {
		name      string
		providers []Provider
		env       map[string]string
		wantErr   string
	}{
		{
			name:      "error - no MODEL_PROVIDERS",
			providers: []Provider{fake("anthropic")},
			wantErr:   "MODEL_PROVIDERS lists no provider",
		},
		{
			name:      "error - a listed provider the worker does not have",
			providers: []Provider{fake("anthropic")},
			env:       map[string]string{"MODEL_PROVIDERS": "other"},
			wantErr:   `"other" is not a provider`,
		},
		{
			name:      "error - two providers of one name",
			providers: []Provider{fake("anthropic"), fake("anthropic")},
			env:       map[string]string{"MODEL_PROVIDERS": "anthropic"},
			wantErr:   `"anthropic" is given twice`,
		},
		{
			name:      "error - two names that read one key file variable",
			providers: []Provider{fake("my-llm"), fake("my_llm")},
			env:       map[string]string{"MODEL_PROVIDERS": "my-llm,my_llm", "MODEL_PROVIDER_MY_LLM_KEY_FILE": key},
			wantErr:   "both read MODEL_PROVIDER_MY_LLM_KEY_FILE",
		},
		{
			name:      "error - a provider name no environment variable can hold",
			providers: []Provider{fake("my.llm")},
			env:       map[string]string{"MODEL_PROVIDERS": "my.llm"},
			wantErr:   "a name holds only",
		},
		{
			name:      "error - a provider listed twice",
			providers: []Provider{fake("anthropic")},
			env:       map[string]string{"MODEL_PROVIDERS": "anthropic,anthropic", "MODEL_PROVIDER_ANTHROPIC_KEY_FILE": key},
			wantErr:   `lists "anthropic" twice`,
		},
		{
			name:      "error - a list of only commas",
			providers: []Provider{fake("anthropic")},
			env:       map[string]string{"MODEL_PROVIDERS": ","},
			wantErr:   "MODEL_PROVIDERS lists no provider",
		},
		{
			name:      "error - no key file",
			providers: []Provider{fake("anthropic")},
			env:       map[string]string{"MODEL_PROVIDERS": "anthropic"},
			wantErr:   "MODEL_PROVIDER_ANTHROPIC_KEY_FILE is required",
		},
		{
			name:      "error - a key file that is missing",
			providers: []Provider{fake("anthropic")},
			env:       map[string]string{"MODEL_PROVIDERS": "anthropic", "MODEL_PROVIDER_ANTHROPIC_KEY_FILE": filepath.Join(dir, "missing")},
			wantErr:   "no such file",
		},
		{
			name:      "error - a key file that is empty",
			providers: []Provider{fake("anthropic")},
			env:       map[string]string{"MODEL_PROVIDERS": "anthropic", "MODEL_PROVIDER_ANTHROPIC_KEY_FILE": empty},
			wantErr:   "is empty",
		},
		{
			name:      "success - each listed provider has its key file, an unlisted one none, a trailing comma ignored",
			providers: []Provider{fake("anthropic"), fake("my-llm"), fake("unlisted")},
			env:       map[string]string{"MODEL_PROVIDERS": "anthropic, my-llm,", "MODEL_PROVIDER_ANTHROPIC_KEY_FILE": key, "MODEL_PROVIDER_MY_LLM_KEY_FILE": key},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewProviders(ProvidersIn{Providers: tt.providers, Config: configtest.New(t, tt.env)})
			if tt.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("got error %v, want one holding %q", err, tt.wantErr)
			}
		})
	}
}

func TestProviders_CallModel(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("k1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := configtest.New(t, map[string]string{"MODEL_PROVIDERS": "anthropic,scripted", "MODEL_PROVIDER_ANTHROPIC_KEY_FILE": keyFile, "MODEL_PROVIDER_SCRIPTED_KEY_FILE": keyFile})
	p, err := NewProviders(ProvidersIn{Providers: []Provider{fake("anthropic"), fake("scripted")}, Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		provider  string
		key       string // written to the key file before the call; "" removes it
		want      string
		wantErr   string
		wantRetry bool
	}{
		{name: "success - a call goes to the provider it names", provider: "scripted", key: "k1", want: "scripted:k1"},
		{name: "success - a rotated key takes effect at the next call", provider: "scripted", key: "k2", want: "scripted:k2"},
		{name: "success - a provider recorded empty is anthropic", provider: "", key: "k2", want: "anthropic:k2"},
		{name: "error - a provider not served fails at once", provider: "other", key: "k2", wantErr: "ProviderNotServed"},
		{name: "error - a key file gone at the call retries", provider: "scripted", wantErr: "KeyUnreadable", wantRetry: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.key == "" {
				if err := os.Remove(keyFile); err != nil && !errors.Is(err, fs.ErrNotExist) {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(keyFile, []byte(tt.key+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			out, err := p.CallModel(t.Context(), &agentv1.CallModelInput{Provider: tt.provider, Model: "m"})
			if tt.wantErr != "" {
				var appErr *temporal.ApplicationError
				if !errors.As(err, &appErr) || appErr.Type() != tt.wantErr || appErr.NonRetryable() == tt.wantRetry {
					t.Fatalf("got error %v, want one of type %s, retryable %t", err, tt.wantErr, tt.wantRetry)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := out.GetReply().GetContent(); got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestImageLimits(t *testing.T) {
	standard := &sandboxv1.ImageLimits{LongEdge: 1568, VisualTokens: 1568}
	high := &sandboxv1.ImageLimits{LongEdge: 2576, VisualTokens: 4784}
	tests := []struct {
		name            string
		provider, model string
		want            *sandboxv1.ImageLimits
	}{
		{name: "success - a model before the high-resolution tier", provider: "anthropic", model: "claude-sonnet-4-6", want: standard},
		{name: "success - a dated snapshot before it", model: "claude-haiku-4-5-20251001", want: standard},
		{name: "success - another provider's model of the same name", provider: "other", model: "claude-sonnet-5-5", want: standard},
		{name: "success - a model on the high-resolution tier", provider: "anthropic", model: "claude-opus-4-7", want: high},
		{name: "success - an empty provider is anthropic", model: "claude-sonnet-5-5", want: high},
		{name: "success - a dated snapshot on it", model: "claude-sonnet-5-5-20261015", want: high},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := imageLimits(tt.provider, tt.model); !proto.Equal(got, tt.want) {
				t.Errorf("imageLimits(%q, %q) = %v, want %v", tt.provider, tt.model, got, tt.want)
			}
		})
	}
}

// gate holds each call until released, counting those in flight.
type gate struct {
	fake
	inflight, peak atomic.Int32
	release        chan struct{}
}

func (g *gate) CallModel(ctx context.Context, key string, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	n := g.inflight.Add(1)
	defer g.inflight.Add(-1)
	for {
		p := g.peak.Load()
		if n <= p || g.peak.CompareAndSwap(p, n) {
			break
		}
	}
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return g.fake.CallModel(ctx, key, in)
}

func TestProviders_Concurrency(t *testing.T) {
	keyFile := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(keyFile, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	newProviders := func(t *testing.T, g *gate, limit string) agentv1.AgentsActivities {
		env := map[string]string{"MODEL_PROVIDERS": "gated", "MODEL_PROVIDER_GATED_KEY_FILE": keyFile}
		if limit != "" {
			env["MODEL_PROVIDER_GATED_CONCURRENCY"] = limit
		}
		p, err := NewProviders(ProvidersIn{Providers: []Provider{g}, Config: configtest.New(t, env)})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	in := &agentv1.CallModelInput{Provider: "gated", Model: "m"}

	t.Run("success - more calls than slots, the cap holds and every call completes", func(t *testing.T) {
		const slots, calls = 2, 7
		g := &gate{fake: "gated", release: make(chan struct{})}
		p := newProviders(t, g, "2")
		var wg sync.WaitGroup
		errs := make(chan error, calls)
		for range calls {
			wg.Go(func() {
				_, err := p.CallModel(t.Context(), in)
				errs <- err
			})
		}
		for g.inflight.Load() < slots {
			runtime.Gosched()
		}
		time.Sleep(20 * time.Millisecond) // a call past the cap would have entered by now
		if got := g.inflight.Load(); got != slots {
			t.Errorf("%d calls in flight while held, want %d", got, slots)
		}
		close(g.release)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Errorf("a call failed: %v", err)
			}
		}
		if got := g.peak.Load(); got > slots {
			t.Errorf("peak %d calls in flight, want at most %d", got, slots)
		}
	})

	t.Run("success - unset is no cap", func(t *testing.T) {
		const calls = 5
		g := &gate{fake: "gated", release: make(chan struct{})}
		p := newProviders(t, g, "")
		var wg sync.WaitGroup
		for range calls {
			wg.Go(func() { _, _ = p.CallModel(t.Context(), in) }) //nolint:errcheck // only the count in flight matters
		}
		for g.inflight.Load() < calls {
			runtime.Gosched()
		}
		close(g.release)
		wg.Wait()
	})

	t.Run("error - a wait past the call's window fails as the context's error", func(t *testing.T) {
		g := &gate{fake: "gated", release: make(chan struct{})}
		p := newProviders(t, g, "1")
		held := make(chan struct{})
		go func() {
			close(held)
			_, _ = p.CallModel(t.Context(), in) //nolint:errcheck // holds the only slot
		}()
		<-held
		for g.inflight.Load() < 1 {
			runtime.Gosched()
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		if _, err := p.CallModel(ctx, in); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got error %v, want the context's deadline", err)
		}
		close(g.release)
	})

	for _, limit := range []string{"0", "-1", "many"} {
		t.Run("error - "+limit+" is not a positive integer", func(t *testing.T) {
			_, err := NewProviders(ProvidersIn{Providers: []Provider{fake("gated")}, Config: configtest.New(t, map[string]string{
				"MODEL_PROVIDERS": "gated", "MODEL_PROVIDER_GATED_KEY_FILE": keyFile, "MODEL_PROVIDER_GATED_CONCURRENCY": limit,
			})})
			if err == nil || !strings.Contains(err.Error(), "MODEL_PROVIDER_GATED_CONCURRENCY") {
				t.Errorf("got error %v, want one naming MODEL_PROVIDER_GATED_CONCURRENCY", err)
			}
		})
	}
}
