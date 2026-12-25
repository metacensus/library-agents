package operant

import (
	"context"
	"fmt"

	"go.uber.org/fx"

	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	"github.com/metacensus/library-agents/lib/transcript/v1/s3store"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// Module is the operant worker: CallModel, on queue operant (twf/deploy),
// beside the Operants its application registers, over their transcripts.
// anthropic is built in; an application adds a provider with
//
//	fx.Provide(fx.Annotate(newProvider, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`)))
var Module = fx.Module("operant-worker",
	fx.Provide(
		fx.Annotate(agent.NewAnthropic, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`)),
		agent.NewProviders,
		config.TranscriptFromEnv,
		newTranscript,
	),
	fx.Invoke(agent.RegisterActivities),
)

// probePrefix holds no keys: a transcript's keys begin with its workflow ID.
// Listing under it costs one empty page however many transcripts the bucket
// holds, so the start stays cheap as it grows.
const probePrefix = ".probe/"

// newTranscript checks once at start that the bucket can be listed with the
// worker's credential, so a bucket or credential the worker cannot use stops
// it there and never fails a model call after the provider has billed it.
func newTranscript(lc fx.Lifecycle, c *config.TranscriptConfig) (*transcript.Transcript, error) {
	store, err := s3store.New(s3store.Config{Endpoint: c.Endpoint, Bucket: c.Bucket, Region: c.Region})
	if err != nil {
		return nil, err
	}
	lc.Append(fx.StartHook(func(ctx context.Context) error {
		if _, err := store.List(ctx, probePrefix); err != nil {
			return fmt.Errorf("transcript store: %w", err)
		}
		return nil
	}))
	return transcript.New(store), nil
}
