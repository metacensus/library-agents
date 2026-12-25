package operant

import (
	"go.uber.org/fx"

	agent "github.com/metacensus/library-agents/lib/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	"github.com/metacensus/library-agents/lib/transcript/v1/s3store"
	"github.com/metacensus/library-agents/lib/workers/config"
)

// Module is the operant worker: CallModel, on queue operant (twf/deploy),
// beside the Operants its application registers, over the transcripts in the
// bucket TRANSCRIPT_ENDPOINT and TRANSCRIPT_BUCKET name. anthropic is built
// in; an application adds a provider with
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

func newTranscript(c *config.TranscriptConfig) (*transcript.Transcript, error) {
	store, err := s3store.New(s3store.Config{Endpoint: c.Endpoint, Bucket: c.Bucket, Region: c.Region})
	if err != nil {
		return nil, err
	}
	return transcript.New(store), nil
}
