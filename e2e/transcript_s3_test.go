//go:build integration

package e2e

import (
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/metacensus/library-agents/e2e/harness"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	"github.com/metacensus/library-agents/lib/transcript/v1/s3store"
	"github.com/metacensus/library-agents/lib/transcript/v1/transcripttest"
)

func TestS3Store_Conforms(t *testing.T) {
	t.Parallel()
	objects := harness.New(t).ObjectStore()
	var n atomic.Int32
	transcripttest.Run(t, func() transcript.Store {
		// Each store gets its own prefix, so the suite's cases do not meet.
		s, err := s3store.New(s3store.Config{
			Endpoint:        objects.Endpoint,
			Bucket:          "transcripts",
			AccessKeyID:     objects.AccessKeyID,
			SecretAccessKey: objects.SecretAccessKey,
		})
		require.NoError(t, err)
		return transcripttest.Prefixed(s, fmt.Sprintf("%s/%d/", t.Name(), n.Add(1)))
	})
}
