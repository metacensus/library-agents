//go:build integration

package e2e

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/metacensus/library-agents/e2e/harness"
	pb "github.com/metacensus/library-agents/gen/agent/v1"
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

// coldReadBudget is the 5 s a cold Read of coldReadMessages must stay under.
const (
	coldReadBudget   = 5 * time.Second
	coldReadMessages = 1000
)

// A Read with an empty cache, as a worker's first after a restart or a viewer's
// every one, lists and fetches every page of a 1,000-message transcript from
// the harness's object store, a call's two messages of about 1 KiB each to a
// page. It must finish within coldReadBudget; the time is logged. Its pages are
// removed when it ends. Run against
// a local object-store container of the harness's image, three runs took 72 ms,
// 121 ms and 388 ms, about 0.1 s against the 5 s.
func TestS3Store_ColdRead(t *testing.T) {
	t.Parallel()
	objects := harness.New(t).ObjectStore()
	store, err := s3store.New(s3store.Config{
		Endpoint:        objects.Endpoint,
		Bucket:          "transcripts",
		AccessKeyID:     objects.AccessKeyID,
		SecretAccessKey: objects.SecretAccessKey,
	})
	require.NoError(t, err)
	ctx := context.Background()
	ref := transcript.FirstRef(t.Name(), "run-1")
	// The pages stay in the shared bucket, so the test removes every one it
	// wrote and a rerun starts from an empty prefix.
	prefix := ref.GetId() + "/"
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := objects.MC(ctx, "rm", "--recursive", "--force", "local/transcripts/"+prefix)
		require.NoError(t, err)
	})
	writer := transcript.New(store)
	body := strings.Repeat("x", 1<<10)
	for i := 0; i < coldReadMessages; i += 2 {
		ref, err = writer.Append(ctx, ref, []*pb.Message{
			{Role: "assistant", Content: fmt.Sprintf("%d %s", i, body)},
			{Role: "user", Content: fmt.Sprintf("%d %s", i+1, body)},
		})
		require.NoError(t, err)
	}
	require.EqualValues(t, coldReadMessages, ref.GetLength())

	began := time.Now()
	got, err := transcript.ReadAll(ctx, store, ref)
	took := time.Since(began)
	require.NoError(t, err)
	require.Len(t, got, coldReadMessages)
	t.Logf("a cold read of %d messages in %d pages took %v", coldReadMessages, coldReadMessages/2, took)
	require.Less(t, took, coldReadBudget)
}
