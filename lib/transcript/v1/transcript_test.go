package transcript_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	"github.com/metacensus/library-agents/lib/transcript/v1/transcripttest"
)

func TestMemory(t *testing.T) {
	transcripttest.Run(t, func() transcript.Store { return transcript.NewMemory() })
}

type counting struct {
	transcript.Store
	calls atomic.Int32
}

func (c *counting) Get(ctx context.Context, k string) ([]byte, error) {
	c.calls.Add(1)
	return c.Store.Get(ctx, k)
}

func (c *counting) List(ctx context.Context, p string) ([]string, error) {
	c.calls.Add(1)
	return c.Store.List(ctx, p)
}

func TestWarmReadFetchesNothing(t *testing.T) {
	ctx := context.Background()
	mem := transcript.NewMemory()
	writer := transcript.New(mem)
	r1, err := writer.Append(ctx, transcript.FirstRef("wf", "run"), []*pb.Message{{Content: "a"}})
	require.NoError(t, err)
	r2, err := writer.Append(ctx, r1, []*pb.Message{{Content: "b"}})
	require.NoError(t, err)

	c := &counting{Store: mem}
	tr := transcript.New(c)
	_, err = tr.Read(ctx, r2)
	require.NoError(t, err)
	require.NotZero(t, c.calls.Load())

	c.calls.Store(0)
	got, err := tr.Read(ctx, r2)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.Zero(t, c.calls.Load())

	// A longer ref fetches only its new page.
	r3, err := writer.Append(ctx, r2, []*pb.Message{{Content: "c"}})
	require.NoError(t, err)
	got, err = tr.Read(ctx, r3)
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.EqualValues(t, 2, c.calls.Load())
}
