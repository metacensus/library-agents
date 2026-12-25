package transcript_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
	"github.com/metacensus/library-agents/lib/transcript/v1/transcripttest"
)

var _ transcript.Store = (*transcript.Memory)(nil)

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

func TestCacheHoldsItsOwnMessages(t *testing.T) {
	ctx := context.Background()
	tr := transcript.New(transcript.NewMemory())
	in := []*pb.Message{{Content: "a"}}
	ref, err := tr.Append(ctx, transcript.FirstRef("wf", "run"), in)
	require.NoError(t, err)
	in[0].Content = "changed after append"

	got, err := tr.Read(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, "a", got[0].Content)
	got[0].Content = "changed after read"

	got, err = tr.Read(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, "a", got[0].Content)
}

func TestConcurrentReads(t *testing.T) {
	ctx := context.Background()
	mem := transcript.NewMemory()
	ref, err := transcript.New(mem).Append(ctx, transcript.FirstRef("wf", "run"), []*pb.Message{{Content: "a"}})
	require.NoError(t, err)
	tr := transcript.New(mem)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := tr.Read(ctx, ref)
			if err == nil {
				got[0].Content = "mine"
			}
		}()
	}
	wg.Wait()
	got, err := tr.Read(ctx, ref)
	require.NoError(t, err)
	require.Equal(t, "a", got[0].Content)
}

func TestCacheIsPerTranscript(t *testing.T) {
	ctx := context.Background()
	mem := transcript.NewMemory()
	tr := transcript.New(mem)
	a, err := tr.Append(ctx, transcript.FirstRef("wf", "runA"), []*pb.Message{{Content: "same"}})
	require.NoError(t, err)
	b := &pb.TranscriptRef{Id: transcript.FirstRef("wf", "runB").Id, Length: a.Length, Head: a.Head}

	_, err = tr.Read(ctx, a)
	require.NoError(t, err)
	_, err = tr.Read(ctx, b)
	require.ErrorIs(t, err, transcript.ErrMissing)
}

// barrier holds every Get until n are in flight, so a Read that fetches one
// page at a time never gets past the first.
type barrier struct {
	transcript.Store
	n       int32
	arrived atomic.Int32
	all     chan struct{}
	once    sync.Once
}

func (b *barrier) Get(ctx context.Context, k string) ([]byte, error) {
	if b.arrived.Add(1) >= b.n {
		b.once.Do(func() { close(b.all) })
	}
	select {
	case <-b.all:
	case <-time.After(5 * time.Second):
		return nil, errors.New("the pages were fetched one at a time")
	}
	return b.Store.Get(ctx, k)
}

func TestReadFetchesPagesInParallel(t *testing.T) {
	ctx := context.Background()
	mem := transcript.NewMemory()
	tr := transcript.New(mem)
	ref := transcript.FirstRef("wf", "run")
	var err error
	for i := range 4 {
		ref, err = tr.Append(ctx, ref, []*pb.Message{{Content: fmt.Sprint(i)}})
		require.NoError(t, err)
	}
	b := &barrier{Store: mem, n: 4, all: make(chan struct{})}
	got, err := transcript.New(b).Read(ctx, ref)
	require.NoError(t, err)
	require.Len(t, got, 4)
	require.Equal(t, "0", got[0].Content)
	require.Equal(t, "3", got[3].Content)
}
