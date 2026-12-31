package transcript_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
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

func TestCacheIsBounded(t *testing.T) {
	ctx := context.Background()
	mem := transcript.NewMemory()
	ref := transcript.FirstRef("wf", "run")
	var err error
	for i := range 4 {
		ref, err = transcript.New(mem).Append(ctx, ref, []*pb.Message{{Content: strings.Repeat(fmt.Sprint(i), 1000)}})
		require.NoError(t, err)
	}
	c := &counting{Store: mem}
	// Room for about two of the four pages.
	tr := transcript.New(c, transcript.CacheBytes(2500))
	got, err := tr.Read(ctx, ref)
	require.NoError(t, err)
	require.Len(t, got, 4)

	// A cache too small for the whole chain fetches again, and still reads it whole.
	c.calls.Store(0)
	got, err = tr.Read(ctx, ref)
	require.NoError(t, err)
	require.Len(t, got, 4)
	require.NotZero(t, c.calls.Load())

	// A page larger than the bound is read, and never cached.
	small := transcript.New(c, transcript.CacheBytes(10))
	for range 2 {
		c.calls.Store(0)
		got, err = small.Read(ctx, ref)
		require.NoError(t, err)
		require.Len(t, got, 4)
		require.EqualValues(t, 5, c.calls.Load(), "one listing and four gets")
	}
}

func TestReadFetchesOnlyThePrefix(t *testing.T) {
	ctx := context.Background()
	mem := transcript.NewMemory()
	writer := transcript.New(mem)
	r1, err := writer.Append(ctx, transcript.FirstRef("wf", "run"), []*pb.Message{{Content: "a"}})
	require.NoError(t, err)
	_, err = writer.Append(ctx, r1, []*pb.Message{{Content: "b"}})
	require.NoError(t, err)

	c := &counting{Store: mem}
	got, err := transcript.New(c).Read(ctx, r1)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.EqualValues(t, 2, c.calls.Load(), "one listing and one get")
}

// cancelling cancels its context at the first Get.
type cancelling struct {
	transcript.Store
	cancel context.CancelFunc
	gets   atomic.Int32
}

func (c *cancelling) Get(ctx context.Context, k string) ([]byte, error) {
	c.gets.Add(1)
	c.cancel()
	return c.Store.Get(ctx, k)
}

func TestReadStopsFetchingOnceCancelled(t *testing.T) {
	mem := transcript.NewMemory()
	ref := transcript.FirstRef("wf", "run")
	var err error
	for i := range 4 * 8 {
		ref, err = transcript.New(mem).Append(context.Background(), ref, []*pb.Message{{Content: fmt.Sprint(i)}})
		require.NoError(t, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &cancelling{Store: mem, cancel: cancel}
	_, err = transcript.New(c).Read(ctx, ref)
	require.ErrorIs(t, err, context.Canceled)
	require.LessOrEqual(t, c.gets.Load(), int32(8), "no fetch starts after the cancel")
}

// readOnly shows only a store's Get and List, which is all ReadAll takes.
type readOnly struct{ s transcript.ReadStore }

func (r readOnly) Get(ctx context.Context, k string) ([]byte, error) { return r.s.Get(ctx, k) }
func (r readOnly) List(ctx context.Context, p string) ([]string, error) {
	return r.s.List(ctx, p)
}

func TestReadAll(t *testing.T) {
	ctx := context.Background()
	memory := transcript.NewMemory()
	writer := transcript.New(memory)
	store := readOnly{memory}
	ref := transcript.FirstRef("run-1", "first")
	first := []*pb.Message{{Role: "user", Content: "one"}}
	second := []*pb.Message{{Role: "assistant", Content: "two"}, {Role: "user", Content: "three"}}
	var err error
	if ref, err = writer.Append(ctx, ref, first); err != nil {
		t.Fatal(err)
	}
	mid := ref
	if ref, err = writer.Append(ctx, ref, second); err != nil {
		t.Fatal(err)
	}

	for name, tt := range map[string]struct {
		ref  *pb.TranscriptRef
		want []string
	}{
		"success - the whole conversation, in order":  {ref, []string{"one", "two", "three"}},
		"success - an earlier ref reads its prefix":   {mid, []string{"one"}},
		"success - an empty transcript reads nothing": {transcript.FirstRef("run-1", "first"), nil},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := transcript.ReadAll(ctx, store, tt.ref)
			if err != nil {
				t.Fatal(err)
			}
			var texts []string
			for _, m := range got {
				texts = append(texts, m.GetContent())
			}
			if strings.Join(texts, ",") != strings.Join(tt.want, ",") {
				t.Errorf("read %q, want %q", texts, tt.want)
			}
		})
	}

	t.Run("error - a page the store lacks", func(t *testing.T) {
		_, err := transcript.ReadAll(ctx, readOnly{transcript.NewMemory()}, ref)
		if !errors.Is(err, transcript.ErrMissing) {
			t.Errorf("got %v, want ErrMissing", err)
		}
	})
}
