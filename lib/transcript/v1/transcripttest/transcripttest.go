// Package transcripttest holds the conformance suite every transcript.Store
// passes.
package transcripttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

func msgs(texts ...string) []*pb.Message {
	var out []*pb.Message
	for _, s := range texts {
		out = append(out, &pb.Message{Role: "user", Content: s})
	}
	return out
}

func contents(ms []*pb.Message) []string {
	var out []string
	for _, m := range ms {
		out = append(out, m.Content)
	}
	return out
}

// Run runs the suite over a fresh store from each call of newStore.
func Run(t *testing.T, newStore func() transcript.Store) {
	ctx := context.Background()

	t.Run("put get list", func(t *testing.T) {
		s := newStore()
		_, err := s.Get(ctx, "a/b")
		require.True(t, errors.Is(err, transcript.ErrNotFound))
		for _, k := range []string{"a/2", "a/1", "ab/1", "b/1"} {
			require.NoError(t, s.Put(ctx, k, []byte(k)))
		}
		got, err := s.Get(ctx, "a/1")
		require.NoError(t, err)
		require.Equal(t, "a/1", string(got))
		keys, err := s.List(ctx, "a/")
		require.NoError(t, err)
		require.Equal(t, []string{"a/1", "a/2"}, keys)
	})

	t.Run("put keeps the first bytes", func(t *testing.T) {
		s := newStore()
		require.NoError(t, s.Put(ctx, "k", []byte("one")))
		require.NoError(t, s.Put(ctx, "k", []byte("two")))
		got, err := s.Get(ctx, "k")
		require.NoError(t, err)
		require.Equal(t, "one", string(got))
	})

	t.Run("appends read back as prefixes", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		first := transcript.FirstRef("wf/1", "run")
		empty, err := tr.Read(ctx, first)
		require.NoError(t, err)
		require.Empty(t, empty)

		r1, err := tr.Append(ctx, first, msgs("a", "b"))
		require.NoError(t, err)
		r2, err := tr.Append(ctx, r1, msgs("c"))
		require.NoError(t, err)
		require.EqualValues(t, 3, r2.Length)

		got, err := transcript.New(s).Read(ctx, r2)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b", "c"}, contents(got))
		got, err = transcript.New(s).Read(ctx, r1)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, contents(got))
	})

	t.Run("a retry with another reply is an orphan", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		r0, err := tr.Append(ctx, transcript.FirstRef("wf", "run"), msgs("a"))
		require.NoError(t, err)
		_, err = tr.Append(ctx, r0, msgs("reply one"))
		require.NoError(t, err)
		r2, err := tr.Append(ctx, r0, msgs("reply two"))
		require.NoError(t, err)
		r3, err := tr.Append(ctx, r2, msgs("next"))
		require.NoError(t, err)

		got, err := transcript.New(s).Read(ctx, r3)
		require.NoError(t, err)
		require.Equal(t, []string{"a", "reply two", "next"}, contents(got))
	})

	t.Run("the same call twice is one page", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		first := transcript.FirstRef("wf", "run")
		a, err := tr.Append(ctx, first, msgs("a"))
		require.NoError(t, err)
		b, err := tr.Append(ctx, first, msgs("a"))
		require.NoError(t, err)
		require.Equal(t, a.Head, b.Head)
		keys, err := s.List(ctx, first.Id+"/")
		require.NoError(t, err)
		require.Len(t, keys, 1)
	})

	t.Run("a reused workflow id is another transcript", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		old, err := tr.Append(ctx, transcript.FirstRef("wf", "run1"), msgs("old"))
		require.NoError(t, err)
		fresh, err := tr.Append(ctx, transcript.FirstRef("wf", "run2"), msgs("new"))
		require.NoError(t, err)
		got, err := transcript.New(s).Read(ctx, fresh)
		require.NoError(t, err)
		require.Equal(t, []string{"new"}, contents(got))
		got, err = transcript.New(s).Read(ctx, old)
		require.NoError(t, err)
		require.Equal(t, []string{"old"}, contents(got))
	})

	t.Run("a tampered page is an error", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		r1, err := tr.Append(ctx, transcript.FirstRef("wf", "run"), msgs("a"))
		require.NoError(t, err)
		real, err := s.Get(ctx, r1.Id+"/0-"+r1.Head)
		require.NoError(t, err)

		// A page whose bytes are not the ones its key names.
		forged := &pb.TranscriptRef{Id: r1.Id, Length: 1, Head: "0000000000000000000000000000000000000000000000000000000000000000"}
		require.NoError(t, s.Put(ctx, r1.Id+"/0-"+forged.Head, real))
		_, err = transcript.New(s).Read(ctx, forged)
		require.ErrorIs(t, err, transcript.ErrTampered)
	})

	t.Run("a missing page is an error", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		r1, err := tr.Append(ctx, transcript.FirstRef("wf", "run"), msgs("a"))
		require.NoError(t, err)
		ref := &pb.TranscriptRef{Id: r1.Id, Length: 1, Head: "ffff"}
		_, err = transcript.New(s).Read(ctx, ref)
		require.ErrorIs(t, err, transcript.ErrMissing)
	})

	t.Run("a wrong length is an error", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		r1, err := tr.Append(ctx, transcript.FirstRef("wf", "run"), msgs("a", "b"))
		require.NoError(t, err)
		for _, n := range []uint32{0, 1, 3} {
			_, err = transcript.New(s).Read(ctx, &pb.TranscriptRef{Id: r1.Id, Length: n, Head: r1.Head})
			require.ErrorIs(t, err, transcript.ErrLength, "length %d", n)
		}
		_, err = transcript.New(s).Read(ctx, &pb.TranscriptRef{Id: r1.Id, Length: 2})
		require.ErrorIs(t, err, transcript.ErrLength)
	})

	t.Run("a tampered middle page is an error", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		r1, err := tr.Append(ctx, transcript.FirstRef("wf", "run"), msgs("a"))
		require.NoError(t, err)
		r2, err := tr.Append(ctx, r1, msgs("b"))
		require.NoError(t, err)
		// A third page after a middle page whose bytes are not the ones its key names.
		fake := "1111111111111111111111111111111111111111111111111111111111111111"
		r3, err := tr.Append(ctx, &pb.TranscriptRef{Id: r2.Id, Length: 2, Head: fake}, msgs("c"))
		require.NoError(t, err)
		real, err := s.Get(ctx, r2.Id+"/1-"+r2.Head)
		require.NoError(t, err)
		require.NoError(t, s.Put(ctx, r2.Id+"/1-"+fake, real))

		_, err = transcript.New(s).Read(ctx, r3)
		require.ErrorIs(t, err, transcript.ErrTampered)
	})

	t.Run("an empty ref id is refused", func(t *testing.T) {
		_, err := transcript.New(newStore()).Append(ctx, &pb.TranscriptRef{}, msgs("a"))
		require.Error(t, err)
	})

	t.Run("a workflow id with a slash is one segment", func(t *testing.T) {
		s := newStore()
		tr := transcript.New(s)
		parent := transcript.FirstRef("op", "run")
		child := transcript.FirstRef("op/review/x/done", "run")
		_, err := tr.Append(ctx, parent, msgs("p"))
		require.NoError(t, err)
		_, err = tr.Append(ctx, child, msgs("c"))
		require.NoError(t, err)
		keys, err := s.List(ctx, parent.Id+"/")
		require.NoError(t, err)
		require.Len(t, keys, 1)
		require.NotContains(t, child.Id[:len(child.Id)-len("/run")], "/")
	})
}

type prefixed struct {
	transcript.Store
	prefix string
}

// Prefixed is a view of s that keeps every key under prefix, so cases that
// share one bucket do not meet.
func Prefixed(s transcript.Store, prefix string) transcript.Store {
	return prefixed{Store: s, prefix: prefix}
}

func (p prefixed) Put(ctx context.Context, key string, data []byte) error {
	return p.Store.Put(ctx, p.prefix+key, data)
}

func (p prefixed) Get(ctx context.Context, key string) ([]byte, error) {
	return p.Store.Get(ctx, p.prefix+key)
}

func (p prefixed) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := p.Store.List(ctx, p.prefix+prefix)
	for i, k := range keys {
		keys[i] = strings.TrimPrefix(k, p.prefix)
	}
	return keys, err
}
