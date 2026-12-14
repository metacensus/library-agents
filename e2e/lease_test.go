//go:build integration

package e2e

import (
	"slices"
	"testing"

	"github.com/metacensus/library-agents/e2e/harness"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func TestLease_QueuesAWriterBehindReaders(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	first, reader1, reader2, writer := s.Holder("first"), s.Holder("reader-1"), s.Holder("reader-2"), s.Holder("writer")
	first.Request()
	id := first.SandboxID()
	first.Lease(id, sandboxv1.Mode_MODE_WRITE)
	s.Await(id, "grant first")
	first.Release(id)
	s.Await(id, "release first")

	reader1.Lease(id, sandboxv1.Mode_MODE_READ)
	s.Await(id, "grant reader-1")
	reader2.Lease(id, sandboxv1.Mode_MODE_READ)
	s.Await(id, "grant reader-2")
	writer.Lease(id, sandboxv1.Mode_MODE_WRITE)
	s.Await(id, "request writer")
	reader1.Release(id)
	s.Await(id, "release reader-1")
	reader2.Release(id)
	s.Await(id, "grant writer")
	writer.Release(id)
	events := s.Await(id, "release writer")

	want := []string{
		"request first", "grant first", "release first",
		"request reader-1", "grant reader-1",
		"request reader-2", "grant reader-2",
		"request writer",
		"release reader-1", "release reader-2",
		"grant writer", "release writer",
	}
	if !slices.Equal(events, want) {
		t.Errorf("the writer is not granted once both readers release: got %q, want %q", events, want)
	}
}
