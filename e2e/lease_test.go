//go:build integration

package e2e

import (
	"context"
	"slices"
	"testing"

	enumspb "go.temporal.io/api/enums/v1"

	"github.com/metacensus/library-agents/e2e/harness"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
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

// first swaps its lease's mode as an Operant does: a release, then a request
// in the other mode.
func TestLease_SwapsWriteForReadBesideAnotherReader(t *testing.T) {
	t.Parallel()
	s := harness.New(t)
	first, second := grantee{s.Holder("first"), s, t, "first", 0}, grantee{s.Holder("second"), s, t, "second", 0}
	first.Request()
	id := first.SandboxID()
	first.Lease(id, sandboxv1.Mode_MODE_WRITE)
	if mode := first.granted(); mode != sandboxv1.Mode_MODE_WRITE {
		t.Fatalf("first is granted %v, want MODE_WRITE", mode)
	}

	first.swap(id, sandboxv1.Mode_MODE_READ)
	second.Lease(id, sandboxv1.Mode_MODE_READ)
	if mode := second.granted(); mode != sandboxv1.Mode_MODE_READ {
		t.Fatalf("second is granted %v beside first's read, want MODE_READ", mode)
	}
	first.Release(id)
	first.Lease(id, sandboxv1.Mode_MODE_WRITE)
	second.Release(id)
	first.ask(id, sandboxv1.Mode_MODE_WRITE)
	end := s.Holder("end")
	end.Release(id)
	events := s.Await(id, "release end")

	// first's last grant, its write, is the sandbox's last grant to it.
	written, released := -1, slices.Index(events, "release second")
	for i, e := range events {
		if e == "grant first" {
			written = i
		}
	}
	if released < 0 || written < released {
		t.Errorf("first's write is granted before second releases its read: %q", events)
	}
}

// grantee is a holder that reads its own grants.
type grantee struct {
	harness.Holder
	s      *harness.Scenario
	t      *testing.T
	name   string
	grants int
}

// granted waits for the holder's next grant, and returns its mode.
func (g *grantee) granted() sandboxv1.Mode {
	g.t.Helper()
	ctx, cancel := context.WithTimeout(g.t.Context(), harness.WaitLimit)
	defer cancel()
	history := g.s.Temporal().GetWorkflowHistory(ctx, g.t.Name()+"/"+g.name, "", true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	seen := 0
	for history.HasNext() {
		e, err := history.Next()
		if err != nil {
			g.t.Fatalf("awaiting %s's grant %d: %v", g.name, g.grants+1, err)
		}
		a := e.GetWorkflowExecutionSignaledEventAttributes()
		if a.GetSignalName() != sandboxv1.SandboxLeaseGrantSignalName {
			continue
		}
		if seen++; seen > g.grants {
			g.grants = seen
			var in sandboxv1.SandboxLeaseGrantInput
			if err := codec.Converter().FromPayloads(a.GetInput(), &in); err != nil {
				g.t.Fatal(err)
			}
			return in.GetLease().GetMode()
		}
	}
	g.t.Fatalf("%s closed without grant %d", g.name, g.grants+1)
	return sandboxv1.Mode_MODE_UNSPECIFIED
}

// swap releases the holder's lease, then asks for mode, as an Operant's swap does.
func (g *grantee) swap(sandboxID string, mode sandboxv1.Mode) {
	g.t.Helper()
	g.Release(sandboxID)
	g.Lease(sandboxID, mode)
	g.ask(sandboxID, mode)
}

// ask waits for a grant in mode, asking again where a grant renews the mode
// held: the sandbox read the request before the release sent ahead of it.
func (g *grantee) ask(sandboxID string, mode sandboxv1.Mode) {
	g.t.Helper()
	for g.granted() != mode {
		g.Lease(sandboxID, mode)
	}
}
