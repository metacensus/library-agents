package sandbox

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"go.temporal.io/sdk/temporal"

	execd "github.com/metacensus/library-agents/lib/execd/v1"
)

// newExecd's socket path is short enough for macOS, which t.TempDir's is not.
func newExecd(t *testing.T) *Activities {
	t.Helper()
	dir, err := os.MkdirTemp("", "execd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	address := "unix:" + filepath.Join(dir, "sock")
	ln, err := execd.Listen(address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() { _ = execd.Serve(ln, uint32(os.Getuid()), slog.New(slog.DiscardHandler)) }() //nolint:errcheck // Serve returns once the cleanup closes its listener
	return &Activities{address: address}
}

func assertFailsUnretried(t *testing.T, err error, wantType string) {
	t.Helper()
	var appErr *temporal.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type() != wantType || !appErr.NonRetryable() {
		t.Fatalf("want a non-retryable %q, got %v", wantType, err)
	}
}
