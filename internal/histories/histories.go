// Package histories holds what the replay tests share: reading a recorded history
// and holding it to the SDK its directory names.
package histories

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/sdk/worker"

	"github.com/metacensus/library-agents/lib/codec/v1"
)

// Replayer is a replayer reading through the converter every client and worker installs.
func Replayer(t *testing.T) worker.WorkflowReplayer {
	t.Helper()
	replayer, err := worker.NewWorkflowReplayerWithOptions(worker.WorkflowReplayerOptions{DataConverter: codec.Converter()})
	if err != nil {
		t.Fatal(err)
	}
	return replayer
}

// Files are the files of every testdata/replay-<version> directory under dir.
func Files(t *testing.T, dir string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "testdata/replay-*/*/*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatalf("no recorded histories under %s/testdata/replay-*", dir)
	}
	return files
}

// Read returns the history a file holds, and fails unless the SDK that
// recorded it, by the first workflow task that names one, starts with the
// version its directory, replay-<version>, names.
func Read(t *testing.T, file string) *historypb.History {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var h historypb.History
	if err := (temporalproto.CustomJSONUnmarshalOptions{}).Unmarshal(data, &h); err != nil {
		t.Fatal(err)
	}
	want := strings.TrimPrefix(filepath.Base(filepath.Dir(filepath.Dir(file))), "replay-")
	got := ""
	for _, e := range h.GetEvents() {
		if got = e.GetWorkflowTaskCompletedEventAttributes().GetSdkMetadata().GetSdkVersion(); got != "" {
			break
		}
	}
	if !strings.HasPrefix(got, want) {
		t.Fatalf("%s was recorded under SDK %q, not %s", file, got, want)
	}
	return &h
}
