package sandbox

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// gnuTools skips where realpath is not GNU's, as on macOS: the scripts run
// on the sandbox image's GNU tools. In CI it fails instead, so the tests
// cannot pass by skipping.
func gnuTools(t *testing.T) {
	t.Helper()
	if exec.Command("realpath", "-ms", "--", "/").Run() == nil {
		return
	}
	const why = "the Filesystem scripts need GNU realpath, as the sandbox image has"
	if os.Getenv("CI") != "" {
		t.Fatal(why)
	}
	t.Skip(why)
}

// binary holds every byte value, NUL and invalid UTF-8 among them.
func binary(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}

func TestActivities_PutFile(t *testing.T) {
	gnuTools(t)
	tests := []struct {
		name string
		path string // relative to the working directory W
		data []byte
		// existing is a directory made at path first.
		existing    bool
		wantPath    string
		wantErrType string
		wantMessage string
	}{
		{name: "success - binary bytes land intact", path: "f.bin", data: binary(256), wantPath: "W/f.bin"},
		{name: "success - parents are made", path: "a/b/f.bin", data: []byte("x"), wantPath: "W/a/b/f.bin"},
		{name: "success - an empty file is written", path: "empty", data: nil, wantPath: "W/empty"},
		{name: "success - exactly MaxFileBytes lands intact", path: "max.bin", data: binary(handle.MaxFileBytes), wantPath: "W/max.bin"},
		{
			name:        "error - one byte over MaxFileBytes is refused, naming the file and its size",
			path:        "over.bin",
			data:        binary(handle.MaxFileBytes + 1),
			wantErrType: "CODE_OUT_OF_RANGE",
			wantMessage: fmt.Sprintf("over.bin is %d bytes, over the %d a file may move", handle.MaxFileBytes+1, handle.MaxFileBytes),
		},
		{
			name:        "error - a directory is refused",
			path:        "dir",
			existing:    true,
			wantErrType: "CODE_FAILED_PRECONDITION",
			wantMessage: "W/dir is a directory; list it",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			t.Chdir(dir)
			if tt.existing {
				if err := os.Mkdir(tt.path, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			r, err := transfer[pb.PutFileResult](t, a, pb.PutFileActivityName, &pb.PutFileInput{Path: tt.path, Data: tt.data})
			if tt.wantErrType != "" {
				assertRefused(t, unW(err, dir), tt.wantErrType, tt.wantMessage)
				if _, err := os.Stat(tt.path); !tt.existing && !errors.Is(err, os.ErrNotExist) {
					t.Errorf("refused, yet %s exists", tt.path)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Replace(r.GetPath(), dir, "W", 1); got != tt.wantPath {
				t.Errorf("path %q, want %q", got, tt.wantPath)
			}
			got, err := os.ReadFile(tt.path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, tt.data) {
				t.Errorf("wrote %d bytes, not the %d put", len(got), len(tt.data))
			}
		})
	}
}

func TestActivities_GetFile(t *testing.T) {
	gnuTools(t)
	tests := []struct {
		name string
		path string // relative to the working directory W
		// data is written at path first unless nil; dir makes path a directory.
		data        []byte
		dir         bool
		wantPath    string
		wantErrType string
		wantMessage string
	}{
		{name: "success - binary bytes come back intact", path: "f.bin", data: binary(256), wantPath: "W/f.bin"},
		{name: "success - an empty file is empty", path: "empty", data: []byte{}, wantPath: "W/empty"},
		{name: "success - a file over one read comes back whole", path: "sub/big.bin", data: binary(getChunk + 1), wantPath: "W/sub/big.bin"},
		{name: "success - exactly MaxFileBytes comes back intact", path: "max.bin", data: binary(handle.MaxFileBytes), wantPath: "W/max.bin"},
		{
			name:        "error - one byte over MaxFileBytes is refused, naming the file and its size",
			path:        "over.bin",
			data:        binary(handle.MaxFileBytes + 1),
			wantErrType: "CODE_OUT_OF_RANGE",
			wantMessage: fmt.Sprintf("W/over.bin is %d bytes, over the %d a file may move", handle.MaxFileBytes+1, handle.MaxFileBytes),
		},
		{name: "error - a missing file is not found", path: "nope", wantErrType: "CODE_NOT_FOUND", wantMessage: "W/nope does not exist; list or search for it"},
		{name: "error - a directory is refused", path: "sub", dir: true, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "W/sub is a directory; list it"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			t.Chdir(dir)
			if tt.data != nil {
				if err := os.WriteFile(tt.path, tt.data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			r, err := transfer[pb.GetFileResult](t, a, pb.GetFileActivityName, &pb.GetFileInput{Path: tt.path})
			if tt.wantErrType != "" {
				assertRefused(t, unW(err, dir), tt.wantErrType, tt.wantMessage)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Replace(r.GetPath(), dir, "W", 1); got != tt.wantPath {
				t.Errorf("path %q, want %q", got, tt.wantPath)
			}
			if !bytes.Equal(r.GetData(), tt.data) {
				t.Errorf("got %d bytes, not the %d written", len(r.GetData()), len(tt.data))
			}
		})
	}
}

// TestHandle_PutGet runs the handle against the sidecar's activities and a
// real execd, at the size cap's boundary.
func TestHandle_PutGet(t *testing.T) {
	gnuTools(t)
	sandbox := &pb.Handle{SandboxId: "sb-1", TaskQueue: "sandbox-sb-1"}
	tests := []struct {
		name string
		size int
		// onDisk writes the file directly, so only Get meets its size.
		onDisk      bool
		wantErrType string
	}{
		{name: "success - exactly MaxFileBytes round-trips intact", size: handle.MaxFileBytes},
		{name: "error - one byte over fails Put, unretried", size: handle.MaxFileBytes + 1, wantErrType: "CODE_OUT_OF_RANGE"},
		{name: "error - one byte over fails Get, unretried", size: handle.MaxFileBytes + 1, onDisk: true, wantErrType: "CODE_OUT_OF_RANGE"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			t.Chdir(dir)
			data := binary(tt.size)
			if tt.onDisk {
				if err := os.WriteFile("f.bin", data, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			pb.RegisterFileTransfersActivities(env, a)
			var got []byte
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				if !tt.onDisk {
					if err := handle.Put(ctx, sandbox, "f.bin", data); err != nil {
						return err
					}
				}
				var err error
				got, err = handle.Get(ctx, sandbox, "f.bin")
				return err
			})
			err := env.GetWorkflowError()
			if tt.wantErrType != "" {
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || app.Type() != tt.wantErrType || !app.NonRetryable() ||
					!strings.Contains(app.Message(), "f.bin is "+fmt.Sprint(tt.size)+" bytes") {
					t.Fatalf("want a non-retryable %q naming f.bin and its size, got %v", tt.wantErrType, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, data) {
				t.Errorf("got %d bytes back, not the %d put", len(got), len(data))
			}
			if onDisk, err := os.ReadFile(filepath.Join(dir, "f.bin")); err != nil || !bytes.Equal(onDisk, data) {
				t.Errorf("the file on disk is not the bytes put: %v", err)
			}
		})
	}
}

// transfer runs the named activity once.
func transfer[R any](t *testing.T, a *Activities, name string, input any) (*R, error) {
	t.Helper()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	pb.RegisterFileTransfersActivities(env, a)
	val, err := env.ExecuteActivity(name, input)
	if err != nil {
		return nil, err
	}
	var r *R
	if err := val.Get(&r); err != nil {
		t.Fatal(err)
	}
	return r, nil
}

// unW writes the workspace in a refusal's message as W.
func unW(err error, dir string) error {
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || !app.NonRetryable() {
		return err
	}
	return temporal.NewNonRetryableApplicationError(strings.ReplaceAll(app.Message(), dir, "W"), app.Type(), nil)
}
