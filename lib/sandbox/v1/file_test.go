package sandbox

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// gnuTools skips where realpath is not GNU's, as on macOS, and fails in CI:
// the scripts run on the sandbox image's GNU tools.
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

// store holds one object: GET serves serve, or status where set, and PUT keeps
// its body and declared length.
type store struct {
	serve    []byte
	status   int
	mu       sync.Mutex
	put      []byte
	length   int64
	requests int
}

func (s *store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests++
	if s.status != 0 {
		w.WriteHeader(s.status)
		return
	}
	switch r.Method {
	case http.MethodGet:
		_, _ = w.Write(s.serve)
	case http.MethodPut:
		s.length = r.ContentLength
		s.put, _ = io.ReadAll(r.Body)
	}
}

func (s *store) asked() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

// url serves s until the test ends.
func (s *store) url(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	return server.URL + "/data/obj"
}

func sha(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// leftovers are the files a fetch left beside its path.
func leftovers(t *testing.T, dir string) []string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(dir, "*", "*.fetch.*"))
	if err != nil {
		t.Fatal(err)
	}
	top, _ := filepath.Glob(filepath.Join(dir, "*.fetch.*"))
	return append(found, top...)
}

func assertRetryable(t *testing.T, err error, wantMessage string) {
	t.Helper()
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.NonRetryable() || !strings.Contains(app.Message(), wantMessage) {
		t.Errorf("want a retryable error containing %q, got %v", wantMessage, err)
	}
}

func TestActivities_Fetch(t *testing.T) {
	gnuTools(t)
	big := binary(3*handle.MaxFileBytes + 1)
	tests := []struct {
		name   string
		path   string // relative to the working directory W
		object []byte
		// serve is what the store sends in object's place, unless nil.
		serve  []byte
		status int
		// sha256 and url replace the object's own, where set.
		sha256, url string
		// existing is written at path first; dir makes path a directory.
		existing      []byte
		dir           bool
		wantPath      string
		wantErrType   string
		wantMessage   string
		wantRetryable bool
	}{
		{name: "error - a sha256 not in hex is refused before the store is asked", path: "f.bin", object: big, sha256: "ABC", wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `sha256 "ABC" is not 64 lowercase hex digits`},
		{name: "error - a url that is not http is refused before the store is asked", path: "f.bin", object: big, url: "file:///etc/passwd", wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "the url is not an http or https URL a Grant mints"},
		{name: "success - an object past MaxFileBytes lands intact, its parents made", path: "a/b/f.bin", object: big, wantPath: "W/a/b/f.bin"},
		{name: "success - an empty object lands empty", path: "empty", object: []byte{}, wantPath: "W/empty"},
		{name: "success - an object replaces the file at path", path: "f.bin", object: big, existing: []byte("old"), wantPath: "W/f.bin"},
		{name: "error - a directory at path is refused", path: "sub", object: big, dir: true, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "W/sub is a directory; list it"},
		{name: "error - an object short of its size is not written", path: "f.bin", object: big, serve: big[:len(big)-1], wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "W/f.bin arrived at another size or sha256 than named, so it was not written"},
		{name: "error - an object past its size is not written", path: "f.bin", object: big, serve: append(slices.Clone(big), 0), wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "W/f.bin arrived at another size or sha256 than named, so it was not written"},
		{name: "error - an object of another sha256 is not written, and the old file stays", path: "f.bin", object: big, sha256: sha([]byte("other")), existing: []byte("old"), wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "W/f.bin arrived at another size or sha256 than named, so it was not written"},
		{name: "error - a URL the store refuses, as one expired, is refused unretried", path: "f.bin", object: big, status: http.StatusForbidden, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "the store answered 403 Forbidden to fetch f.bin; grant a new URL"},
		{name: "error - a store failing fails for a retry", path: "f.bin", object: big, status: http.StatusServiceUnavailable, wantRetryable: true, wantMessage: "the store answered 503 Service Unavailable to fetch f.bin"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			t.Chdir(dir)
			if tt.existing != nil {
				if err := os.WriteFile(tt.path, tt.existing, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			s := &store{serve: tt.serve, status: tt.status}
			if tt.serve == nil {
				s.serve = tt.object
			}
			input := &pb.FetchInput{Url: cmp.Or(tt.url, s.url(t)), Path: tt.path, Sha256: cmp.Or(tt.sha256, sha(tt.object)), Size: uint64(len(tt.object))}
			r, err := transfer[pb.FetchResult](t, a, pb.FetchActivityName, input)
			if left := leftovers(t, dir); len(left) > 0 {
				t.Errorf("left %v beside the path", left)
			}
			switch {
			case tt.wantRetryable:
				assertRetryable(t, err, tt.wantMessage)
				return
			case tt.wantErrType != "":
				assertRefused(t, unW(err, dir), tt.wantErrType, tt.wantMessage)
				if tt.wantErrType == "CODE_INVALID_ARGUMENT" && s.asked() != 0 {
					t.Errorf("the store was asked %d times", s.asked())
				}
				if got, err := os.ReadFile(tt.path); !tt.dir && !bytes.Equal(got, tt.existing) {
					t.Errorf("refused, yet %s holds %d bytes: %v", tt.path, len(got), err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Replace(r.GetPath(), dir, "W", 1); got != tt.wantPath {
				t.Errorf("path %q, want %q", got, tt.wantPath)
			}
			if got, err := os.ReadFile(tt.path); err != nil || !bytes.Equal(got, tt.object) {
				t.Errorf("wrote %d bytes, not the %d fetched: %v", len(got), len(tt.object), err)
			}
		})
	}
}

func TestActivities_Deposit(t *testing.T) {
	gnuTools(t)
	big := binary(3*handle.MaxFileBytes + 1)
	tests := []struct {
		name string
		path string // relative to the working directory W
		// data is written at path first unless nil.
		data          []byte
		status        int
		key, url      string
		wantErrType   string
		wantMessage   string
		wantRetryable bool
	}{
		{name: "error - no key is refused before the store is asked", path: "f.bin", data: big, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "a deposit names the key its url writes"},
		{name: "error - a url that is not http is refused before the store is asked", path: "f.bin", data: big, key: "k", url: "ftp://store/k", wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "the url is not an http or https URL a Grant mints"},
		{name: "success - a file past MaxFileBytes reaches the store whole", path: "sub/f.bin", data: big, key: "runs/1/f.bin"},
		{name: "success - an empty file reaches the store at length 0", path: "empty", data: []byte{}, key: "runs/1/empty"},
		{name: "error - a missing file is not found", path: "nope", key: "k", wantErrType: "CODE_NOT_FOUND", wantMessage: "W/nope does not exist; list or search for it"},
		{name: "error - a URL the store refuses, as one expired, is refused unretried", path: "f.bin", data: big, key: "k", status: http.StatusForbidden, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "the store answered 403 Forbidden to deposit W/f.bin; grant a new URL"},
		{name: "error - a store failing fails for a retry", path: "f.bin", data: big, key: "k", status: http.StatusInternalServerError, wantRetryable: true, wantMessage: "the store answered 500 Internal Server Error to deposit"},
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
			s := &store{status: tt.status}
			input := &pb.DepositInput{Path: tt.path, Url: cmp.Or(tt.url, s.url(t)), Key: tt.key}
			r, err := transfer[pb.DepositResult](t, a, pb.DepositActivityName, input)
			switch {
			case tt.wantRetryable:
				assertRetryable(t, err, tt.wantMessage)
				return
			case tt.wantErrType != "":
				assertRefused(t, unW(err, dir), tt.wantErrType, tt.wantMessage)
				if tt.wantErrType != "CODE_FAILED_PRECONDITION" && s.asked() != 0 {
					t.Errorf("the store was asked %d times", s.asked())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			if !bytes.Equal(s.put, tt.data) || s.length != int64(len(tt.data)) {
				t.Errorf("the store got %d bytes declared as %d, not the %d deposited", len(s.put), s.length, len(tt.data))
			}
			if r.GetKey() != tt.key || r.GetSha256() != sha(tt.data) || r.GetSize() != uint64(len(tt.data)) {
				t.Errorf("result %v, want key %q, sha256 %s, size %d", r, tt.key, sha(tt.data), len(tt.data))
			}
		})
	}
}
