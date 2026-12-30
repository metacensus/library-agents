package sandbox

import (
	"bytes"
	"cmp"
	"context"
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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
	execd "github.com/metacensus/library-agents/lib/execd/v1"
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

// store holds one object: GET serves serve, or status where set, a redirect
// to the store itself, or half of serve and a dropped connection where drop is
// set, and PUT keeps its body and declared length.
type store struct {
	serve    []byte
	status   int
	drop     bool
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
		w.Header().Set("Location", r.URL.Path)
		w.WriteHeader(s.status)
		return
	}
	switch {
	case r.Method == http.MethodGet && s.drop:
		w.Header().Set("Content-Length", strconv.Itoa(len(s.serve)))
		_, _ = w.Write(s.serve[:len(s.serve)/2]) //nolint:errcheck // a client cut short is the case under test
		w.(http.Flusher).Flush()
		conn, _, err := http.NewResponseController(w).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	case r.Method == http.MethodGet:
		_, _ = w.Write(s.serve) //nolint:errcheck // a client that cannot read the reply fails on its side
	case r.Method == http.MethodPut:
		s.length = r.ContentLength
		s.put, _ = io.ReadAll(r.Body) //nolint:errcheck,forbidigo // a body cut short reads as the wrong bytes, which the case checks; the case sends what it reads
	}
}

func (s *store) asked() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.requests
}

// url serves s until the test ends, at key in bucket data.
func (s *store) url(t *testing.T, key string) string {
	t.Helper()
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	return server.URL + "/data/" + key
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
	top, _ := filepath.Glob(filepath.Join(dir, "*.fetch.*")) //nolint:errcheck // Glob fails only on a malformed pattern, and this one is well formed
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
		drop   bool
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
		{name: "error - a redirect is refused unretried, never followed", path: "f.bin", object: big, status: http.StatusFound, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "the store answered 302 Found to fetch f.bin, a redirect, which a transfer never follows"},
		{name: "error - a store failing fails for a retry", path: "f.bin", object: big, status: http.StatusServiceUnavailable, wantRetryable: true, wantMessage: "the store answered 503 Service Unavailable to fetch f.bin"},
		{name: "error - a store throttling fails for a retry", path: "f.bin", object: big, status: http.StatusTooManyRequests, wantRetryable: true, wantMessage: "the store answered 429 Too Many Requests to fetch f.bin"},
		{name: "error - a connection dropped mid-object fails for a retry, and nothing is written", path: "f.bin", object: big, drop: true, existing: []byte("old"), wantRetryable: true, wantMessage: "fetch f.bin: unexpected EOF"},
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
			s := &store{serve: tt.serve, status: tt.status, drop: tt.drop}
			if tt.serve == nil {
				s.serve = tt.object
			}
			input := &pb.FetchInput{Url: cmp.Or(tt.url, s.url(t, "obj")), Path: tt.path, Sha256: cmp.Or(tt.sha256, sha(tt.object)), Size: uint64(len(tt.object))}
			r, err := transfer[pb.FetchResult](t, a, pb.FetchActivityName, input)
			if left := leftovers(t, dir); len(left) > 0 {
				t.Errorf("left %v beside the path", left)
			}
			if tt.status != 0 && s.asked() != 1 {
				t.Errorf("the store was asked %d times, not once", s.asked())
			}
			switch {
			case tt.wantRetryable:
				assertRetryable(t, err, tt.wantMessage)
				if got, _ := os.ReadFile(tt.path); !bytes.Equal(got, tt.existing) { //nolint:errcheck // a file that cannot be read compares unequal, which the case reports
					t.Errorf("failed, yet %s holds %d bytes", tt.path, len(got))
				}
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
		data     []byte
		status   int
		key, url string
		// urlKey is the key the url writes, key's own unless set.
		urlKey        string
		wantErrType   string
		wantMessage   string
		wantRetryable bool
	}{
		{name: "error - no key is refused before the store is asked", path: "f.bin", data: big, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "a deposit names the key its url writes"},
		{name: "error - a url that is not http is refused before the store is asked", path: "f.bin", data: big, key: "k", url: "ftp://store/k", wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "the url is not an http or https URL a Grant mints"},
		{name: "error - a url writing another key is refused before the store is asked", path: "f.bin", data: big, key: "runs/1/f.bin", urlKey: "runs/2/f.bin", wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `the url writes /data/runs/2/f.bin, not key "runs/1/f.bin"`},
		{name: "error - a url ending in the key only within a segment is refused", path: "f.bin", data: big, key: "f.bin", urlKey: "runs/xf.bin", wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `the url writes /data/runs/xf.bin, not key "f.bin"`},
		{name: "success - a file past MaxFileBytes reaches the store whole", path: "sub/f.bin", data: big, key: "runs/1/f.bin"},
		{name: "success - an empty file reaches the store at length 0", path: "empty", data: []byte{}, key: "runs/1/empty"},
		{name: "error - a missing file is not found", path: "nope", key: "k", wantErrType: "CODE_NOT_FOUND", wantMessage: "W/nope does not exist; list or search for it"},
		{name: "error - a URL the store refuses, as one expired, is refused unretried", path: "f.bin", data: big, key: "k", status: http.StatusForbidden, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "the store answered 403 Forbidden to deposit W/f.bin; grant a new URL"},
		{name: "error - a redirect is refused unretried, never followed", path: "f.bin", data: big, key: "k", status: http.StatusFound, wantErrType: "CODE_FAILED_PRECONDITION", wantMessage: "the store answered 302 Found to deposit W/f.bin, a redirect, which a transfer never follows"},
		{name: "error - a store failing fails for a retry", path: "f.bin", data: big, key: "k", status: http.StatusInternalServerError, wantRetryable: true, wantMessage: "the store answered 500 Internal Server Error to deposit"},
		{name: "error - a store throttling fails for a retry", path: "f.bin", data: big, key: "k", status: http.StatusTooManyRequests, wantRetryable: true, wantMessage: "the store answered 429 Too Many Requests to deposit"},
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
			input := &pb.DepositInput{Path: tt.path, Url: cmp.Or(tt.url, s.url(t, cmp.Or(tt.urlKey, tt.key))), Key: tt.key}
			r, err := transfer[pb.DepositResult](t, a, pb.DepositActivityName, input)
			if tt.status != 0 && s.asked() != 1 {
				t.Errorf("the store was asked %d times, not once", s.asked())
			}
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

// TestActivities_DepositKeepsRecords deposits a file of more chunks than execd
// holds processes, once a process of an Agent's has ended.
func TestActivities_DepositKeepsRecords(t *testing.T) {
	gnuTools(t)
	a, dir := newExecd(t), workspace(t)
	t.Chdir(dir)
	client := execd.Client(a.address)
	ran, err := client.Spawn(t.Context(), &execdv1.SpawnRequest{Key: "agent", Holder: "agent", Argv: []string{"true"}})
	if err != nil {
		t.Fatal(err)
	}
	if read, err := client.Read(t.Context(), &execdv1.ReadRequest{Process: ran.GetProcess(), Wait: durationpb.New(5 * time.Second)}); err != nil || read.GetState().GetStatus() != execdv1.Status_STATUS_EXITED {
		t.Fatalf("the Agent's process is %v, not exited: %v", read.GetState(), err)
	}
	if err := os.WriteFile("f.bin", binary(65*getChunk), 0o644); err != nil {
		t.Fatal(err)
	}
	s := &store{}
	if _, err := transfer[pb.DepositResult](t, a, pb.DepositActivityName, &pb.DepositInput{Path: "f.bin", Url: s.url(t, "k"), Key: "k"}); err != nil {
		t.Fatal(err)
	}
	list, err := client.List(t.Context(), &execdv1.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(list.GetProcesses(), func(p *execdv1.Process) bool { return p.GetProcess() == ran.GetProcess() }) {
		t.Errorf("the deposit left execd %d processes, the Agent's not among them", len(list.GetProcesses()))
	}
}

// afterFirst holds what chunks writes, and runs then once it holds the first
// chunk, failing the write with what then returns.
type afterFirst struct {
	bytes.Buffer
	then func() error
}

func (w *afterFirst) Write(p []byte) (int, error) {
	n, _ := w.Buffer.Write(p)
	if w.then == nil || w.Len() < getChunk {
		return n, nil
	}
	then := w.then
	w.then = nil
	return n, then()
}

func TestActivities_Chunks(t *testing.T) {
	gnuTools(t)
	data := binary(2*getChunk + 1)
	errPipe := errors.New("the PUT closed its body")
	tests := []struct {
		name string
		size int64
		// then runs on the file once the first chunk is read.
		then        func(abs string) error
		wantErrType string
		wantMessage string
		wantErr     error
	}{
		{name: "success - a file of several chunks comes back whole", size: int64(len(data))},
		{name: "error - a file of another size than named is refused as changed", size: int64(len(data)) + 1, wantErrType: "CODE_INTERNAL", wantMessage: "W/f.bin changed while it was read; call again"},
		{
			name: "error - a file that grows after the first chunk is refused as changed",
			size: int64(len(data)),
			then: func(abs string) error {
				f, err := os.OpenFile(abs, os.O_APPEND|os.O_WRONLY, 0)
				if err != nil {
					return err
				}
				_, err = f.Write([]byte("more"))
				return errors.Join(err, f.Close())
			},
			wantErrType: "CODE_INTERNAL",
			wantMessage: "W/f.bin changed while it was read; call again",
		},
		{
			name:        "error - a file that shrinks after the first chunk is refused as changed",
			size:        int64(len(data)),
			then:        func(abs string) error { return os.Truncate(abs, getChunk+1) },
			wantErrType: "CODE_INTERNAL",
			wantMessage: "W/f.bin changed while it was read; call again",
		},
		{
			name:    "error - a writer that fails ends the reading process at once",
			size:    int64(len(data)),
			then:    func(string) error { return errPipe },
			wantErr: errPipe,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			abs := filepath.Join(dir, "f.bin")
			if err := os.WriteFile(abs, data, 0o644); err != nil {
				t.Fatal(err)
			}
			got := &afterFirst{}
			if tt.then != nil {
				got.then = func() error { return tt.then(abs) }
			}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			env.RegisterActivityWithOptions(func(ctx context.Context) error {
				return a.chunks(ctx, "get", abs, tt.size, got)
			}, activity.RegisterOptions{Name: "chunks"})
			_, err := env.ExecuteActivity("chunks")
			switch {
			case tt.wantErr != nil:
				if err == nil || !strings.Contains(err.Error(), tt.wantErr.Error()) {
					t.Fatalf("want %v, got %v", tt.wantErr, err)
				}
				assertEnded(t, a)
				return
			case tt.wantErrType != "":
				assertRefused(t, unW(err, dir), tt.wantErrType, tt.wantMessage)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), data) {
				t.Errorf("got %d bytes, not the %d written", got.Len(), len(data))
			}
		})
	}
}

// assertEnded asserts every process execd holds ends within 10 seconds.
func assertEnded(t *testing.T, a *Activities) {
	t.Helper()
	client := execd.Client(a.address)
	ended, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	list, err := client.List(ended, &execdv1.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range list.GetProcesses() {
		read, err := client.Read(ended, &execdv1.ReadRequest{Process: p.GetProcess(), Cursor: p.GetEnd(), Wait: durationpb.New(5 * time.Second)})
		for err == nil && read.GetState().GetStatus() == execdv1.Status_STATUS_RUNNING {
			read, err = client.Read(ended, &execdv1.ReadRequest{Process: p.GetProcess(), Cursor: read.GetEnd(), Wait: durationpb.New(5 * time.Second)})
		}
		if err != nil {
			t.Errorf("process %s did not end: %v", p.GetProcess(), err)
		}
	}
}

func TestActivities_Abandon(t *testing.T) {
	gnuTools(t)
	tests := []struct {
		name string
		// waiting spawns at the key a fetch of f.bin given part of its bytes.
		waiting  bool
		wantExit int32
	}{
		{name: "success - a fetch an earlier attempt left waiting ends, and its partial file goes", waiting: true, wantExit: 18},
		{name: "success - where no earlier attempt spawned, the process found ends at once", wantExit: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			client := execd.Client(a.address)
			if tt.waiting {
				spawned, err := client.Spawn(t.Context(), &execdv1.SpawnRequest{Key: "k", Cwd: dir, Stdin: execdv1.Stdin_STDIN_PIPE,
					Argv: []string{"bash", "-c", resolved + fetchFile, "bash", "f.bin", "5", sha([]byte("hello"))}})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := client.Write(t.Context(), &execdv1.WriteRequest{Process: spawned.GetProcess(), Bytes: []byte("he")}); err != nil {
					t.Fatal(err)
				}
			}
			if err := a.abandon(t.Context(), "k"); err != nil {
				t.Fatal(err)
			}
			spawned, err := client.Spawn(t.Context(), &execdv1.SpawnRequest{Key: "k", Argv: []string{"false"}})
			if err != nil {
				t.Fatal(err)
			}
			// Bounded, so a process left running fails the test rather than hangs it.
			ended, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			read, err := client.Read(ended, &execdv1.ReadRequest{Process: spawned.GetProcess(), Wait: durationpb.New(5 * time.Second)})
			for err == nil && read.GetState().GetStatus() == execdv1.Status_STATUS_RUNNING {
				read, err = client.Read(ended, &execdv1.ReadRequest{Process: spawned.GetProcess(), Cursor: read.GetEnd(), Wait: durationpb.New(5 * time.Second)})
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := read.GetState(); got.GetStatus() != execdv1.Status_STATUS_EXITED || got.GetExit() != tt.wantExit {
				t.Errorf("the process at k is %v, want exited %d", got, tt.wantExit)
			}
			if left := leftovers(t, dir); len(left) > 0 {
				t.Errorf("left %v", left)
			}
			if _, err := os.Stat(filepath.Join(dir, "f.bin")); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("f.bin exists: %v", err)
			}
		})
	}
}

// TestActivities_FetchRetry strands a fetch at attempt 1, as a worker that
// died mid-stream does, and runs the later attempts against a store answering
// each GET in turn.
func TestActivities_FetchRetry(t *testing.T) {
	gnuTools(t)
	object := []byte("hello")
	tests := []struct {
		name string
		// statuses answer each GET in turn.
		statuses []int
		attempts int32
		// unreachable is an attempt that reaches no execd, so it fails before it
		// closes attempt 1 or spawns.
		unreachable int32
		wantErr     bool
	}{
		{name: "error - an attempt whose GET fails still closes the attempt before it", statuses: []int{http.StatusServiceUnavailable, http.StatusServiceUnavailable}, attempts: 2, wantErr: true},
		{name: "success - an attempt whose GET succeeds closes the attempt before it, and lands the object", statuses: []int{http.StatusServiceUnavailable, http.StatusOK}, attempts: 2},
		{name: "success - an attempt closes every attempt before it, though the one between failed before closing any, and lands the object", statuses: []int{http.StatusServiceUnavailable, http.StatusOK}, attempts: 3, unreachable: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, dir := newExecd(t), workspace(t)
			t.Chdir(dir)
			client := execd.Client(a.address)
			var mu sync.Mutex
			asked := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				status := tt.statuses[min(asked, len(tt.statuses)-1)]
				asked++
				mu.Unlock()
				w.WriteHeader(status)
				_, _ = w.Write(object) //nolint:errcheck // a client that cannot read the reply fails on its side
			}))
			t.Cleanup(server.Close)

			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			var between error
			pb.RegisterFetchActivity(env, func(ctx context.Context, input *pb.FetchInput) (*pb.FetchResult, error) {
				if activity.GetInfo(ctx).Attempt != tt.unreachable {
					return a.Fetch(ctx, input)
				}
				_, between = (&Activities{address: "unix:/nonexistent/execd.sock"}).Fetch(ctx, input)
				return nil, between
			})
			var stranded string
			env.SetOnActivityStartedListener(func(info *activity.Info, _ context.Context, _ converter.EncodedValues) {
				if info.Attempt != 1 {
					return
				}
				spawned, err := client.Spawn(t.Context(), &execdv1.SpawnRequest{Key: key(*info) + "/fetch/1", Cwd: dir, Stdin: execdv1.Stdin_STDIN_PIPE,
					Argv: []string{"bash", "-c", resolved + fetchFile, "bash", "stranded.bin", "5", sha(object)}})
				if err != nil {
					t.Error(err)
					return
				}
				stranded = spawned.GetProcess()
				_, _ = client.Write(t.Context(), &execdv1.WriteRequest{Process: stranded, Bytes: []byte("he")}) //nolint:errcheck // a write that fails leaves the process stranded all the same
			})
			env.ExecuteWorkflow(func(ctx workflow.Context) error {
				_, err := pb.Fetch(ctx, &pb.FetchInput{Url: server.URL + "/data/obj", Path: "f.bin", Sha256: sha(object), Size: uint64(len(object))},
					pb.NewFetchActivityOptions().WithRetryPolicy(&temporal.RetryPolicy{MaximumAttempts: tt.attempts}))
				return err
			})
			if err := env.GetWorkflowError(); (err != nil) != tt.wantErr {
				t.Fatalf("workflow error %v, want error %v", err, tt.wantErr)
			}
			if tt.unreachable != 0 && (between == nil || !strings.Contains(between.Error(), "fetch f.bin: cannot close attempt 1: ")) {
				t.Errorf("attempt %d failed with %v, want it to say it cannot close attempt 1", tt.unreachable, between)
			}
			// Bounded, so a process left running fails the test rather than hangs it.
			ended, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			read, err := client.Read(ended, &execdv1.ReadRequest{Process: stranded, Wait: durationpb.New(5 * time.Second)})
			for err == nil && read.GetState().GetStatus() == execdv1.Status_STATUS_RUNNING {
				read, err = client.Read(ended, &execdv1.ReadRequest{Process: stranded, Cursor: read.GetEnd(), Wait: durationpb.New(5 * time.Second)})
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := read.GetState(); got.GetStatus() != execdv1.Status_STATUS_EXITED || got.GetExit() != 18 {
				t.Errorf("the stranded fetch is %v, want exited 18", got)
			}
			if left := leftovers(t, dir); len(left) > 0 {
				t.Errorf("left %v", left)
			}
			if got, _ := os.ReadFile("f.bin"); !tt.wantErr && !bytes.Equal(got, object) { //nolint:errcheck // a file that cannot be read compares unequal, which the case reports
				t.Errorf("f.bin holds %q, want %q", got, object)
			}
		})
	}
}
