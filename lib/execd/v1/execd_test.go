package execd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/metacensus/library-agents/gen/execd/v1"
)

// quiet is a logger for a test that reads no log.
func quiet() *slog.Logger { return slog.New(slog.DiscardHandler) }

// socketPath is short: t.TempDir can pass the 104 bytes macOS allows a socket path.
func socketPath(t *testing.T) string {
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
	return filepath.Join(dir, "sock")
}

func serving(t *testing.T, clientUID int, g *registry) Client {
	t.Helper()
	return servingAt(t, "unix:"+socketPath(t), clientUID, g)
}

func servingAt(t *testing.T, address string, clientUID int, g *registry) Client {
	t.Helper()
	ln, err := Listen(address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() { _ = serve(ln, uint32(clientUID), g) }() //nolint:errcheck // serve returns once the cleanup closes its listener
	return Client(ln.Addr().Network() + ":" + ln.Addr().String())
}

// hostile answers one connection with reply, whatever it asks.
func hostile(t *testing.T, reply *pb.Reply) Client {
	t.Helper()
	socket := socketPath(t)
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		_, _ = protodelim.MarshalTo(conn, reply) //nolint:errcheck // a reply lost fails the client call under test
	}()
	return Client("unix:" + socket)
}

// testContext ends before maxWait, so a read that waits it out fails.
func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), maxWait/2)
	t.Cleanup(cancel)
	return ctx
}

// fed holds a record the test feeds in place of a process.
func fed(t *testing.T, g *registry) *record {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	r, err := g.add("holder", "label")
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func readAll(t *testing.T, ctx context.Context, c Client, process string) ([]byte, *pb.State) {
	t.Helper()
	var out []byte
	var cursor int64
	for {
		r, err := c.Read(ctx, &pb.ReadRequest{Process: process, Cursor: cursor, Wait: durationpb.New(maxWait)})
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, r.GetBytes()...)
		cursor = r.GetCursor()
		if r.GetState().GetStatus() != pb.Status_STATUS_RUNNING && cursor == r.GetEnd() {
			return out, r.GetState()
		}
	}
}

func code(err error) pb.Code {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return pb.Code_CODE_UNSPECIFIED
}

func gone(t *testing.T, pid int) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); syscall.Kill(pid, 0) == nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("child %d outlived its group's signal", pid)
		}
	}
}

func assertReply(t *testing.T, got proto.Message, err error, wantCode pb.Code, want proto.Message) {
	t.Helper()
	if wantCode != pb.Code_CODE_UNSPECIFIED {
		if code(err) != wantCode {
			t.Fatalf("got %v, %v; want %s", got, err, wantCode)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func sh(command string) *pb.SpawnRequest {
	return &pb.SpawnRequest{Argv: []string{"sh", "-c", command}}
}

func running() *pb.State { return &pb.State{Status: pb.Status_STATUS_RUNNING} }

func exited(code int32) *pb.State { return &pb.State{Status: pb.Status_STATUS_EXITED, Exit: code} }

func TestListen(t *testing.T) {
	path := socketPath(t)
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		address string
	}{
		{"error - a vsock: address", "vsock:3:1024"},
		{"error - a tcp4: address", "tcp4:127.0.0.1:0"},
		{"error - a tcp: address with no port", "tcp::"},
		{"error - a path without a scheme, whose file stays", path},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ln, err := Listen(tt.address)
			if err == nil {
				_ = ln.Close()
				t.Fatalf("listened at %q; want an error", tt.address)
			}
			if _, err := os.Stat(path); err != nil {
				t.Errorf("the file at %s: %v", path, err)
			}
		})
	}
}

func TestClient_Address(t *testing.T) {
	tests := []struct {
		name    string
		address string
	}{
		{"success - every operation at a unix: address", "unix:" + socketPath(t)},
		{"success - every operation at a tcp: address", "tcp:127.0.0.1:0"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := servingAt(t, tt.address, os.Getuid(), newRegistry(quiet()))
			p, err := c.Spawn(ctx, &pb.SpawnRequest{Argv: []string{"cat"}, Stdin: pb.Stdin_STDIN_PIPE})
			if err != nil {
				t.Fatal(err)
			}
			id := p.GetProcess()
			if _, err := c.Write(ctx, &pb.WriteRequest{Process: id, Bytes: []byte("hi\n")}); err != nil {
				t.Fatal(err)
			}
			r, err := c.Read(ctx, &pb.ReadRequest{Process: id, Wait: durationpb.New(maxWait)})
			if err != nil || string(r.GetBytes()) != "hi\n" {
				t.Fatalf("read %q, %v; want %q", r.GetBytes(), err, "hi\n")
			}
			info, err := c.Info(ctx, &pb.InfoRequest{Process: id})
			assertReply(t, info.GetState(), err, pb.Code_CODE_UNSPECIFIED, running())
			l, err := c.List(ctx, &pb.ListRequest{})
			if err != nil || len(l.GetProcesses()) != 1 || l.GetProcesses()[0].GetProcess() != id {
				t.Fatalf("listed %v, %v; want the one process", l, err)
			}
			if _, err := c.Signal(ctx, &pb.SignalRequest{Process: id, Signal: "SIGTERM"}); err != nil {
				t.Fatal(err)
			}
			want := &pb.State{Status: pb.Status_STATUS_SIGNALED, Signal: "SIGTERM", Reason: pb.Reason_REASON_STOP}
			if _, state := readAll(t, ctx, c, id); !proto.Equal(state, want) {
				t.Errorf("got %v, want %v", state, want)
			}
		})
	}
}

func TestServe_RefusesUncheckedConn(t *testing.T) {
	server, client := net.Pipe()
	sent := make(chan error, 1)
	go func() {
		_, err := protodelim.MarshalTo(client, &pb.Request{Operation: &pb.Request_List{List: &pb.ListRequest{}}})
		sent <- err
		_, _ = io.Copy(io.Discard, client) //nolint:errcheck // drains until the server hangs up; what it reads is discarded
	}()
	err := answer(server, uint32(os.Getuid()), newRegistry(quiet()))
	_ = server.Close()
	if err == nil {
		t.Fatal("answered a connection no peer check covers")
	}
	if <-sent == nil {
		t.Error("read the request before refusing it")
	}
}

func TestClient_Spawn(t *testing.T) {
	tests := []struct {
		name       string
		req        *pb.SpawnRequest
		wantCode   pb.Code
		wantMsg    string // the refusal's message, when it names more than the code
		wantOutput string
		wantState  *pb.State
	}{
		{
			name:     "error - no argv",
			req:      &pb.SpawnRequest{},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
		},
		{
			name:     "error - a holder past 1 KiB",
			req:      &pb.SpawnRequest{Argv: []string{"true"}, Holder: strings.Repeat("h", maxField+1)},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
		},
		{
			name:     "error - a label past 1 KiB",
			req:      &pb.SpawnRequest{Argv: []string{"true"}, Label: strings.Repeat("l", maxField+1)},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
		},
		{
			name:     "error - a stdin execd does not know",
			req:      &pb.SpawnRequest{Argv: []string{"cat"}, Stdin: pb.Stdin_STDIN_PTY + 1},
			wantCode: pb.Code_CODE_UNIMPLEMENTED,
		},
		{
			name:     "error - an argv that cannot start",
			req:      &pb.SpawnRequest{Argv: []string{"/nonexistent"}},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
		},
		{
			name:     "error - a cwd that does not exist",
			req:      &pb.SpawnRequest{Argv: []string{"true"}, Cwd: "/nonexistent"},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
			wantMsg:  "cwd /nonexistent: no such file or directory",
		},
		{
			name:     "error - a cwd that is not a directory",
			req:      &pb.SpawnRequest{Argv: []string{"true"}, Cwd: "/dev/null"},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
			wantMsg:  "cwd /dev/null: not a directory",
		},
		{
			name:       "success - stdout and stderr come back together with the exit code",
			req:        sh("echo out; echo err >&2; exit 3"),
			wantOutput: "out\nerr\n",
			wantState:  exited(3),
		},
		{
			name:       "success - env adds to execd's own, and cwd sets the directory",
			req:        &pb.SpawnRequest{Argv: []string{"sh", "-c", `echo "$X"; pwd; test -n "$PATH"`}, Env: map[string]string{"X": "x"}, Cwd: "/"},
			wantOutput: "x\n/\n",
			wantState:  exited(0),
		},
		{
			name:       "success - no stdin reads /dev/null",
			req:        sh("[ /dev/stdin -ef /dev/null ] && echo null"),
			wantOutput: "null\n",
			wantState:  exited(0),
		},
		{
			name:       "success - a pty is a terminal of 24 rows by 80, stdout and stderr too",
			req:        &pb.SpawnRequest{Argv: []string{"sh", "-c", "test -t 0 && test -t 1 && test -t 2 && stty size"}, Stdin: pb.Stdin_STDIN_PTY},
			wantOutput: "24 80\r\n",
			wantState:  exited(0),
		},
		{
			name:       "success - a pty process ends after the drain, though a child holds the terminal",
			req:        &pb.SpawnRequest{Argv: []string{"sh", "-c", `trap "" HUP; sleep 15 & echo up`}, Stdin: pb.Stdin_STDIN_PTY},
			wantOutput: "up\r\n",
			wantState:  exited(0),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := serving(t, os.Getuid(), newRegistry(quiet()))
			got, err := c.Spawn(ctx, tt.req)
			if tt.wantCode != pb.Code_CODE_UNSPECIFIED {
				if code(err) != tt.wantCode {
					t.Fatalf("got %v, %v; want %s", got, err, tt.wantCode)
				}
				if tt.wantMsg != "" && !strings.Contains(err.Error(), tt.wantMsg) {
					t.Errorf("got %q; want it to hold %q", err, tt.wantMsg)
				}
				return
			}
			if err != nil || !got.GetCreated() {
				t.Fatalf("got %v, %v; want a process created", got, err)
			}
			out, state := readAll(t, ctx, c, got.GetProcess())
			if string(out) != tt.wantOutput || !proto.Equal(state, tt.wantState) {
				t.Errorf("got %q, %v; want %q, %v", out, state, tt.wantOutput, tt.wantState)
			}
		})
	}
}

func TestClient_SpawnKey(t *testing.T) {
	tests := []struct {
		name          string
		first, second *pb.SpawnRequest
		wantSame      bool
	}{
		{
			name:     "success - a second spawn with a key returns the first's process, whatever else it asks",
			first:    &pb.SpawnRequest{Key: "wf/run/1", Argv: []string{"true"}},
			second:   &pb.SpawnRequest{Key: "wf/run/1"},
			wantSame: true,
		},
		{
			name:     "success - a held key returns its process before a cwd is checked",
			first:    &pb.SpawnRequest{Key: "wf/run/1", Argv: []string{"true"}},
			second:   &pb.SpawnRequest{Key: "wf/run/1", Argv: []string{"true"}, Cwd: "/nonexistent"},
			wantSame: true,
		},
		{
			name:   "success - another key spawns another process",
			first:  &pb.SpawnRequest{Key: "wf/run/1", Argv: []string{"true"}},
			second: &pb.SpawnRequest{Key: "wf/run/2", Argv: []string{"true"}},
		},
		{
			name:   "success - no key spawns another process",
			first:  &pb.SpawnRequest{Argv: []string{"true"}},
			second: &pb.SpawnRequest{Argv: []string{"true"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := serving(t, os.Getuid(), newRegistry(quiet()))
			first, err := c.Spawn(ctx, tt.first)
			if err != nil {
				t.Fatal(err)
			}
			second, err := c.Spawn(ctx, tt.second)
			if err != nil {
				t.Fatal(err)
			}
			if same := second.GetProcess() == first.GetProcess(); same != tt.wantSame || second.GetCreated() == tt.wantSame {
				t.Errorf("got %v after %v; want the same process %v", second, first, tt.wantSame)
			}
		})
	}
}

func TestClient_SpawnRetires(t *testing.T) {
	tests := []struct {
		name     string
		running  int             // records held running
		ended    []time.Duration // records held, each ended this long before the spawn
		grouped  []int           // indexes into ended whose group may still run
		wantCode pb.Code
		wantLost []int // indexes into ended
	}{
		{
			name:     "success - a record an hour past its end retires",
			ended:    []time.Duration{retention + time.Second},
			wantLost: []int{0},
		},
		{
			name:  "success - a record within an hour of its end stays",
			ended: []time.Duration{retention - time.Second},
		},
		{
			name:     "success - at the process count, the earliest-ended record retires",
			running:  maxProcesses - 2,
			ended:    []time.Duration{time.Minute, 2 * time.Minute},
			wantLost: []int{1},
		},
		{
			name:    "success - a record an hour past its end stays while its group may run",
			ended:   []time.Duration{retention + time.Second},
			grouped: []int{0},
		},
		{
			name:     "error - at the process count, a record whose group may run stays",
			running:  maxProcesses - 1,
			ended:    []time.Duration{time.Minute},
			grouped:  []int{0},
			wantCode: pb.Code_CODE_RESOURCE_EXHAUSTED,
		},
		{
			name:     "error - at the process count with every record running",
			running:  maxProcesses,
			wantCode: pb.Code_CODE_RESOURCE_EXHAUSTED,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			g := newRegistry(quiet())
			now := time.Now()
			clock := now
			g.now = func() time.Time { return clock }
			for range tt.running {
				fed(t, g)
			}
			ended := make([]*record, len(tt.ended))
			for i, ago := range tt.ended {
				clock = now.Add(-ago)
				ended[i] = fed(t, g)
				ended[i].exit(exited(0), nil)
			}
			for _, i := range tt.grouped {
				ended[i].pgid = math.MaxInt32 // a group held, which this test never signals
			}
			clock = now
			c := serving(t, os.Getuid(), g)
			if _, err := c.Spawn(ctx, &pb.SpawnRequest{Argv: []string{"true"}}); code(err) != tt.wantCode {
				t.Fatalf("got %v; want %s", err, tt.wantCode)
			}
			for i, r := range ended {
				p, err := c.Info(ctx, &pb.InfoRequest{Process: r.id})
				if err != nil {
					t.Fatal(err)
				}
				if lost := p.GetState().GetStatus() == pb.Status_STATUS_LOST; lost != slices.Contains(tt.wantLost, i) {
					t.Errorf("record ended %v before: lost %v, want %v", tt.ended[i], lost, !lost)
				}
			}
		})
	}
}

func TestClient_Read(t *testing.T) {
	wait := durationpb.New(maxWait)
	tests := []struct {
		name      string
		held      string          // output the record holds before the read
		ended     *pb.State       // the state it ended in before the read; running when nil
		meanwhile func(r *record) // what reaches the record while the read waits
		req       *pb.ReadRequest // reads the record when its process is unset
		wantCode  pb.Code
		want      *pb.ReadReply
	}{
		{
			name:     "error - a cursor below 0",
			req:      &pb.ReadRequest{Cursor: -1},
			wantCode: pb.Code_CODE_OUT_OF_RANGE,
		},
		{
			name:     "error - a cursor past end",
			held:     "abc",
			req:      &pb.ReadRequest{Cursor: 4},
			wantCode: pb.Code_CODE_OUT_OF_RANGE,
		},
		{
			name: "success - a process execd does not hold reads lost",
			req:  &pb.ReadRequest{Process: "unheld"},
			want: &pb.ReadReply{State: lost()},
		},
		{
			name: "success - a read without a wait answers at once",
			req:  &pb.ReadRequest{},
			want: &pb.ReadReply{State: running()},
		},
		{
			name: "success - bytes past the cursor answer at once",
			held: "abc",
			req:  &pb.ReadRequest{Cursor: 1, Wait: wait},
			want: &pb.ReadReply{Bytes: []byte("bc"), Cursor: 3, End: 3, State: running()},
		},
		{
			name: "success - max bounds the bytes returned",
			held: "abcdef",
			req:  &pb.ReadRequest{Max: 2},
			want: &pb.ReadReply{Bytes: []byte("ab"), Cursor: 2, End: 6, State: running()},
		},
		{
			name:      "success - a wait returns early on output",
			meanwhile: func(r *record) { _, _ = r.Write([]byte("x")) },
			req:       &pb.ReadRequest{Wait: wait},
			want:      &pb.ReadReply{Bytes: []byte("x"), Cursor: 1, End: 1, State: running()},
		},
		{
			name:      "success - a wait returns early on an end",
			meanwhile: func(r *record) { r.exit(exited(7), nil) },
			req:       &pb.ReadRequest{Wait: wait},
			want:      &pb.ReadReply{State: exited(7)},
		},
		{
			name:  "success - an ended record answers at once with its output and exit",
			held:  "out",
			ended: exited(7),
			req:   &pb.ReadRequest{Wait: wait},
			want:  &pb.ReadReply{Bytes: []byte("out"), Cursor: 3, End: 3, State: exited(7)},
		},
		{
			name: "success - a cursor before the oldest kept byte reads from there, dropped",
			held: strings.Repeat("a", 10) + strings.Repeat("b", bufferSize),
			req:  &pb.ReadRequest{},
			want: &pb.ReadReply{Bytes: []byte(strings.Repeat("b", maxRead)), Cursor: 10 + maxRead, End: 10 + bufferSize, Dropped: true, State: running()},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := newRegistry(quiet())
			r := fed(t, g)
			_, _ = r.Write([]byte(tt.held))
			if tt.ended != nil {
				r.exit(tt.ended, nil)
			}
			if tt.meanwhile != nil {
				time.AfterFunc(100*time.Millisecond, func() { tt.meanwhile(r) })
			}
			req := proto.CloneOf(tt.req)
			if req.Process == "" {
				req.Process = r.id
			}
			got, err := serving(t, os.Getuid(), g).Read(testContext(t), req)
			assertReply(t, got, err, tt.wantCode, tt.want)
		})
	}
}

func TestClient_Signal(t *testing.T) {
	tests := []struct {
		name     string
		ended    *pb.State         // the state the record ended in; running when nil
		req      *pb.SignalRequest // signals the record when its process is unset
		wantCode pb.Code
		want     *pb.State
	}{
		{
			name:     "error - an unknown signal",
			req:      &pb.SignalRequest{Signal: "SIGNOPE"},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
		},
		{
			name:     "error - a running record with no group",
			req:      &pb.SignalRequest{Signal: "SIGTERM"},
			wantCode: pb.Code_CODE_FAILED_PRECONDITION,
		},
		{
			name: "success - a process execd does not hold reads lost",
			req:  &pb.SignalRequest{Process: "unheld", Signal: "SIGTERM"},
			want: lost(),
		},
		{
			name:  "success - an ended record returns its state",
			ended: exited(7),
			req:   &pb.SignalRequest{Signal: "SIGTERM"},
			want:  exited(7),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := newRegistry(quiet())
			r := fed(t, g)
			if tt.ended != nil {
				r.exit(tt.ended, nil)
			}
			req := proto.CloneOf(tt.req)
			if req.Process == "" {
				req.Process = r.id
			}
			got, err := serving(t, os.Getuid(), g).Signal(testContext(t), req)
			assertReply(t, got, err, tt.wantCode, tt.want)
		})
	}
}

type fakeStdin struct {
	mu     sync.Mutex
	wrote  []byte
	closed bool
}

func (f *fakeStdin) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return 0, os.ErrClosed
	}
	f.wrote = append(f.wrote, p...)
	return len(p), nil
}

func (f *fakeStdin) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func TestClient_Write(t *testing.T) {
	failed := pb.Code_CODE_FAILED_PRECONDITION
	tests := []struct {
		name       string
		noStdin    bool
		before     []*pb.WriteRequest // to the record, replies unchecked
		ended      *pb.State          // the state the record ends in after them; running when nil
		req        *pb.WriteRequest   // writes the record when its process is unset
		wantCode   pb.Code
		want       *pb.State
		wantStdin  string
		wantClosed bool
	}{
		{
			name:     "error - a process execd does not hold",
			req:      &pb.WriteRequest{Process: "unheld", Bytes: []byte("x")},
			wantCode: failed,
		},
		{
			name:     "error - a process without stdin",
			noStdin:  true,
			req:      &pb.WriteRequest{Bytes: []byte("x")},
			wantCode: failed,
		},
		{
			name:     "error - an ended process",
			ended:    exited(0),
			req:      &pb.WriteRequest{Bytes: []byte("x")},
			wantCode: failed,
		},
		{
			name:       "error - a write after eof",
			before:     []*pb.WriteRequest{{Eof: true}},
			req:        &pb.WriteRequest{Bytes: []byte("x")},
			wantCode:   failed,
			wantClosed: true,
		},
		{
			name:       "error - a retried write that failed fails again",
			before:     []*pb.WriteRequest{{Eof: true}, {Key: "wf/run/1", Bytes: []byte("x")}},
			req:        &pb.WriteRequest{Key: "wf/run/1", Bytes: []byte("x")},
			wantCode:   failed,
			wantClosed: true,
		},
		{
			name:       "success - bytes reach stdin, and eof closes it after them",
			req:        &pb.WriteRequest{Bytes: []byte("hi\n"), Eof: true},
			want:       running(),
			wantStdin:  "hi\n",
			wantClosed: true,
		},
		{
			name:      "success - a repeated key writes once",
			before:    []*pb.WriteRequest{{Key: "wf/run/1", Bytes: []byte("a")}},
			req:       &pb.WriteRequest{Key: "wf/run/1", Bytes: []byte("a")},
			want:      running(),
			wantStdin: "a",
		},
		{
			name:      "success - another key writes again",
			before:    []*pb.WriteRequest{{Key: "wf/run/1", Bytes: []byte("a")}},
			req:       &pb.WriteRequest{Key: "wf/run/2", Bytes: []byte("a")},
			want:      running(),
			wantStdin: "aa",
		},
		{
			name:       "success - a repeated key returns the state of a process ended since",
			before:     []*pb.WriteRequest{{Key: "wf/run/1", Bytes: []byte("a"), Eof: true}},
			ended:      exited(0),
			req:        &pb.WriteRequest{Key: "wf/run/1", Bytes: []byte("a"), Eof: true},
			want:       exited(0),
			wantStdin:  "a",
			wantClosed: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			g := newRegistry(quiet())
			r := fed(t, g)
			stdin := &fakeStdin{}
			if !tt.noStdin {
				r.stdin = stdin
			}
			c := serving(t, os.Getuid(), g)
			for _, req := range tt.before {
				req.Process = r.id
				_, _ = c.Write(ctx, req) //nolint:errcheck // one after an eof is refused; the test reads what each left
			}
			if tt.ended != nil {
				r.exit(tt.ended, nil)
			}
			req := proto.CloneOf(tt.req)
			if req.Process == "" {
				req.Process = r.id
			}
			got, err := c.Write(ctx, req)
			assertReply(t, got, err, tt.wantCode, tt.want)
			stdin.mu.Lock()
			defer stdin.mu.Unlock()
			if string(stdin.wrote) != tt.wantStdin || stdin.closed != tt.wantClosed {
				t.Errorf("stdin read %q, closed %v; want %q, closed %v", stdin.wrote, stdin.closed, tt.wantStdin, tt.wantClosed)
			}
		})
	}
}

func TestClient_WriteRetry(t *testing.T) {
	g := newRegistry(quiet())
	r := fed(t, g)
	unread, stdin := io.Pipe()
	t.Cleanup(func() { _ = unread.Close() }) //nolint:errcheck // a PipeReader's Close always returns nil
	r.stdin = stdin
	c := serving(t, os.Getuid(), g)
	req := &pb.WriteRequest{Process: r.id, Key: "wf/run/1", Bytes: []byte("ab")}
	short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Write(short, req); err == nil {
		t.Fatal("a write to stdin nobody reads returned")
	}
	if _, err := io.ReadFull(unread, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	got, err := c.Write(testContext(t), req)
	assertReply(t, got, err, pb.Code_CODE_UNSPECIFIED, running())
}

func TestClient_WriteCtrlC(t *testing.T) {
	ctx := testContext(t)
	c := serving(t, os.Getuid(), newRegistry(quiet()))
	p, err := c.Spawn(ctx, &pb.SpawnRequest{Argv: []string{"sleep", "30"}, Stdin: pb.Stdin_STDIN_PTY})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(ctx, &pb.WriteRequest{Process: p.GetProcess(), Bytes: []byte{3}}); err != nil {
		t.Fatal(err)
	}
	want := &pb.State{Status: pb.Status_STATUS_SIGNALED, Signal: "SIGINT"}
	if _, state := readAll(t, ctx, c, p.GetProcess()); !proto.Equal(state, want) {
		t.Errorf("got %v, want %v", state, want)
	}
}

func TestClient_WriteFails(t *testing.T) {
	tests := []struct {
		name  string
		stdin pb.Stdin
	}{
		{
			name:  "error - a write to a pipe nobody reads fails once the process ends",
			stdin: pb.Stdin_STDIN_PIPE,
		},
		{
			name:  "error - a write to a pty nobody reads fails once the process ends",
			stdin: pb.Stdin_STDIN_PTY,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := serving(t, os.Getuid(), newRegistry(quiet()))
			p, err := c.Spawn(ctx, &pb.SpawnRequest{Argv: []string{"sleep", "0.2"}, Stdin: tt.stdin})
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.Write(ctx, &pb.WriteRequest{Process: p.GetProcess(), Bytes: bytes.Repeat([]byte("a\n"), 1<<19)})
			if code(err) != pb.Code_CODE_FAILED_PRECONDITION {
				t.Errorf("got %v; want %s", err, pb.Code_CODE_FAILED_PRECONDITION)
			}
		})
	}
}

func TestClient_Stdin(t *testing.T) {
	tests := []struct {
		name       string
		stdin      pb.Stdin
		command    string
		writes     []string // each with eof
		wantOutput string   // within the output
	}{
		{
			name:       "success - a pipe stays open until written, and eof closes it",
			stdin:      pb.Stdin_STDIN_PIPE,
			command:    "cat",
			writes:     []string{"hi\n"},
			wantOutput: "hi\n",
		},
		{
			name:       "success - a pty takes eof as Ctrl-D, and stays writable after",
			stdin:      pb.Stdin_STDIN_PTY,
			command:    "cat; cat",
			writes:     []string{"hi\n", "there\n"},
			wantOutput: "there\r\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := serving(t, os.Getuid(), newRegistry(quiet()))
			p, err := c.Spawn(ctx, &pb.SpawnRequest{Argv: []string{"sh", "-c", tt.command}, Stdin: tt.stdin})
			if err != nil {
				t.Fatal(err)
			}
			held, err := c.Read(ctx, &pb.ReadRequest{Process: p.GetProcess(), Wait: durationpb.New(200 * time.Millisecond)})
			if err != nil || held.GetState().GetStatus() != pb.Status_STATUS_RUNNING {
				t.Fatalf("got %v, %v; want cat still reading", held, err)
			}
			for _, w := range tt.writes {
				if _, err := c.Write(ctx, &pb.WriteRequest{Process: p.GetProcess(), Bytes: []byte(w), Eof: true}); err != nil {
					t.Fatal(err)
				}
			}
			out, state := readAll(t, ctx, c, p.GetProcess())
			if !strings.Contains(string(out), tt.wantOutput) || !proto.Equal(state, exited(0)) {
				t.Errorf("got %q, %v; want %q within, exited 0", out, state, tt.wantOutput)
			}
		})
	}
}

func TestClient_ProcessGroup(t *testing.T) {
	tests := []struct {
		name      string
		stdin     pb.Stdin
		timeout   time.Duration
		signal    string
		wantState *pb.State
	}{
		{
			name:      "success - a timeout kills the process group",
			timeout:   200 * time.Millisecond,
			wantState: &pb.State{Status: pb.Status_STATUS_SIGNALED, Signal: "SIGKILL", Reason: pb.Reason_REASON_TIMEOUT},
		},
		{
			name:      "success - a signal reaches the process group",
			signal:    "SIGTERM",
			wantState: &pb.State{Status: pb.Status_STATUS_SIGNALED, Signal: "SIGTERM", Reason: pb.Reason_REASON_STOP},
		},
		{
			name:      "success - a timeout kills a pty process's group",
			stdin:     pb.Stdin_STDIN_PTY,
			timeout:   200 * time.Millisecond,
			wantState: &pb.State{Status: pb.Status_STATUS_SIGNALED, Signal: "SIGKILL", Reason: pb.Reason_REASON_TIMEOUT},
		},
		{
			name:      "success - a signal reaches a pty process's group",
			stdin:     pb.Stdin_STDIN_PTY,
			signal:    "SIGTERM",
			wantState: &pb.State{Status: pb.Status_STATUS_SIGNALED, Signal: "SIGTERM", Reason: pb.Reason_REASON_STOP},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := serving(t, os.Getuid(), newRegistry(quiet()))
			req := sh("sleep 30 & echo $!; wait")
			req.Stdin = tt.stdin
			if tt.timeout > 0 {
				req.Timeout = durationpb.New(tt.timeout)
			}
			p, err := c.Spawn(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			first, err := c.Read(ctx, &pb.ReadRequest{Process: p.GetProcess(), Wait: durationpb.New(maxWait)})
			if err != nil {
				t.Fatal(err)
			}
			child, err := strconv.Atoi(strings.TrimSpace(string(first.GetBytes())))
			if err != nil {
				t.Fatalf("no PID in %q", first.GetBytes())
			}
			if tt.signal != "" {
				if _, err := c.Signal(ctx, &pb.SignalRequest{Process: p.GetProcess(), Signal: tt.signal}); err != nil {
					t.Fatal(err)
				}
			}
			if _, state := readAll(t, ctx, c, p.GetProcess()); !proto.Equal(state, tt.wantState) {
				t.Errorf("got %v, want %v", state, tt.wantState)
			}
			gone(t, child)
		})
	}
}

func TestClient_Ended(t *testing.T) {
	ctx := testContext(t)
	g := newRegistry(quiet())
	at := time.Now()
	g.now = func() time.Time { return at }
	c := serving(t, os.Getuid(), g)
	r := fed(t, g)
	info := func(id string) *pb.Process {
		t.Helper()
		p, err := c.Info(ctx, &pb.InfoRequest{Process: id})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	if p := info(r.id); p.GetEnded() != nil {
		t.Errorf("running process ended %v, want none", p.GetEnded())
	}
	at = at.Add(time.Minute)
	r.exit(exited(0), nil)
	want := timestamppb.New(at)
	if p := info(r.id); !proto.Equal(p.GetEnded(), want) {
		t.Errorf("info: ended %v, want %v", p.GetEnded(), want)
	}
	l, err := c.List(ctx, &pb.ListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if got := l.GetProcesses()[0].GetEnded(); !proto.Equal(got, want) {
		t.Errorf("list: ended %v, want %v", got, want)
	}
	if p := info("unknown"); p.GetEnded() != nil || p.GetState().GetStatus() != pb.Status_STATUS_LOST {
		t.Errorf("unheld process: got %v, want lost with no time", p)
	}
}

func TestClient_List(t *testing.T) {
	tests := []struct {
		name    string
		spawned []*pb.SpawnRequest // in turn
		want    []*pb.Process      // holder and label alone
	}{
		{
			name: "success - an empty registry lists none",
		},
		{
			name: "success - processes sort by start time, each with its holder and label",
			spawned: []*pb.SpawnRequest{
				{Argv: []string{"true"}, Holder: "wf-b", Label: "make test"},
				{Argv: []string{"true"}, Holder: "wf-a", Label: "go vet"},
				{Argv: []string{"true"}, Holder: "wf-c", Label: "ls"},
			},
			want: []*pb.Process{
				{Holder: "wf-b", Label: "make test"},
				{Holder: "wf-a", Label: "go vet"},
				{Holder: "wf-c", Label: "ls"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			c := serving(t, os.Getuid(), newRegistry(quiet()))
			for _, req := range tt.spawned {
				if _, err := c.Spawn(ctx, req); err != nil {
					t.Fatal(err)
				}
			}
			l, err := c.List(ctx, &pb.ListRequest{})
			if err != nil {
				t.Fatal(err)
			}
			var got []*pb.Process
			for _, p := range l.GetProcesses() {
				got = append(got, &pb.Process{Holder: p.GetHolder(), Label: p.GetLabel()})
			}
			if !slices.EqualFunc(got, tt.want, func(a, b *pb.Process) bool { return proto.Equal(a, b) }) {
				t.Errorf("got %v, want %v", got, tt.want)
			}
		})
	}
}

func TestClient_Fails(t *testing.T) {
	me := os.Getuid()
	list := func(ctx context.Context, c Client) error { _, err := c.List(ctx, &pb.ListRequest{}); return err }
	read := func(ctx context.Context, c Client) error { _, err := c.Read(ctx, &pb.ReadRequest{}); return err }
	tests := []struct {
		name     string
		uid      int       // the UID execd answers
		reply    *pb.Reply // what a server other than execd answers in its place
		call     func(ctx context.Context, c Client) error
		wantCode pb.Code // any error when unspecified
	}{
		{
			name: "error - an address without a scheme",
			uid:  me,
			call: func(ctx context.Context, c Client) error {
				return list(ctx, Client(strings.TrimPrefix(string(c), "unix:")))
			},
		},
		{
			name: "error - a UID other than the client's is refused",
			uid:  me + 1,
			call: list,
		},
		{
			name: "error - a request with no operation",
			uid:  me,
			call: func(ctx context.Context, c Client) error {
				_, err := call(ctx, c, &pb.Request{}, (*pb.Reply).GetList)
				return err
			},
			wantCode: pb.Code_CODE_INVALID_ARGUMENT,
		},
		{
			name:  "error - a reply past the size cap",
			reply: &pb.Reply{Operation: &pb.Reply_Read{Read: &pb.ReadReply{Bytes: make([]byte, maxReply)}}},
			call:  read,
		},
		{
			name:  "error - a read reply past 32 KiB",
			reply: &pb.Reply{Operation: &pb.Reply_Read{Read: &pb.ReadReply{Bytes: make([]byte, maxRead+1)}}},
			call:  read,
		},
		{
			name:  "error - a reply that answers another operation",
			reply: &pb.Reply{Operation: &pb.Reply_Spawn{Spawn: &pb.SpawnReply{Process: "p"}}},
			call:  list,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var c Client
			if tt.reply != nil {
				c = hostile(t, tt.reply)
			} else {
				c = serving(t, tt.uid, newRegistry(quiet()))
			}
			err := tt.call(testContext(t), c)
			if err == nil || code(err) != tt.wantCode {
				t.Fatalf("got %v; want an error, code %s", err, tt.wantCode)
			}
		})
	}
}
