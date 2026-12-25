package execd

import (
	"bytes"
	"errors"
	"io"
	"log"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/execd/v1"
)

var errSeam = errors.New("seam failed")

func faulted(code int32) *pb.State { return &pb.State{Status: pb.Status_STATUS_FAULTED, Exit: code} }

func TestClient_Faults(t *testing.T) {
	tests := []struct {
		name      string
		command   string
		stdin     pb.Stdin
		seam      func(g *registry)
		wantOut   string
		wantState *pb.State
		wantLog   string // empty: no fault logged
	}{
		{
			name:      "error - a failed wait faults the process, never signals it",
			command:   "echo out",
			seam:      func(g *registry) { g.waitid = func(int, *siginfo, int) (int32, error) { return 0, syscall.ECHILD } },
			wantOut:   "out\n",
			wantState: faulted(0),
			wantLog:   syscall.ECHILD.Error(),
		},
		{
			name:    "error - a wait that reports neither exit nor signal faults the process",
			command: "echo out",
			seam: func(g *registry) {
				g.waitid = func(int, *siginfo, int) (int32, error) { return 4, nil } // CLD_TRAPPED
			},
			wantOut:   "out\n",
			wantState: faulted(0),
			wantLog:   "code 4",
		},
		{
			name:      "error - a failed copy of its output faults the process, keeping its exit code",
			command:   "echo out; exit 3",
			seam:      func(g *registry) { g.copy = copyFailing(errSeam) },
			wantOut:   "out\n",
			wantState: faulted(3),
			wantLog:   errSeam.Error(),
		},
		{
			name:      "error - EIO from a pipe faults the process",
			command:   "echo out; exit 3",
			seam:      func(g *registry) { g.copy = copyFailing(syscall.EIO) },
			wantOut:   "out\n",
			wantState: faulted(3),
			wantLog:   syscall.EIO.Error(),
		},
		{
			name:      "success - EIO from a terminal ends its output",
			command:   "echo out; exit 3",
			stdin:     pb.Stdin_STDIN_PTY,
			seam:      func(g *registry) { g.copy = copyFailing(syscall.EIO) },
			wantOut:   "out\r\n",
			wantState: exited(3),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			logs := logged(t)
			g := newRegistry()
			tt.seam(g)
			c := serving(t, os.Getuid(), g)
			req := sh(tt.command)
			req.Stdin = tt.stdin
			p, err := c.Spawn(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			if out, state := readAll(t, ctx, c, p.GetProcess()); string(out) != tt.wantOut || !proto.Equal(state, tt.wantState) {
				t.Errorf("got %q, %v; want %q, %v", out, state, tt.wantOut, tt.wantState)
			}
			got := logs.String()
			if tt.wantLog == "" && strings.Contains(got, "execd: process") || !strings.Contains(got, tt.wantLog) {
				t.Errorf("logged %q, want %q", got, tt.wantLog)
			}
		})
	}
}

// copyFailing copies all of src, then fails with err.
func copyFailing(err error) func(io.Writer, io.Reader) (int64, error) {
	return func(dst io.Writer, src io.Reader) (int64, error) {
		n, _ := io.Copy(dst, src) //nolint:errcheck // the fault replaces whatever the copy returns
		return n, err
	}
}

func TestClient_EndIsFinal(t *testing.T) {
	tests := []struct {
		name    string
		reap    error
		table   error // what a read of the process table returns until the test clears it
		wantLog string
	}{
		{name: "success - an end with no fault after it"},
		{name: "error - a failed reap after the end is logged", reap: errSeam, wantLog: "reap: " + errSeam.Error()},
		{
			name:    "error - a failed read of the process table after the end is logged, the group held",
			table:   errSeam,
			wantLog: "read the process table: " + errSeam.Error(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			logs := logged(t)
			g := newRegistry()
			var failing atomic.Bool
			failing.Store(tt.table != nil)
			t.Cleanup(func() { failing.Store(false) })
			g.groupRuns = func(pgid int) (bool, error) {
				if failing.Load() {
					return false, tt.table
				}
				return groupRuns(pgid)
			}
			reaped := make(chan struct{})
			g.wait = func(cmd *exec.Cmd) error {
				defer close(reaped)
				return either(tt.reap, cmd.Wait())
			}
			c := serving(t, os.Getuid(), g)
			p, err := c.Spawn(ctx, sh("exit 3"))
			if err != nil {
				t.Fatal(err)
			}
			if _, end := readAll(t, ctx, c, p.GetProcess()); !proto.Equal(end, exited(3)) {
				t.Fatalf("end %v, want %v", end, exited(3))
			}
			if tt.table != nil {
				eventually(t, func() bool { return strings.Contains(logs.String(), tt.wantLog) })
				got, err := c.Signal(ctx, &pb.SignalRequest{Process: p.GetProcess(), Signal: "SIGTERM"})
				assertReply(t, got, err, pb.Code_CODE_UNSPECIFIED, exited(3))
				if held(g, p.GetProcess()) == 0 {
					t.Error("released the group while the process table failed")
				}
				failing.Store(false)
			}
			<-reaped
			if held(g, p.GetProcess()) != 0 {
				t.Error("held the group after the process table showed it ended")
			}
			info, err := c.Info(ctx, &pb.InfoRequest{Process: p.GetProcess()})
			assertReply(t, info.GetState(), err, pb.Code_CODE_UNSPECIFIED, exited(3))
			// The reap is logged after the seam returns, so the line is waited for.
			eventually(t, func() bool { return strings.Contains(logs.String(), tt.wantLog) })
		})
	}
}

// either is seam where set, call otherwise.
func either(seam, call error) error {
	if seam != nil {
		return seam
	}
	return call
}

// held is the group process still holds to signal, 0 for none.
func held(g *registry, process string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.records[process].pgid
}

// logged captures the log until the test ends.
func logged(t *testing.T) *lockedBuffer {
	t.Helper()
	b := &lockedBuffer{}
	log.SetOutput(b)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return b
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition never held")
		}
	}
}
