package execd

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/execd/v1"
)

var errSeam = errors.New("seam failed")

func faulted() *pb.State { return &pb.State{Status: pb.Status_STATUS_FAULTED} }

func TestClient_Faults(t *testing.T) {
	tests := []struct {
		name      string
		command   string
		seam      func(g *registry)
		wantOut   string
		wantFault error
	}{
		{
			name:      "error - a failed wait faults the process, never signals it",
			command:   "echo out",
			seam:      func(g *registry) { g.waitid = func(int, *siginfo, int) (int32, error) { return 0, syscall.ECHILD } },
			wantOut:   "out\n",
			wantFault: syscall.ECHILD,
		},
		{
			name:    "error - a wait that reports neither exit nor signal faults the process",
			command: "echo out",
			seam: func(g *registry) {
				g.waitid = func(int, *siginfo, int) (int32, error) { return 4, nil } // CLD_TRAPPED
			},
			wantOut: "out\n",
		},
		{
			name:    "error - a failed copy of its output faults the process",
			command: "echo out",
			seam: func(g *registry) {
				g.copy = func(dst io.Writer, src io.Reader) (int64, error) {
					n, _ := io.Copy(dst, src)
					return n, errSeam
				}
			},
			wantOut:   "out\n",
			wantFault: errSeam,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			g := newRegistry()
			tt.seam(g)
			c := serving(t, os.Getuid(), g)
			p, err := c.Spawn(ctx, sh(tt.command))
			if err != nil {
				t.Fatal(err)
			}
			if out, state := readAll(t, ctx, c, p.GetProcess()); string(out) != tt.wantOut || !proto.Equal(state, faulted()) {
				t.Errorf("got %q, %v; want %q, %v", out, state, tt.wantOut, faulted())
			}
			if got := fault(g, p.GetProcess()); got == nil || tt.wantFault != nil && !errors.Is(got, tt.wantFault) {
				t.Errorf("recorded %v, want %v", got, tt.wantFault)
			}
		})
	}
}

func TestClient_ReapFaults(t *testing.T) {
	tests := []struct {
		name      string
		command   string
		reap      error
		wantState *pb.State
	}{
		{name: "success - a reaped exit code is no fault", command: "exit 3", wantState: exited(3)},
		{name: "error - a failed reap faults an exited process", command: "exit 0", reap: errSeam, wantState: faulted()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			g := newRegistry()
			reaped := make(chan struct{})
			g.wait = func(cmd *exec.Cmd) error {
				defer close(reaped)
				return either(tt.reap, cmd.Wait())
			}
			c := serving(t, os.Getuid(), g)
			p, err := c.Spawn(ctx, sh(tt.command))
			if err != nil {
				t.Fatal(err)
			}
			<-reaped
			info, err := c.Info(ctx, &pb.InfoRequest{Process: p.GetProcess()})
			assertReply(t, info.GetState(), err, pb.Code_CODE_UNSPECIFIED, tt.wantState)
			if got := fault(g, p.GetProcess()); !errors.Is(got, tt.reap) {
				t.Errorf("recorded %v, want %v", got, tt.reap)
			}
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

func TestClient_GroupReadFails(t *testing.T) {
	ctx := testContext(t)
	g := newRegistry()
	var failing atomic.Bool
	failing.Store(true)
	t.Cleanup(func() { failing.Store(false) })
	g.groupRuns = func(pgid int) (bool, error) {
		if failing.Load() {
			return false, errSeam
		}
		return groupRuns(pgid)
	}
	signals := 0
	g.kill = func(int, syscall.Signal) error { signals++; return nil }
	c := serving(t, os.Getuid(), g)
	p, err := c.Spawn(ctx, sh("exit 0"))
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return proto.Equal(state(g, p.GetProcess()), faulted()) })
	got, err := c.Signal(ctx, &pb.SignalRequest{Process: p.GetProcess(), Signal: "SIGTERM"})
	assertReply(t, got, err, pb.Code_CODE_UNSPECIFIED, faulted())
	g.mu.Lock()
	held := signals
	g.mu.Unlock()
	if held != 1 {
		t.Errorf("sent %d group signals while the process table failed, want 1", held)
	}
	if got := fault(g, p.GetProcess()); !errors.Is(got, errSeam) {
		t.Errorf("recorded %v, want %v", got, errSeam)
	}
	failing.Store(false)
	eventually(t, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.records[p.GetProcess()].pgid == 0
	})
	if got := state(g, p.GetProcess()); !proto.Equal(got, faulted()) {
		t.Errorf("released group: got %v, want %v", got, faulted())
	}
}

func fault(g *registry, process string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.records[process].fault
}

func state(g *registry, process string) *pb.State {
	g.mu.Lock()
	defer g.mu.Unlock()
	return proto.CloneOf(g.records[process].state)
}

func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("condition never held")
		}
	}
}
