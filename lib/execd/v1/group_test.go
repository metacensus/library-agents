package execd

import (
	"fmt"
	"os"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	pb "github.com/metacensus/library-agents/gen/execd/v1"
)

func TestClient_GroupPastExit(t *testing.T) {
	tests := []struct {
		name        string
		stdin       pb.Stdin
		command     string // its last command runs on in the background as the leader exits
		timeout     time.Duration
		emptied     bool
		signal      string
		wantSignals int
	}{
		{
			name:        "success - a signal to an exited process ends a child it left running",
			command:     "sleep 30",
			signal:      "SIGTERM",
			wantSignals: 1,
		},
		{
			name:        "success - a signal to an exited pty process ends a child it left running",
			stdin:       pb.Stdin_STDIN_PTY,
			command:     "trap '' HUP; sleep 30",
			signal:      "SIGTERM",
			wantSignals: 1,
		},
		{
			name:        "success - a timeout ends a child though its leader exited first",
			command:     "sleep 30",
			timeout:     500 * time.Millisecond,
			wantSignals: 1,
		},
		{
			name:    "success - a pipe's stdin closes when its leader exits, though a child reads it",
			stdin:   pb.Stdin_STDIN_PIPE,
			command: "exec 3<&0; (cat <&3; sleep 0.5)",
			emptied: true,
		},
		{
			name:    "success - a signal to a process whose group has emptied sends nothing and returns its state",
			command: "sleep 0.5",
			emptied: true,
			signal:  "SIGTERM",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testContext(t)
			g := newRegistry(quiet())
			signals := 0
			g.kill = func(pid int, sig syscall.Signal) error { signals++; return syscall.Kill(pid, sig) }
			c := serving(t, os.Getuid(), g)
			req := sh(tt.command + " >/dev/null 2>&1 & echo $$ $!")
			req.Stdin = tt.stdin
			if tt.timeout > 0 {
				req.Timeout = durationpb.New(tt.timeout)
			}
			p, err := c.Spawn(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			out, state := readAll(t, ctx, c, p.GetProcess())
			var leader, child int
			if _, err := fmt.Sscan(string(out), &leader, &child); err != nil || !proto.Equal(state, exited(0)) {
				t.Fatalf("got %q, %v; want two PIDs and %v", out, state, exited(0))
			}
			if syscall.Kill(leader, 0) != nil {
				t.Fatalf("leader %d reaped while child %d runs", leader, child)
			}
			if tt.emptied {
				gone(t, child)
				gone(t, leader)
			}
			if tt.signal != "" {
				got, err := c.Signal(ctx, &pb.SignalRequest{Process: p.GetProcess(), Signal: tt.signal})
				assertReply(t, got, err, pb.Code_CODE_UNSPECIFIED, exited(0))
			}
			gone(t, child)
			gone(t, leader)
			info, err := c.Info(ctx, &pb.InfoRequest{Process: p.GetProcess()})
			assertReply(t, info.GetState(), err, pb.Code_CODE_UNSPECIFIED, exited(0))
			g.mu.Lock()
			defer g.mu.Unlock()
			if signals != tt.wantSignals {
				t.Errorf("sent %d group signals, want %d", signals, tt.wantSignals)
			}
		})
	}
}

func TestClient_SpawnStopped(t *testing.T) {
	ctx := testContext(t)
	c := serving(t, os.Getuid(), newRegistry(quiet()))
	p, err := c.Spawn(ctx, sh("kill -STOP $$; echo continued"))
	if err != nil {
		t.Fatal(err)
	}
	held, err := c.Read(ctx, &pb.ReadRequest{Process: p.GetProcess(), Wait: durationpb.New(200 * time.Millisecond)})
	if err != nil || held.GetState().GetStatus() != pb.Status_STATUS_RUNNING {
		t.Fatalf("got %v, %v; want the stopped process running", held, err)
	}
	if _, err := c.Signal(ctx, &pb.SignalRequest{Process: p.GetProcess(), Signal: "SIGCONT"}); err != nil {
		t.Fatal(err)
	}
	want := &pb.State{Status: pb.Status_STATUS_EXITED, Reason: pb.Reason_REASON_STOP}
	if out, state := readAll(t, ctx, c, p.GetProcess()); string(out) != "continued\n" || !proto.Equal(state, want) {
		t.Errorf("got %q, %v; want %q, %v", out, state, "continued\n", want)
	}
}
