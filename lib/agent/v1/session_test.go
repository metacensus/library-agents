package agent

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

func TestSession_Load(t *testing.T) {
	held, err := anypb.New(&agentv1.WorkingDirectory{Path: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		state   map[string]*anypb.Any
		into    proto.Message
		want    proto.Message
		wantErr string
	}{
		{name: "error - a key holding another type", state: map[string]*anypb.Any{CwdKey: held}, into: &agentv1.Cursors{}, wantErr: "mismatch"},
		{name: "success - a key holding nothing resets", state: map[string]*anypb.Any{}, into: &agentv1.WorkingDirectory{Path: "stale"}, want: &agentv1.WorkingDirectory{}},
		{name: "success - a key held", state: map[string]*anypb.Any{CwdKey: held}, into: &agentv1.WorkingDirectory{Path: "stale"}, want: &agentv1.WorkingDirectory{Path: "/work"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := NewSession(nil, tt.state).Load(CwdKey, tt.into)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("want error containing %q, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil || !proto.Equal(tt.into, tt.want) {
				t.Fatalf("loaded %v, %v; want %v", tt.into, err, tt.want)
			}
		})
	}
}

func TestSession_Save(t *testing.T) {
	state := map[string]*anypb.Any{}
	s := NewSession(nil, state)
	cursors := &agentv1.Cursors{Cursors: map[string]int64{"p1": 3, "p2": 9, "p3": 1}}
	if err := s.Save("command", cursors); err != nil {
		t.Fatal(err)
	}
	first := state["command"].GetValue()
	for range 10 {
		if err := s.Save("command", cursors); err != nil {
			t.Fatal(err)
		}
		if string(state["command"].GetValue()) != string(first) {
			t.Fatal("a map saved twice marshals two ways")
		}
	}
	got := &agentv1.Cursors{}
	if err := s.Load("command", got); err != nil || !proto.Equal(got, cursors) {
		t.Fatalf("loaded %v, %v; want %v", got, err, cursors)
	}
}

// A key under operant/ is the Operant's own: no Tool reads or writes it, and
// what the Operant keeps there stands.
func TestSession_operantKeys(t *testing.T) {
	held, err := anypb.New(&agentv1.WorkingDirectory{Path: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	state := map[string]*anypb.Any{"operant/ledger": held}
	s := NewSession(nil, state)
	tests := []struct {
		name string
		err  error
	}{
		{name: "error - Load refuses operant/ledger", err: s.Load("operant/ledger", &agentv1.WorkingDirectory{})},
		{name: "error - Save refuses operant/ledger", err: s.Save("operant/ledger", &agentv1.WorkingDirectory{Path: "/forged"})},
		{name: "error - Save refuses any key under operant/", err: s.Save("operant/new", &agentv1.WorkingDirectory{})},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.err == nil || !strings.Contains(tt.err.Error(), "the Operant's own") {
				t.Fatalf("want the key refused, got %v", tt.err)
			}
		})
	}
	if len(state) != 1 || state["operant/ledger"] != held {
		t.Errorf("the Session holds %v, want only what the Operant kept", state)
	}
	if !NewScope("op", "wf", nil, nil, s).Load("operant/ledger", &agentv1.WorkingDirectory{}) {
		t.Error("a guard's Scope does not read the Operant's key")
	}
}
