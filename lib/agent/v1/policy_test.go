package agent

import (
	"cmp"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func refuseWith(tool, reason string) Rule {
	return Guard(tool, func(Scope, *agentv1.WorkingDirectory) error { return Refuse("%s", reason) })
}

func TestCheck(t *testing.T) {
	allow := Guard("write", func(Scope, *agentv1.WorkingDirectory) error { return nil })
	tests := []struct {
		name   string
		policy []Rule
		want   string // empty allows
	}{
		{name: "success - no rule", policy: nil},
		{name: "success - one rule allowing", policy: []Rule{allow}},
		{name: "success - a rule for another tool", policy: []Rule{refuseWith("read", "no")}},
		{name: "refused - one rule refusing", policy: []Rule{refuseWith("write", "not here")}, want: "not here"},
		{name: "refused - two rules refusing, in order", policy: []Rule{refuseWith("write", "first"), allow, refuseWith("write", "second")}, want: "first; second"},
		{name: "refused - a zero rule refuses every call", policy: []Rule{{}}, want: "a rule Guard did not build"},
		{name: "refused - a wrapped error keeps its text", policy: []Rule{Guard("write", func(Scope, *agentv1.WorkingDirectory) error { return fmt.Errorf("wrapped: %w", Refuse("inner")) })}, want: "wrapped: inner (type: Refused, retryable: false)"},
		{name: "refused - a typed nil error refuses", policy: []Rule{Guard("write", func(Scope, *agentv1.WorkingDirectory) error { var e *temporal.ApplicationError; return e })}, want: "guard panicked: runtime error: invalid memory address or nil pointer dereference"},
		{name: "refused - any error refuses", policy: []Rule{Guard("write", func(Scope, *agentv1.WorkingDirectory) error { return errors.New("plain") })}, want: "plain"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Check(tt.policy, Scope{}, "write", &agentv1.WorkingDirectory{Path: "/w"})
			if tt.want == "" {
				if err != nil {
					t.Fatalf("want nil, got %v", err)
				}
				return
			}
			var app *temporal.ApplicationError
			if !errors.As(err, &app) || app.Message() != tt.want || app.Type() != "Refused" {
				t.Fatalf("want a Refused %q, got %v", tt.want, err)
			}
		})
	}
}

func TestGuard(t *testing.T) {
	charter := &agentv1.Task{Scope: "mine"}
	lease := &sandboxv1.Lease{SandboxId: "sb"}
	args := &agentv1.WorkingDirectory{Path: "/w"}
	scope := NewScope("op", "wf", charter, lease, nil)
	tests := []struct {
		name   string
		policy []Rule
		args   proto.Message
		want   string
	}{
		{name: "refused - panic(nil)", policy: []Rule{Guard("t", func(Scope, *agentv1.WorkingDirectory) error { panic(nil) })}, args: args, want: "guard panicked: runtime error: panic called with nil argument"},
		{name: "refused - panic", policy: []Rule{Guard("t", func(Scope, *agentv1.WorkingDirectory) error { panic("boom") })}, args: args, want: "guard panicked: boom"},
		{name: "refused - a rule for another type", policy: []Rule{Guard("t", func(Scope, *agentv1.Cursors) error { return nil })}, args: args, want: "guard expects agent.v1.Cursors, got agent.v1.WorkingDirectory"},
		{name: "refused - no arguments", policy: []Rule{Guard("t", func(Scope, *agentv1.Cursors) error { return nil })}, want: "guard expects agent.v1.Cursors, got nil"},
		{name: "success - edits reach no one", policy: []Rule{
			Guard("t", func(s Scope, a *agentv1.WorkingDirectory) error {
				a.Path = "/edited"
				s.Charter.(*agentv1.Task).Scope = "edited"
				s.Lease.SandboxId = "edited"
				return nil
			}),
			Guard("t", func(s Scope, a *agentv1.WorkingDirectory) error {
				if a.GetPath() != "/w" || s.Charter.(*agentv1.Task).GetScope() != "mine" || s.Lease.GetSandboxId() != "sb" {
					return Refuse("saw another rule's edit")
				}
				return nil
			}),
		}, args: args},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Check(tt.policy, scope, "t", tt.args)
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || reason(err) != tt.want) {
				t.Fatalf("want %q, got %v", tt.want, err)
			}
			if args.GetPath() != "/w" || charter.GetScope() != "mine" || lease.GetSandboxId() != "sb" {
				t.Fatalf("the caller's messages changed: %v %v %v", args, charter, lease)
			}
		})
	}
}

func TestGuard_interface(t *testing.T) {
	defer func() {
		if got := recover(); got != "guard on write: protoreflect.ProtoMessage is an interface type, not a generated message" {
			t.Errorf("recovered %v", got)
		}
	}()
	Guard("write", func(Scope, proto.Message) error { return nil })
}

func TestScope(t *testing.T) {
	held, err := anypb.New(&agentv1.WorkingDirectory{Path: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	state := map[string]*anypb.Any{CwdKey: held}
	scope := NewScope("op", "wf", nil, nil, NewSession(nil, state))
	tests := []struct {
		name  string
		scope Scope
		key   string
		into  proto.Message
		ok    bool
		want  proto.Message
	}{
		{name: "success - a key saved", scope: scope, key: CwdKey, into: &agentv1.WorkingDirectory{Path: "stale"}, ok: true, want: &agentv1.WorkingDirectory{Path: "/work"}},
		{name: "success - an absent key", scope: scope, key: "none", into: &agentv1.WorkingDirectory{Path: "stale"}, want: &agentv1.WorkingDirectory{}},
		{name: "success - a key holding another type", scope: scope, key: CwdKey, into: &agentv1.Cursors{Cursors: map[string]int64{"a": 1}}, want: &agentv1.Cursors{}},
		{name: "success - no session", scope: NewScope("op", "wf", nil, nil, nil), key: CwdKey, into: &agentv1.WorkingDirectory{Path: "stale"}, want: &agentv1.WorkingDirectory{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if ok := tt.scope.Load(tt.key, tt.into); ok != tt.ok || !proto.Equal(tt.into, tt.want) {
				t.Fatalf("Load = %v, %v; want %v, %v", ok, tt.into, tt.ok, tt.want)
			}
		})
	}
	t.Run("success - a load leaves the Session as it was", func(t *testing.T) {
		into := &agentv1.WorkingDirectory{}
		scope.Load(CwdKey, into)
		into.Path = "/edited"
		var again agentv1.WorkingDirectory
		if err := NewSession(nil, state).Load(CwdKey, &again); err != nil || again.GetPath() != "/work" || len(state) != 1 {
			t.Fatalf("session changed: %v %v", &again, err)
		}
	})
	t.Run("success - a guard reads a key a Session saved", func(t *testing.T) {
		s := NewSession(nil, map[string]*anypb.Any{})
		if err := s.Save(CwdKey, &agentv1.WorkingDirectory{Path: "/saved"}); err != nil {
			t.Fatal(err)
		}
		var got agentv1.WorkingDirectory
		if !NewScope("", "", nil, nil, s).Load(CwdKey, &got) || got.GetPath() != "/saved" {
			t.Fatalf("got %v", &got)
		}
	})
}

func TestRefuse(t *testing.T) {
	err := Refuse("write only under %s (%d)", "/w", 2)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) {
		t.Fatalf("got %T", err)
	}
	if app.Message() != "write only under /w (2)" || app.Type() != "Refused" || !app.NonRetryable() {
		t.Fatalf("got %q, %q, non-retryable %v", app.Message(), app.Type(), app.NonRetryable())
	}
}

func TestRule_Tool(t *testing.T) {
	if got := refuseWith("write", "x").Tool(); got != "write" {
		t.Fatalf("got %q", got)
	}
}

func TestNewScope(t *testing.T) {
	charter, lease := &agentv1.Task{}, &sandboxv1.Lease{}
	s := NewScope("op", "wf", charter, lease, nil)
	if s.Operant != "op" || s.WorkflowID != "wf" || s.Charter != proto.Message(charter) || s.Lease != lease {
		t.Fatalf("got %+v", s)
	}
	var fields []string
	for f := range reflect.TypeFor[Scope]().Fields() {
		if f.IsExported() {
			fields = append(fields, f.Name)
		}
	}
	if !reflect.DeepEqual(fields, []string{"Operant", "WorkflowID", "Charter", "Lease"}) || reflect.TypeFor[Scope]().NumMethod() != 2 {
		t.Fatalf("Scope exposes %v and %d methods; it is read-only", fields, reflect.TypeFor[Scope]().NumMethod())
	}
}

func TestScope_Load_corrupt(t *testing.T) {
	bad := &anypb.Any{TypeUrl: "type.googleapis.com/agent.v1.WorkingDirectory", Value: []byte{0xff}}
	scope := NewScope("", "", nil, nil, NewSession(nil, map[string]*anypb.Any{CwdKey: bad}))
	into := &agentv1.WorkingDirectory{Path: "stale"}
	if scope.Load(CwdKey, into) || into.GetPath() != "" {
		t.Fatalf("got %v", into)
	}
}

func TestScope_Read(t *testing.T) {
	held := func(m proto.Message) *Session {
		s := NewSession(nil, map[string]*anypb.Any{})
		if err := s.Save("k", m); err != nil {
			t.Fatal(err)
		}
		return s
	}
	// operantHeld is a Session holding m under operant/k, as the Operant writes its own keys.
	operantHeld := func(m proto.Message) *Session {
		a, err := anypb.New(m)
		if err != nil {
			t.Fatal(err)
		}
		return NewSession(nil, map[string]*anypb.Any{"operant/k": a})
	}
	tests := []struct {
		name    string
		key     string // "k" when empty
		session *Session
		want    string
		wantErr bool
	}{
		{name: "success - an absent key resets into", session: NewSession(nil, map[string]*anypb.Any{})},
		{name: "success - a key of into's type fills it", session: held(&agentv1.WorkingDirectory{Path: "/w"}), want: "/w"},
		{name: "error - a key of another type resets into", session: held(&agentv1.Task{Scope: "x"}), wantErr: true},
		{name: "success - a nil session reads as absent", session: nil},
		{name: "success - a key under operant/, the Operant's own, fills it", key: "operant/k", session: operantHeld(&agentv1.WorkingDirectory{Path: "/o"}), want: "/o"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			into := &agentv1.WorkingDirectory{Path: "stale"}
			err := NewScope("op", "wf", nil, nil, tt.session).Read(cmp.Or(tt.key, "k"), into)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if into.GetPath() != tt.want {
				t.Errorf("into.Path = %q, want %q", into.GetPath(), tt.want)
			}
		})
	}
}
