package agent

import (
	"errors"
	"fmt"
	"strings"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Rule is one check on one tool's calls. Guard builds it.
type Rule struct {
	tool  string
	check func(Scope, proto.Message) error
}

// Tool is the tool the rule names.
func (r Rule) Tool() string { return r.tool }

// Guard is a Rule on tool. check sees each call's decoded arguments and its
// Scope, after Decode and before Call. Nil allows. Any other error refuses,
// and its message is the reason the Agent reads. check answers from scope and
// args alone: no clock, no randomness, no I/O, no process state.
func Guard[A proto.Message](tool string, check func(Scope, A) error) Rule {
	var zero A
	want := zero.ProtoReflect().Descriptor().FullName()
	return Rule{tool: tool, check: func(s Scope, args proto.Message) error {
		a, ok := args.(A)
		if !ok {
			return fmt.Errorf("guard expects %s, got %s", want, nameOf(args))
		}
		return check(s, a)
	}}
}

func nameOf(m proto.Message) protoreflect.FullName {
	if m == nil {
		return "nil"
	}
	return m.ProtoReflect().Descriptor().FullName()
}

// Scope is what a guard may read: recorded state only.
type Scope struct {
	Operant    string           // the Operant's Name
	WorkflowID string           // the Operant's own workflow
	Charter    proto.Message    // a copy
	Lease      *sandboxv1.Lease // a copy; Mode is the lock held
	session    *Session
}

// Load fills into from the Session's key and reports whether it held one of
// into's type. Otherwise it resets into and answers false. It cannot write.
func (s Scope) Load(key string, into proto.Message) bool {
	proto.Reset(into)
	if s.session == nil {
		return false
	}
	held, ok := s.session.state[key]
	if !ok || held.UnmarshalTo(into) != nil {
		proto.Reset(into)
		return false
	}
	return true
}

// NewScope is for the Operant's loop and for a guard's own tests. session may
// be nil: Load then finds nothing.
func NewScope(operant, workflowID string, charter proto.Message, lease *sandboxv1.Lease, session *Session) Scope {
	return Scope{Operant: operant, WorkflowID: workflowID, Charter: charter, Lease: lease, session: session}
}

// clone is a Scope whose messages no guard's edit can reach.
func (s Scope) clone() Scope {
	if s.Charter != nil {
		s.Charter = proto.Clone(s.Charter)
	}
	if s.Lease != nil {
		s.Lease = proto.Clone(s.Lease).(*sandboxv1.Lease)
	}
	return s
}

// Refuse is a call's refusal, from a guard or from a Tool's Call: a
// non-retryable ApplicationError of type "Refused". The loop answers the call
// with its message as the error output, and the Operant goes on.
func Refuse(format string, a ...any) error {
	return refusal(fmt.Sprintf(format, a...))
}

func refusal(message string) error {
	return temporal.NewNonRetryableApplicationError(message, "Refused", nil)
}

// Check runs every rule of policy that names tool, each over its own copy of
// args and of scope's messages. Nil when none refuses. Otherwise one Refuse
// whose message is each refusal's reason in policy's order, joined by "; ". A
// rule that panics refuses, and so does one built for another type than args's.
func Check(policy []Rule, scope Scope, tool string, args proto.Message) error {
	var reasons []string
	for _, r := range policy {
		if r.check == nil || r.tool != tool {
			continue
		}
		var a proto.Message
		if args != nil {
			a = proto.Clone(args)
		}
		if err := attempt(r, scope.clone(), a); err != nil {
			reasons = append(reasons, reason(err))
		}
	}
	if len(reasons) == 0 {
		return nil
	}
	return refusal(strings.Join(reasons, "; "))
}

func attempt(r Rule, scope Scope, args proto.Message) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("guard panicked: %v", p)
		}
	}()
	return r.check(scope, args)
}

// reason is an error's text without the ApplicationError's wrapping.
func reason(err error) string {
	var app *temporal.ApplicationError
	if errors.As(err, &app) {
		return app.Message()
	}
	return err.Error()
}
