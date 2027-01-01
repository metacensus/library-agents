package agent

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Rule is one check on one tool's calls. Guard builds it.
type Rule struct {
	tool  string
	arg   protoreflect.FullName // the argument type's full name, which Def.Validate holds to its tool's
	check func(Scope, proto.Message) error
}

// Tool is the tool the rule names.
func (r Rule) Tool() string { return r.tool }

// Guard is a Rule on tool. A is the tool's generated argument message, a
// pointer type. check sees each call's decoded arguments and its Scope, after
// Decode and before Call. Nil allows. Any other error refuses, and its message
// is the reason the Agent reads. check answers from scope and args alone: no
// clock, no randomness, no I/O, no process state. Guard panics on an A that is
// an interface type.
func Guard[A proto.Message](tool string, check func(Scope, A) error) Rule {
	if typ := reflect.TypeFor[A](); typ.Kind() == reflect.Interface {
		panic(fmt.Sprintf("guard on %s: %s is an interface type, not a generated message", tool, typ))
	}
	var zero A
	want := zero.ProtoReflect().Descriptor().FullName()
	return Rule{tool: tool, arg: want, check: func(s Scope, args proto.Message) error {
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
	Charter    proto.Message    // a guard sees a copy
	Lease      *sandboxv1.Lease // a guard sees a copy; Mode is the lock held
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

// Read fills into from the Session's key. It returns nil and resets into when
// the key is absent or the Session is nil, and the unmarshal error, with into
// reset, when the key holds another type. A guard that fails closed refuses on
// that error and allows on absence. It cannot write.
func (s Scope) Read(key string, into proto.Message) error {
	proto.Reset(into)
	if s.session == nil {
		return nil
	}
	if err := s.session.load(key, into); err != nil {
		proto.Reset(into)
		return err
	}
	return nil
}

// NewScope is for the Operant's loop and for a guard's own tests. It keeps the
// caller's charter and lease; Check hands each guard copies. session may be
// nil: Load then finds nothing.
func NewScope(operant, workflowID string, charter proto.Message, lease *sandboxv1.Lease, session *Session) Scope {
	return Scope{Operant: operant, WorkflowID: workflowID, Charter: charter, Lease: lease, session: session}
}

// clone is a Scope whose messages no guard's edit can reach.
func (s Scope) clone() Scope {
	s.Charter = proto.Clone(s.Charter)
	s.Lease, _ = proto.Clone(s.Lease).(*sandboxv1.Lease)
	return s
}

// Refuse is a call's refusal, from a guard or from a Tool's Call: a
// non-retryable ApplicationError of type "Refused". The loop answers the call
// with its message as the error output, and the Operant goes on.
func Refuse(format string, a ...any) error {
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(format, a...), "Refused", nil)
}

// providerRefusals are the types of a provider's refusal the Agent may read.
var providerRefusals = []string{"CODE_PERMISSION_DENIED", "CODE_NOT_FOUND", "CODE_INVALID_ARGUMENT", "CODE_FAILED_PRECONDITION"}

// ProviderRefusal is the message of err's first ApplicationError, where it is
// non-retryable, of a type in providerRefusals, and holds neither a URL nor
// any of scopes, verbatim: the refusal of a data call an Agent may read, in a
// staging note or a tool's output alike. Any other error stays with operators.
func ProviderRefusal(err error, scopes []string) (string, bool) {
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || !app.NonRetryable() || !slices.Contains(providerRefusals, app.Type()) {
		return "", false
	}
	why := app.Message()
	if why == "" || strings.Contains(why, "://") || slices.ContainsFunc(scopes, func(s string) bool { return s != "" && strings.Contains(why, s) }) {
		return "", false
	}
	return why, true
}

// Check runs every rule of policy that names tool, each over its own copy of
// args and of scope's messages. Nil when none refuses. Otherwise one Refuse
// whose message is each refusal's reason in policy's order, joined by "; ": read
// it with errors.As to an *ApplicationError and its Message. A rule that
// panics refuses, and so does one built for another type than args's. A zero
// Rule in policy refuses every call.
func Check(policy []Rule, scope Scope, tool string, args proto.Message) error {
	var reasons []string
	for _, r := range policy {
		switch {
		case r.check == nil:
			reasons = append(reasons, "a rule Guard did not build")
		case r.tool == tool:
			if why, refused := attempt(r, scope.clone(), proto.Clone(args)); refused {
				reasons = append(reasons, why)
			}
		}
	}
	if len(reasons) == 0 {
		return nil
	}
	return Refuse("%s", strings.Join(reasons, "; "))
}

// attempt reads the reason inside the recover, so an error whose own methods
// panic refuses too; returned tells a panic(nil) from a return.
func attempt(r Rule, scope Scope, args proto.Message) (why string, refused bool) {
	returned := false
	defer func() {
		if p := recover(); !returned {
			why, refused = fmt.Sprintf("guard panicked: %v", p), true
		}
	}()
	if err := r.check(scope, args); err != nil {
		why, refused = reason(err), true
	}
	returned = true
	return why, refused
}

// reason is a Refuse's message, and any other error's text.
func reason(err error) string {
	if app, ok := err.(*temporal.ApplicationError); ok {
		return app.Message()
	}
	return err.Error()
}
