package agent

import (
	"fmt"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/toolset"
)

// CwdKey is the working directory, shared by every toolset that wants it.
const CwdKey = toolset.CwdKey

// Session is what a Call sees. Its state is kept in agent.v1.State, through
// continue-as-new, and cleared on a new sandbox but for the Operant's own
// keys. A toolset keeps its own under its name.
type Session struct {
	Sandbox *sandboxv1.Handle
	// Provider and Model are the Agent's; an empty Provider is anthropic.
	Provider, Model string
	// Context is the Agent's messages its workflow holds: every answer given
	// so far, or, once the Agent keeps a transcript, those since its last
	// model call.
	Context *agentv1.Context
	// Transcribed is the base64 bytes of the images the Agent's transcript
	// holds, which Context does not.
	Transcribed int
	state       map[string]*anypb.Any
}

// NewSession's state must not be nil.
func NewSession(sandbox *sandboxv1.Handle, state map[string]*anypb.Any) *Session {
	return &Session{Sandbox: sandbox, state: state}
}

// Load fills state from key, or resets it when key holds nothing. It refuses
// a key under operant/, the Operant's own.
func (s *Session) Load(key string, state proto.Message) error {
	if err := own(key); err != nil {
		return err
	}
	return s.load(key, state)
}

func (s *Session) load(key string, state proto.Message) error {
	held, ok := s.state[key]
	if !ok {
		proto.Reset(state)
		return nil
	}
	return held.UnmarshalTo(state)
}

// Save refuses a key under operant/, the Operant's own.
func (s *Session) Save(key string, state proto.Message) error {
	if err := own(key); err != nil {
		return err
	}
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, state, proto.MarshalOptions{Deterministic: true}); err != nil {
		return err
	}
	s.state[key] = held
	return nil
}

// own refuses a key the Operant keeps for itself.
func own(key string) error {
	if strings.HasPrefix(key, toolset.OperantPrefix) {
		return fmt.Errorf("session key %q is the Operant's own", key)
	}
	return nil
}
