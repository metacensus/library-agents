package agent

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// CwdKey is the working directory, shared by every toolset that wants it.
const CwdKey = "cwd"

// Session is what a Call sees. Its state is kept in agent.v1.State, through
// continue-as-new.
type Session struct {
	Sandbox *sandboxv1.Handle // the leased sandbox
	state   map[string]*anypb.Any
}

// NewSession keeps its state in state, agent.v1.State's session, which must
// not be nil.
func NewSession(sandbox *sandboxv1.Handle, state map[string]*anypb.Any) *Session {
	return &Session{Sandbox: sandbox, state: state}
}

// Load fills state from key, or resets it when key holds nothing.
func (s *Session) Load(key string, state proto.Message) error {
	held, ok := s.state[key]
	if !ok {
		proto.Reset(state)
		return nil
	}
	return held.UnmarshalTo(state)
}

// Save holds state under key, marshalled deterministically, as history is.
func (s *Session) Save(key string, state proto.Message) error {
	held := &anypb.Any{}
	if err := anypb.MarshalFrom(held, state, proto.MarshalOptions{Deterministic: true}); err != nil {
		return err
	}
	s.state[key] = held
	return nil
}
