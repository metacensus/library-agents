//go:build integration

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"sync"
	"testing"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

// Reply calls tool, or finish when tool is empty.
type Reply struct {
	tool  string
	input map[string]any
	next  bool
	idle  bool
	pause *Pause
}

func Idle() Reply {
	return Reply{idle: true}
}

// With sets key in the call's input; on Done, in finish's, beside its Output.
func (r Reply) With(key string, value any) Reply {
	input := maps.Clone(r.input)
	if input == nil {
		input = map[string]any{}
	}
	input[key] = value
	r.input = input
	return r
}

// At holds the model's call for r at p until p resumes.
func (r Reply) At(p *Pause) Reply {
	r.pause = p
	return r
}

// Pause holds a scripted call, so a test reads what stands while it is made.
type Pause struct {
	reached, resumed chan struct{}
	reach, resume    func()
}

// NewPause is a Pause that resumes, at the latest, as the test ends.
func NewPause(t *testing.T) *Pause {
	p := &Pause{reached: make(chan struct{}), resumed: make(chan struct{})}
	p.reach = sync.OnceFunc(func() { close(p.reached) })
	p.resume = sync.OnceFunc(func() { close(p.resumed) })
	t.Cleanup(p.resume)
	return p
}

// Reached waits for the model's call held at p.
func (p *Pause) Reached(t *testing.T) {
	t.Helper()
	select {
	case <-p.reached:
	case <-time.After(WaitLimit):
		t.Fatalf("no call reached the pause within %s", WaitLimit)
	}
}

// Resume lets the call held at p answer.
func (p *Pause) Resume() {
	p.resume()
}

// wait holds a call until p resumes or ctx ends.
func (p *Pause) wait(ctx context.Context) error {
	p.reach()
	select {
	case <-p.resumed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

var nextOutput = regexp.MustCompile(`next: output\(process: "([^"]+)"`)

// stepText is the Output of step's finish, counted from 0.
func stepText(step int) string {
	return fmt.Sprintf("step %d", step)
}

func (r Reply) output(c *agentv1.Context, step int) (*agentv1.CallModelOutput, error) {
	if r.idle {
		return &agentv1.CallModelOutput{Reply: &agentv1.Message{Role: "assistant", Content: "Nothing to do until more arrives."}}, nil
	}
	if r.tool == "" {
		input := map[string]any{"output": map[string]any{"text": stepText(step)}}
		maps.Copy(input, r.input)
		r = Reply{tool: "finish", input: input}
	}
	if r.next {
		var latest *agentv1.ToolOutput
		for _, m := range c.GetMessages() {
			for _, out := range m.GetToolOutputs() {
				latest = out
			}
		}
		_, status := Cut(latest)
		named := nextOutput.FindStringSubmatch(status)
		if named == nil {
			return nil, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("the latest tool output names no process for %s: %q", r.tool, status), "Unscripted", nil)
		}
		r = r.With("process", named[1])
	}
	input, err := json.Marshal(r.input)
	if err != nil {
		return nil, err
	}
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{
		Role: "assistant", ToolCalls: []*agentv1.ToolCall{{Name: r.tool, Input: string(input)}},
	}}, nil
}

// stub is the scripted model, served as provider scripted. It answers only
// the key the harness wrote to that provider's key file.
type stub struct {
	key string
	mu  sync.Mutex
	// scripts and contexts are keyed by the scripted workflow's ID.
	scripts map[string][]Reply
	// contexts holds each script's last context, as the model read it.
	contexts map[string]*agentv1.Context
}

func (s *stub) register(t *testing.T, id string, replies []Reply) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.scripts[id]; ok {
		t.Fatalf("%q is already scripted", id)
	}
	s.scripts[id] = replies
	t.Cleanup(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.scripts, id)
		delete(s.contexts, id)
	})
}

func (s *stub) last(id string) *agentv1.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.contexts[id]
}

func (s *stub) Name() string { return "scripted" }

func (s *stub) CallModel(ctx context.Context, key string, req *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	if key != s.key {
		return nil, temporal.NewNonRetryableApplicationError("the model was given a key not in its key file", "WrongKey", nil)
	}
	id, replies := activity.GetInfo(ctx).WorkflowExecution.ID, 0
	for _, m := range req.GetContext().GetMessages() {
		if m.GetRole() == "assistant" {
			replies++
		}
	}

	s.mu.Lock()
	script, ok := s.scripts[id]
	if ok {
		s.contexts[id] = req.GetContext()
	}
	s.mu.Unlock()
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("no script is registered for %q", id), "Unscripted", nil)
	}
	if replies >= len(script) {
		return nil, temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("the model was called after the script's %d replies", len(script)), "Unscripted", nil)
	}
	if p := script[replies].pause; p != nil {
		if err := p.wait(ctx); err != nil {
			return nil, err
		}
	}
	step := 0
	for _, r := range script[:replies] {
		if r.tool == "" && !r.idle {
			step++
		}
	}
	out, err := script[replies].output(req.GetContext(), step)
	if out != nil {
		out.Usage = stubUsage()
	}
	return out, err
}

// stubUsage is what each scripted call reports.
func stubUsage() *agentv1.Usage {
	return &agentv1.Usage{InputTokens: 100, CacheCreationInputTokens: 10, CacheReadInputTokens: 1000, OutputTokens: 20}
}
