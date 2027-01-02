package agent

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// echo keeps what it is sent, and replies with how many calls it has had, or fails.
type echo struct {
	fail error
	sent []*agentv1.CallModelInput
}

func (e *echo) CallModel(_ context.Context, in *agentv1.CallModelInput) (*agentv1.CallModelOutput, error) {
	e.sent = append(e.sent, in)
	if e.fail != nil {
		return nil, e.fail
	}
	return &agentv1.CallModelOutput{Reply: &agentv1.Message{Role: "assistant", Content: fmt.Sprint(len(e.sent))}, Usage: &agentv1.Usage{OutputTokens: 1}}, nil
}

func msg(role, content string) *agentv1.Message {
	return &agentv1.Message{Role: role, Content: content}
}

func TestTranscribed_CallModel(t *testing.T) {
	ctx := t.Context()
	mem := transcript.NewMemory()
	tr := transcript.New(mem)
	provider := &echo{}
	models := Transcribed(provider, tr)
	tools := &agentv1.Tools{Tools: []*agentv1.Tool{{Name: "read"}}}

	first, err := models.CallModel(ctx, &agentv1.CallModelInput{Provider: "p", Model: "m", Tools: tools,
		Transcript: transcript.FirstRef("wf", "run"), Append: []*agentv1.Message{msg("system", "s"), msg("user", "u")}})
	if err != nil {
		t.Fatal(err)
	}
	if got := first.GetTranscript(); got.GetLength() != 3 || got.GetHead() == "" {
		t.Fatalf("the first call's ref is %v, want its append and reply", got)
	}
	if first.GetUsage().GetOutputTokens() != 1 {
		t.Errorf("the usage %v was dropped", first.GetUsage())
	}

	second, err := models.CallModel(ctx, &agentv1.CallModelInput{Provider: "p", Model: "m", Tools: tools,
		Effort: "high", MaxOutput: 100, Endpoint: "e", Zdr: true, Timeout: durationpb.New(30 * time.Minute),
		Transcript: first.GetTranscript(), Append: []*agentv1.Message{msg("tool", "t")}})
	if err != nil {
		t.Fatal(err)
	}
	whole := provider.sent[1]
	if whole.GetTranscript() != nil || whole.GetAppend() != nil || whole.GetProvider() != "p" || whole.GetModel() != "m" || !proto.Equal(whole.GetTools(), tools) {
		t.Errorf("the provider was sent %v, want the call whole", whole)
	}
	if whole.GetEffort() != "high" || whole.GetMaxOutput() != 100 || whole.GetEndpoint() != "e" || !whole.GetZdr() || whole.GetTimeout().AsDuration() != 30*time.Minute {
		t.Errorf("the provider was sent effort %q, max_output %d, endpoint %q, zdr %t, timeout %s, want the route's", whole.GetEffort(), whole.GetMaxOutput(), whole.GetEndpoint(), whole.GetZdr(), whole.GetTimeout().AsDuration())
	}
	want := []*agentv1.Message{msg("system", "s"), msg("user", "u"), first.GetReply(), msg("tool", "t")}
	if got := whole.GetContext().GetMessages(); len(got) != len(want) {
		t.Fatalf("the provider read %v, want %v", got, want)
	}
	held, err := tr.Read(ctx, second.GetTranscript())
	if err != nil {
		t.Fatal(err)
	}
	if len(held) != 5 || !proto.Equal(held[4], second.GetReply()) {
		t.Errorf("the transcript holds %v, want the second reply last", held)
	}

	// A failed call writes nothing.
	keys, err := mem.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	provider.fail = errors.New("overloaded")
	if _, err := models.CallModel(ctx, &agentv1.CallModelInput{Model: "m", Transcript: second.GetTranscript(), Append: []*agentv1.Message{msg("tool", "t2")}}); !errors.Is(err, provider.fail) {
		t.Fatalf("the call failed with %v, want the provider's error", err)
	}
	after, err := mem.List(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(keys) {
		t.Errorf("a failed call wrote %d pages", len(after)-len(keys))
	}

	// A call recorded before transcript-v1 passes as it is.
	provider.fail = nil
	recorded := &agentv1.CallModelInput{Model: "m", Context: &agentv1.Context{Messages: []*agentv1.Message{msg("user", "u")}}}
	out, err := models.CallModel(ctx, recorded)
	if err != nil {
		t.Fatal(err)
	}
	if provider.sent[len(provider.sent)-1] != recorded || out.GetTranscript() != nil {
		t.Errorf("a call naming no transcript was sent %v and returned ref %v", provider.sent[len(provider.sent)-1], out.GetTranscript())
	}
}

// ChooseModel is not called: these tests choose no model.
func (*echo) ChooseModel(context.Context, *agentv1.ChooseModelInput) (*agentv1.ModelChoice, error) {
	return nil, errors.New("ChooseModel is not served here")
}
