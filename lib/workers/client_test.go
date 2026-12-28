package workers

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
	"go.uber.org/fx/fxtest"

	"github.com/metacensus/library-api/go/kit"

	"github.com/metacensus/library-agents/lib/codec/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
)

func TestNewClient_InstallsTheCodec(t *testing.T) {
	var got client.Options
	dial = func(opts client.Options) (client.Client, error) {
		got = opts
		return &mocks.Client{}, nil
	}
	t.Cleanup(func() { dial = client.Dial })

	if _, err := newClient(fxtest.NewLifecycle(t), &config.Config{}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if got.DataConverter == nil {
		t.Fatal("the client dials with the default converter")
	}
	p, err := got.DataConverter.ToPayload(strings.Repeat("a", 4*codec.Threshold))
	if err != nil {
		t.Fatal(err)
	}
	if string(p.GetMetadata()[converter.MetadataEncoding]) != codec.Encoding {
		t.Error("the client's converter leaves a large payload uncompressed")
	}
}

// header is the HeaderWriter a client fills before it starts a workflow.
type header map[string]*commonpb.Payload

func (h header) Set(k string, v *commonpb.Payload) { h[k] = v }

func TestNewClient_PropagatesTheRequestID(t *testing.T) {
	var got client.Options
	dial = func(opts client.Options) (client.Client, error) {
		got = opts
		return &mocks.Client{}, nil
	}
	t.Cleanup(func() { dial = client.Dial })

	if _, err := newClient(fxtest.NewLifecycle(t), &config.Config{}, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	h := header{}
	for _, p := range got.ContextPropagators {
		if err := p.Inject(kit.WithRequestID(context.Background(), "req-1"), h); err != nil {
			t.Fatal(err)
		}
	}
	if len(h) == 0 {
		t.Error("the client's propagators send no header for a context's request id")
	}
}
