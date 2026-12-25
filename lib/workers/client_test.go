package workers

import (
	"strings"
	"testing"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
	"go.uber.org/fx/fxtest"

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

	if _, err := newClient(fxtest.NewLifecycle(t), &config.Config{}); err != nil {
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
