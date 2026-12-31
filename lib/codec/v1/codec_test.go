package codec

import (
	"math/rand"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
)

func noise(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = "abcdefghijklmnopqrstuvwxyz0123456789 "[rand.Intn(37)]
	}
	return string(b)
}

func TestConverterRoundTrip(t *testing.T) {
	tests := []struct {
		name       string
		size       int
		compressed bool
	}{
		{"small stays plain", 100, false},
		{"just under the threshold stays plain", Threshold - 200, false},
		{"large is compressed", 4 * Threshold, true},
	}
	c := Converter()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := &agentv1.Message{Content: strings.Repeat("a", tt.size)}
			p, err := c.ToPayload(in)
			if err != nil {
				t.Fatal(err)
			}
			if got := string(p.GetMetadata()[converter.MetadataEncoding]) == Encoding; got != tt.compressed {
				t.Errorf("compressed = %v, want %v", got, tt.compressed)
			}
			var out agentv1.Message
			if err := c.FromPayload(p, &out); err != nil {
				t.Fatal(err)
			}
			if out.GetContent() != in.GetContent() {
				t.Error("round trip changed the message")
			}
		})
	}
}

func TestConverterSkipsIncompressible(t *testing.T) {
	// Random bytes of 16 KiB or more do not shrink; the SDK codec leaves them plain and they still decode.
	c := Converter()
	in := &agentv1.Message{Content: noise(Threshold * 2)}
	ps, err := c.ToPayloads(in)
	if err != nil {
		t.Fatal(err)
	}
	var out agentv1.Message
	if err := c.FromPayloads(ps, &out); err != nil || out.GetContent() != in.GetContent() {
		t.Fatalf("round trip failed: %v", err)
	}
}

func TestConverterDecodesUnmarkedPayloads(t *testing.T) {
	in := &agentv1.Message{Content: strings.Repeat("old ", 20000)}
	p, err := converter.GetDefaultDataConverter().ToPayload(in)
	if err != nil {
		t.Fatal(err)
	}
	var out agentv1.Message
	if err := Converter().FromPayload(p, &out); err != nil {
		t.Fatal(err)
	}
	if out.GetContent() != in.GetContent() {
		t.Error("a payload written before the codec did not decode")
	}
}

const origin = "https://temporal.example"

func TestHandler(t *testing.T) {
	p, err := converter.GetDefaultDataConverter().ToPayload(&agentv1.Message{Content: strings.Repeat("a", 4*Threshold)})
	if err != nil {
		t.Fatal(err)
	}
	post := func(path string, in *commonpb.Payloads) *commonpb.Payloads {
		body, err := protojson.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(body)))
		req.Header.Set("Origin", origin)
		rec := httptest.NewRecorder()
		Handler(0, origin).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d: %s", path, rec.Code, rec.Body)
		}
		if rec.Header().Get("Access-Control-Allow-Origin") != origin {
			t.Error("no CORS origin")
		}
		var out commonpb.Payloads
		if err := protojson.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return &out
	}
	enc := post("/encode", &commonpb.Payloads{Payloads: []*commonpb.Payload{p}})
	if string(enc.Payloads[0].Metadata[converter.MetadataEncoding]) != Encoding {
		t.Fatal("encode did not compress")
	}
	dec := post("/decode", enc)
	if string(dec.Payloads[0].Metadata[converter.MetadataEncoding]) != "json/protobuf" {
		t.Errorf("decode left %q", dec.Payloads[0].Metadata[converter.MetadataEncoding])
	}

	req := httptest.NewRequest(http.MethodOptions, "/decode", nil)
	req.Header.Set("Origin", origin)
	rec := httptest.NewRecorder()
	Handler(0, origin).ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Errorf("preflight status %d", rec.Code)
	}
}

func TestHandlerUnlistedOrigin(t *testing.T) {
	for _, method := range []string{http.MethodPost, http.MethodOptions} {
		req := httptest.NewRequest(method, "/decode", strings.NewReader(`{"payloads":[]}`))
		req.Header.Set("Origin", "https://other.example")
		rec := httptest.NewRecorder()
		Handler(0, origin).ServeHTTP(rec, req)
		if rec.Header().Get("Vary") != "Origin" {
			t.Errorf("%s from an unlisted origin is not varied by Origin", method)
		}
		for name := range rec.Header() {
			if strings.HasPrefix(name, "Access-Control-") {
				t.Errorf("%s from an unlisted origin got %s", method, name)
			}
		}
	}
}

func TestEncodedSizeThreshold(t *testing.T) {
	// A payload's size is its marshalled size: the data plus its metadata.
	c := newCodec()
	for _, tt := range []struct {
		name string
		size int
		want bool
	}{{"one under", Threshold - 1, false}, {"at", Threshold, true}} {
		t.Run(tt.name, func(t *testing.T) {
			p := &commonpb.Payload{Data: []byte(strings.Repeat("a", tt.size))}
			for proto.Size(p) != tt.size {
				p.Data = p.Data[:len(p.Data)-(proto.Size(p)-tt.size)]
			}
			out, err := c.Encode([]*commonpb.Payload{p})
			if err != nil {
				t.Fatal(err)
			}
			if got := string(out[0].GetMetadata()[converter.MetadataEncoding]) == Encoding; got != tt.want {
				t.Errorf("compressed = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestHandlerCapsInflation(t *testing.T) {
	p, err := converter.GetDefaultDataConverter().ToPayload(&agentv1.Message{Content: strings.Repeat("a", 4*Threshold)})
	if err != nil {
		t.Fatal(err)
	}
	enc, err := newCodec().Encode([]*commonpb.Payload{p})
	if err != nil {
		t.Fatal(err)
	}
	size := int64(proto.Size(p))
	body, err := protojson.Marshal(&commonpb.Payloads{Payloads: enc})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		max  int64
		want int
	}{
		{"success - the cap is the inflated size", size, http.StatusOK},
		{"success - the default cap", 0, http.StatusOK},
		{"failure - one byte under the inflated size", size - 1, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			Handler(tt.max, origin).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/decode", strings.NewReader(string(body))))
			if rec.Code != tt.want {
				t.Errorf("status %d, want %d: %s", rec.Code, tt.want, rec.Body)
			}
		})
	}
}

func TestHandlerVariesByOriginForListedOrigin(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/decode", strings.NewReader(`{"payloads":[]}`))
	req.Header.Set("Origin", origin)
	rec := httptest.NewRecorder()
	Handler(0, origin).ServeHTTP(rec, req)
	if got := rec.Header().Values("Vary"); !slices.Equal(got, []string{"Origin"}) {
		t.Errorf("Vary = %q, want Origin once", got)
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != origin {
		t.Error("the listed origin got no CORS origin")
	}
}

func TestHandlerCapsInflationPerRequest(t *testing.T) {
	// Each payload inflates to under the cap; together they inflate to over it.
	p, err := converter.GetDefaultDataConverter().ToPayload(&agentv1.Message{Content: strings.Repeat("a", 4*Threshold)})
	if err != nil {
		t.Fatal(err)
	}
	enc, err := newCodec().Encode([]*commonpb.Payload{p})
	if err != nil {
		t.Fatal(err)
	}
	size := int64(proto.Size(p))
	post := func(n int, max int64) int {
		body, err := protojson.Marshal(&commonpb.Payloads{Payloads: slices.Repeat(enc, n)})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		Handler(max, origin).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/decode", strings.NewReader(string(body))))
		return rec.Code
	}
	if got := post(1, 3*size); got != http.StatusOK {
		t.Errorf("one payload under the cap = %d, want 200", got)
	}
	if got := post(3, 3*size); got != http.StatusOK {
		t.Errorf("three payloads at the cap together = %d, want 200", got)
	}
	if got := post(4, 3*size); got != http.StatusBadRequest {
		t.Errorf("four payloads, each under the cap and over it together = %d, want 400", got)
	}
}
