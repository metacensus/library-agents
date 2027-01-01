// Package codec holds the one converter every Operant client, worker and
// history decoder shares. It compresses large payloads and leaves small ones
// plain, so a history stays under Temporal's size limits and a codec server can
// still read it.
package codec

import (
	"bytes"
	"compress/zlib"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/metacensus/library-api/go/kit"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

// Threshold is the encoded size from which a payload is compressed.
const Threshold = 16 * 1024

// Encoding marks a compressed payload in its encoding metadata.
const Encoding = "binary/zlib"

// codec compresses payloads of Threshold bytes or more with the SDK's zlib
// codec. Decoding passes any payload not marked Encoding through, so payloads
// written before the codec decode as they are.
type codec struct{ zlib converter.PayloadCodec }

func newCodec() converter.PayloadCodec {
	return codec{zlib: converter.NewZlibCodec(converter.ZlibCodecOptions{})}
}

func (c codec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		out[i] = p
		if proto.Size(p) < Threshold {
			continue
		}
		encoded, err := c.zlib.Encode([]*commonpb.Payload{p})
		if err != nil {
			return payloads, err
		}
		out[i] = encoded[0]
	}
	return out, nil
}

func (c codec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	return c.zlib.Decode(payloads)
}

// DefaultMaxInflated is the Handler's cap on what one request's payloads inflate to, together.
const DefaultMaxInflated = 32 << 20

// bounded is codec with a cap on what one request's compressed payloads inflate
// to, together, so a small request cannot make the server hold more than max.
type bounded struct {
	codec
	max int64
}

func (b bounded) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(payloads))
	remaining := b.max
	for i, p := range payloads {
		if string(p.GetMetadata()[converter.MetadataEncoding]) != Encoding {
			out[i] = p
			continue
		}
		r, err := zlib.NewReader(bytes.NewReader(p.GetData()))
		if err != nil {
			return payloads, err
		}
		inflated, err := kit.ReadAll(r, remaining)
		if closeErr := r.Close(); err == nil {
			err = closeErr
		}
		if errors.Is(err, kit.ErrTooLarge) {
			return payloads, fmt.Errorf("payload %d inflates the request past %d bytes", i, b.max)
		}
		if err != nil {
			return payloads, err
		}
		remaining -= int64(len(inflated))
		out[i] = &commonpb.Payload{}
		if err := proto.Unmarshal(inflated, out[i]); err != nil {
			return payloads, err
		}
	}
	return out, nil
}

// Converter is the SDK's default converter under the codec. Install it on each
// client that starts, serves or reads an Operant's workflows, never globally.
func Converter() converter.DataConverter {
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), newCodec())
}

// Handler serves the codec's encode and decode endpoints for a Temporal UI,
// answering its CORS preflight and allowing the headers the UI sends. It sends
// CORS headers only to a request whose Origin is one of allowedOrigins, and
// varies every response by Origin so a cache never serves one origin's answer to another.
// Decoding refuses a request whose payloads inflate past maxInflated bytes together, DefaultMaxInflated where it is not positive.
func Handler(maxInflated int64, allowedOrigins ...string) http.Handler {
	if maxInflated <= 0 {
		maxInflated = DefaultMaxInflated
	}
	inner := converter.NewPayloadCodecHTTPHandler(bounded{newCodec().(codec), maxInflated})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); origin != "" && slices.Contains(allowedOrigins, origin) {
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Allow-Credentials", "true")
			h.Set("Access-Control-Allow-Headers", "content-type,x-namespace,authorization,cf-access-jwt-assertion")
			h.Set("Access-Control-Allow-Methods", "POST, OPTIONS")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		inner.ServeHTTP(w, r)
	})
}
