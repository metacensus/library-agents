package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/metacensus/library-api/go/kit"
)

func TestOrigins(t *testing.T) {
	if got, want := origins(" http://a , ,http://b,"), []string{"http://a", "http://b"}; !slices.Equal(got, want) {
		t.Errorf("origins = %q, want %q", got, want)
	}
	if got := origins(""); len(got) != 0 {
		t.Errorf("origins of nothing = %q", got)
	}
}

func TestHandler(t *testing.T) {
	h := handler(slog.New(slog.DiscardHandler), config{Origins: []string{"http://ui"}, MaxBody: 1 << 10, MaxInflated: 1 << 10})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Errorf("/healthz = %d", rec.Code)
	}

	req := httptest.NewRequest(http.MethodPost, "/decode", strings.NewReader(`{"payloads":[]}`))
	req.Header.Set("Origin", "http://ui")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != "http://ui" {
		t.Errorf("/decode from the UI = %d with origin %q", rec.Code, rec.Header().Get("Access-Control-Allow-Origin"))
	}
	if rec.Header().Get(kit.RequestIDHeader) == "" {
		t.Errorf("/decode answers with no %s", kit.RequestIDHeader)
	}
}

func env(vars map[string]string) func(string) string {
	return func(name string) string { return vars[name] }
}

func TestConfigure(t *testing.T) {
	defaults := config{Addr: ":8081", Origins: []string{"http://ui"}, MaxBody: 16 << 20, MaxInflated: 32 << 20, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second}
	tests := []struct {
		name string
		vars map[string]string
		want config
		fail bool
	}{
		{name: "success - defaults", vars: map[string]string{"CODEC_ALLOWED_ORIGINS": "http://ui"}, want: defaults},
		{
			name: "success - every limit changed",
			vars: map[string]string{
				"CODEC_ALLOWED_ORIGINS": "http://ui", "CODEC_ADDR": ":9", "CODEC_MAX_BODY": "100", "CODEC_MAX_INFLATED": "200",
				"CODEC_READ_TIMEOUT": "2m", "CODEC_WRITE_TIMEOUT": "5s",
			},
			want: config{Addr: ":9", Origins: []string{"http://ui"}, MaxBody: 100, MaxInflated: 200, ReadTimeout: 2 * time.Minute, WriteTimeout: 5 * time.Second},
		},
		{name: "failure - body cap not a number", vars: map[string]string{"CODEC_MAX_BODY": "big"}, fail: true},
		{name: "failure - inflation cap zero", vars: map[string]string{"CODEC_MAX_INFLATED": "0"}, fail: true},
		{name: "failure - read timeout without a unit", vars: map[string]string{"CODEC_READ_TIMEOUT": "30"}, fail: true},
		{name: "failure - write timeout negative", vars: map[string]string{"CODEC_WRITE_TIMEOUT": "-1s"}, fail: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := configure(env(tt.vars))
			if (err != nil) != tt.fail {
				t.Fatalf("err = %v, want failure %v", err, tt.fail)
			}
			if !tt.fail && (!slices.Equal(got.Origins, tt.want.Origins) || got.Addr != tt.want.Addr || got.MaxBody != tt.want.MaxBody ||
				got.MaxInflated != tt.want.MaxInflated || got.ReadTimeout != tt.want.ReadTimeout || got.WriteTimeout != tt.want.WriteTimeout) {
				t.Errorf("config = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestRunRefusesNoOrigins(t *testing.T) {
	for _, list := range []string{"", " , "} {
		err := run(t.Context(), slog.New(slog.DiscardHandler), env(map[string]string{"CODEC_ALLOWED_ORIGINS": list, "CODEC_ADDR": "127.0.0.1:0"}))
		if err == nil || !strings.Contains(err.Error(), "CODEC_ALLOWED_ORIGINS") {
			t.Errorf("run with origins %q = %v, want a refusal naming CODEC_ALLOWED_ORIGINS", list, err)
		}
	}
}

func TestHandlerBodyCap(t *testing.T) {
	post := func(max int64, body string) int {
		h := handler(slog.New(slog.DiscardHandler), config{Origins: []string{"http://ui"}, MaxBody: max, MaxInflated: 1 << 10})
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/decode", strings.NewReader(body)))
		return rec.Code
	}
	const body = `{"payloads":[]}`
	if got := post(int64(len(body)), body); got != http.StatusOK {
		t.Errorf("a body at the cap = %d, want 200", got)
	}
	if got := post(int64(len(body))-1, body); got != http.StatusBadRequest {
		t.Errorf("a body one byte over the cap = %d, want 400", got)
	}
	// A raised cap admits what the lower one refused.
	if got := post(1<<20, body); got != http.StatusOK {
		t.Errorf("a body under a raised cap = %d, want 200", got)
	}
}

func TestServeShutdown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- serve(ctx, slog.New(slog.DiscardHandler), ln, config{Origins: []string{"http://ui"}, MaxBody: 1 << 10, MaxInflated: 1 << 10, ReadTimeout: time.Second, WriteTimeout: time.Second})
	}()
	client := kit.NewClient(5 * time.Second)
	get := func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+ln.Addr().String()+"/healthz", nil)
		if err != nil {
			t.Fatal(err)
		}
		return client.Do(req)
	}
	resp, err := get()
	if err != nil {
		t.Fatal(err)
	}
	if err := resp.Body.Close(); err != nil {
		t.Error(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/healthz = %d", resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("serve after its context ended = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not return after its context ended")
	}
	if resp, err := get(); err == nil {
		_ = resp.Body.Close() //nolint:errcheck // the response is a failure already
		t.Error("the server still answers after shutdown")
	}
}
