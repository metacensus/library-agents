package main

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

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
	h := handler(slog.New(slog.DiscardHandler), []string{"http://ui"})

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
