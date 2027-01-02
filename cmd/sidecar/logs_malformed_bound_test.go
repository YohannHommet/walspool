package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/YohannHommet/walspool"
)

// A bound whose percent-encoding is invalid is unreadable: it must be rejected,
// not dropped, otherwise the response holds logs outside the requested interval.
func TestSidecar_LogsQueryRejectsBoundWithInvalidPercentEncoding(t *testing.T) {
	hub := walspool.NewMemoryLogHub(10)
	defer hub.Close()
	entry := walspool.LogEntry{Topic: "range", Timestamp: time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)}
	if err := hub.Ingest(entry); err != nil {
		t.Fatalf("ingest: %v", err)
	}
	routes := NewSidecarServer(nil, hub).Routes()

	for _, tc := range []struct{ query, wantError string }{
		{"since=%Y-%m-%dT00:00:00Z", "invalid_since"},
		{"until=%Y-%m-%dT00:00:00Z", "invalid_until"},
	} {
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/logs?"+tc.query, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("GET /v1/logs?%s: got %d, want 400: %s", tc.query, rec.Code, rec.Body.String())
			continue
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Errorf("GET /v1/logs?%s: decode %q: %v", tc.query, rec.Body.String(), err)
			continue
		}
		if body["error"] != tc.wantError {
			t.Errorf("GET /v1/logs?%s: got error %v, want %s", tc.query, body["error"], tc.wantError)
		}
	}
}
