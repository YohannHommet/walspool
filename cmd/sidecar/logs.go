package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/YohannHommet/walspool"
)

func (s *SidecarServer) handleLogsRoute(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		s.handleLogsQuery(w, r)
	case http.MethodPost:
		if !s.otlpEnabled {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"otlp_disabled","message":"OTLP ingestion is disabled"}` + "\n"))
			return
		}
		s.handleOTLPLogs(w, r)
	default:
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
	}
}

func (s *SidecarServer) handleLogsQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	query := r.URL.Query()
	traceID := strings.TrimSpace(query.Get("trace_id"))
	service := strings.TrimSpace(query.Get("service"))
	level := strings.TrimSpace(query.Get("level"))
	limitStr := strings.TrimSpace(query.Get("limit"))

	limit := 100
	if limitStr != "" {
		if val, err := strconv.Atoi(limitStr); err == nil && val > 0 {
			limit = val
		}
	}

	since, ok := parseTimeBound(w, r.URL.RawQuery, "since")
	if !ok {
		return
	}
	until, ok := parseTimeBound(w, r.URL.RawQuery, "until")
	if !ok {
		return
	}

	q := walspool.LogQuery{
		TraceID: traceID,
		Service: service,
		Level:   level,
		Limit:   limit,
		Since:   since,
		Until:   until,
	}

	var logs []walspool.LogEntry
	if s.hub != nil {
		logs = s.hub.Query(q)
	}
	if logs == nil {
		logs = make([]walspool.LogEntry, 0)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(logs)
}

// parseTimeBound reads an optional RFC 3339 query parameter; absent or empty gives
// the zero time. On an unreadable value it writes the 400 response and returns false.
// It reads the raw query because url.Values silently drops a badly encoded pair.
func parseTimeBound(w http.ResponseWriter, rawQuery, name string) (time.Time, bool) {
	var value string
	for _, pair := range strings.Split(rawQuery, "&") {
		key, raw, _ := strings.Cut(pair, "=")
		if decoded, err := url.QueryUnescape(key); err != nil || decoded != name {
			continue
		}
		decoded, err := url.QueryUnescape(raw)
		if err != nil {
			decoded = raw // left encoded, so that time.Parse rejects it
		}
		value = strings.TrimSpace(decoded)
		break
	}
	if value == "" {
		return time.Time{}, true
	}
	bound, err := time.Parse(time.RFC3339, value)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"error":   "invalid_" + name,
			"message": name + " must be an RFC 3339 timestamp, such as 2026-10-13T12:00:00Z",
		})
		return time.Time{}, false
	}
	return bound, true
}

func (s *SidecarServer) handleLogsStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	if s.hub == nil {
		http.Error(w, "Hub unavailable", http.StatusServiceUnavailable)
		return
	}

	service := strings.TrimSpace(r.URL.Query().Get("service"))
	level := strings.TrimSpace(r.URL.Query().Get("level"))

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	filter := walspool.StreamFilter{
		Service: service,
		Level:   level,
	}

	_, logCh, cancel := s.hub.Subscribe(filter)
	defer cancel()

	ctx := r.Context()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	// Initial comment to immediately flush headers and confirm stream
	if _, err := fmt.Fprintf(w, ": connected\n\n"); err != nil {
		return
	}
	flusher.Flush()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := fmt.Fprintf(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case entry, ok := <-logCh:
			if !ok {
				return
			}
			data, err := json.Marshal(entry)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *SidecarServer) handleLogsStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	var stats walspool.HubStats
	if s.hub != nil {
		stats = s.hub.Stats()
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(stats)
}

func (s *SidecarServer) handleFlush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	if err := s.spooler.Flush(r.Context()); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":"flush_failed","message":%q}`, err.Error()), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"flushed"}` + "\n"))
}

// SidecarConfig encapsulates validated runtime configuration for the sidecar process.
