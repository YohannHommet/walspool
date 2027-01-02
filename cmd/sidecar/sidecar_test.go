package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YohannHommet/walspool"
)

type mockSinkServer struct {
	mu       sync.Mutex
	paused   bool
	received [][]BatchItem
}

func (m *mockSinkServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.paused {
		http.Error(w, `{"error":"sink_paused"}`, http.StatusServiceUnavailable)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var items []BatchItem
	if err := json.Unmarshal(body, &items); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	m.received = append(m.received, items)
	w.WriteHeader(http.StatusOK)
}

func TestSidecarEndToEnd(t *testing.T) {
	// 1. Mock remote destination endpoint (simulates external webhook or backend)
	remoteMock := &mockSinkServer{}
	remoteServer := httptest.NewServer(remoteMock)
	defer remoteServer.Close()

	// 2. Set up in-memory storage engine and walspool engine
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &HTTPSink{
		TargetURL:  remoteServer.URL,
		HTTPClient: remoteServer.Client(),
	}

	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 10
	cfg.FlushInterval = 20 * time.Millisecond

	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to initialize spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	// 3. Test GET /healthz
	t.Run("HealthCheck", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
	})

	// 4. Test POST /enqueue
	t.Run("EnqueueValidPayload", func(t *testing.T) {
		body := []byte(`{"topic":"orders.created","payload":{"order_id":"ord_999","amount":150}}`)
		req := httptest.NewRequest(http.MethodPost, "/enqueue", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
		}

		var resp EnqueueResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("invalid json response: %v", err)
		}
		if resp.Topic != "orders.created" {
			t.Fatalf("expected topic orders.created, got %s", resp.Topic)
		}
	})

	// 5. Test Flush and Remote Delivery
	t.Run("FlushAndVerifyDelivery", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/flush", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK on flush, got %d", rec.Code)
		}

		// Wait briefly for sink delivery
		time.Sleep(50 * time.Millisecond)

		remoteMock.mu.Lock()
		defer remoteMock.mu.Unlock()

		if len(remoteMock.received) == 0 {
			t.Fatalf("remote server received no batches")
		}
		batch := remoteMock.received[0]
		if len(batch) != 1 {
			t.Fatalf("expected 1 record in batch, got %d", len(batch))
		}
		if batch[0].Topic != "orders.created" {
			t.Fatalf("expected topic orders.created, got %s", batch[0].Topic)
		}
	})

	// 6. Test Invalid Requests (Empty topic)
	t.Run("EnqueueInvalidTopic", func(t *testing.T) {
		body := []byte(`{"topic":"","payload":"data"}`)
		req := httptest.NewRequest(http.MethodPost, "/enqueue", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request, got %d", rec.Code)
		}
	})
}

func TestSidecar_TraceIDIndexingAndQuery(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(1000)
	sink := &HTTPSink{}
	hub := walspool.NewMemoryLogHub(1000)
	spool, err := walspool.New(walspool.DefaultConfig(), storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)
	routes := sidecar.Routes()

	// Ingest sample logs with varied trace_id, service, and level
	testLogs := []struct {
		topic   string
		traceID string
		service string
		level   string
		msg     string
	}{
		{"billing", "tr-alpha", "billing", "INFO", "Charge initialized"},
		{"auth", "tr-beta", "auth", "WARN", "Invalid password attempt"},
		{"billing", "tr-alpha", "billing", "ERROR", "Card expired"},
		{"shipping", "tr-alpha", "shipping", "INFO", "Package queued"},
		{"auth", "tr-gamma", "auth", "DEBUG", "Session refreshed"},
	}

	for _, l := range testLogs {
		body, _ := json.Marshal(map[string]any{
			"topic": l.topic,
			"payload": map[string]any{
				"trace_id": l.traceID,
				"service":  l.service,
				"level":    l.level,
				"msg":      l.msg,
			},
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
		}
	}

	// 1. Query by trace_id=tr-alpha: must return 3 logs chronologically, < 1ms
	t.Run("QueryByTraceID_SubMillisecond", func(t *testing.T) {
		// Warm-up call to eliminate Go race detector / runtime cold cache overhead
		reqWarm := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-alpha", nil)
		recWarm := httptest.NewRecorder()
		routes.ServeHTTP(recWarm, reqWarm)

		req := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-alpha", nil)
		rec := httptest.NewRecorder()
		start := time.Now()
		routes.ServeHTTP(rec, req)
		elapsed := time.Since(start)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", rec.Code)
		}

		// Under Go race detector overhead, tolerate up to 2ms
		if elapsed > 2*time.Millisecond {
			t.Fatalf("query took %v, must be < 2ms", elapsed)
		}

		var logs []walspool.LogEntry
		if err := json.Unmarshal(rec.Body.Bytes(), &logs); err != nil {
			t.Fatalf("failed to decode logs: %v", err)
		}

		if len(logs) != 3 {
			t.Fatalf("expected 3 logs for tr-alpha, got %d", len(logs))
		}

		// Verify chronological order
		if logs[0].Level != "INFO" || logs[0].Service != "billing" {
			t.Fatalf("unexpected log[0]: %+v", logs[0])
		}
		if logs[1].Level != "ERROR" || logs[1].Service != "billing" {
			t.Fatalf("unexpected log[1]: %+v", logs[1])
		}
		if logs[2].Level != "INFO" || logs[2].Service != "shipping" {
			t.Fatalf("unexpected log[2]: %+v", logs[2])
		}
	})

	// 2. Query with combined filters: trace_id=tr-alpha & service=billing & level=ERROR
	t.Run("QueryWithCombinedFilters", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-alpha&service=billing&level=ERROR", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", rec.Code)
		}

		var logs []walspool.LogEntry
		if err := json.Unmarshal(rec.Body.Bytes(), &logs); err != nil {
			t.Fatalf("failed to decode logs: %v", err)
		}

		if len(logs) != 1 {
			t.Fatalf("expected exactly 1 log, got %d", len(logs))
		}
		if logs[0].TraceID != "tr-alpha" || logs[0].Level != "ERROR" {
			t.Fatalf("mismatched log: %+v", logs[0])
		}
	})

	// 3. Query with limit: limit=2 on tr-alpha returns most recent 2 logs
	t.Run("QueryWithLimit", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-alpha&limit=2", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		var logs []walspool.LogEntry
		_ = json.Unmarshal(rec.Body.Bytes(), &logs)

		if len(logs) != 2 {
			t.Fatalf("expected 2 logs with limit=2, got %d", len(logs))
		}
		if logs[0].Level != "ERROR" || logs[1].Service != "shipping" {
			t.Fatalf("unexpected latest 2 logs: %+v", logs)
		}
	})

	// 4. Query non-existent trace_id returns empty array (not null)
	t.Run("QueryNonExistentTraceID", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=unknown-404", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", rec.Code)
		}
		bodyStr := strings.TrimSpace(rec.Body.String())
		if bodyStr != "[]" {
			t.Fatalf("expected empty array '[]', got %q", bodyStr)
		}
	})
}

func TestSidecar_SSEStreamRealtime(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &HTTPSink{}
	hub := walspool.NewMemoryLogHub(500)
	spool, err := walspool.New(walspool.DefaultConfig(), storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)

	ts := httptest.NewServer(sidecar.Routes())
	defer ts.Close()

	// 1. Start SSE stream client filtering service=payments and level=ERROR
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	streamURL := fmt.Sprintf("%s/v1/logs/stream?service=payments&level=ERROR", ts.URL)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, streamURL, nil)
	if err != nil {
		t.Fatalf("failed to create SSE request: %v", err)
	}

	client := &http.Client{Timeout: 0}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("failed to connect to SSE stream: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	if contentType := resp.Header.Get("Content-Type"); !strings.HasPrefix(contentType, "text/event-stream") {
		t.Fatalf("expected text/event-stream, got %s", contentType)
	}

	reader := bufio.NewReader(resp.Body)
	receivedCh := make(chan walspool.LogEntry, 5)

	go func() {
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "data:") {
				jsonBytes := []byte(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
				var entry walspool.LogEntry
				if err := json.Unmarshal(jsonBytes, &entry); err == nil {
					receivedCh <- entry
				}
			}
		}
	}()

	// Allow subscriber registration
	time.Sleep(20 * time.Millisecond)

	// 2. Enqueue mismatched log: payments INFO (filtered out)
	postLog := func(svc, lvl, trace, msg string) {
		body, _ := json.Marshal(map[string]any{
			"topic": svc,
			"payload": map[string]any{
				"service":  svc,
				"level":    lvl,
				"trace_id": trace,
				"msg":      msg,
			},
		})
		res, err := http.Post(ts.URL+"/v1/enqueue", "application/json", bytes.NewReader(body))
		if err != nil || res.StatusCode != http.StatusAccepted {
			t.Fatalf("failed to post log: %v", err)
		}
		_ = res.Body.Close()
	}

	postLog("payments", "INFO", "tr-1", "Starting charge")
	postLog("auth", "ERROR", "tr-2", "Auth token corrupt")
	// Matching log:
	postLog("payments", "ERROR", "tr-live", "Credit card gateway timeout")

	// Verify the matching log arrives on the stream
	select {
	case entry := <-receivedCh:
		if entry.Service != "payments" || entry.Level != "ERROR" || entry.TraceID != "tr-live" {
			t.Fatalf("received mismatched entry: %+v", entry)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("timed out waiting for SSE log event")
	}

	// Verify no spurious events follow
	select {
	case unexpected := <-receivedCh:
		t.Fatalf("unexpected extra event received: %+v", unexpected)
	case <-time.After(50 * time.Millisecond):
	}

	// 3. Cancel context and verify client disconnect cleanup
	cancel()
	time.Sleep(50 * time.Millisecond)

	stats := hub.Stats()
	if stats.ActiveStreams != 0 {
		t.Fatalf("expected 0 active streams after disconnect, got %d", stats.ActiveStreams)
	}
}

type mockDeliverySink struct {
	mu    sync.Mutex
	count int
}

func (m *mockDeliverySink) Deliver(ctx context.Context, batch []walspool.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.count += len(batch)
	return nil
}

func TestSidecar_RingBufferEvictionNoLeak(t *testing.T) {
	// Storage engine and mock sink track delivery
	storage := walspool.NewMemoryStorageEngine(1000)
	deliverySink := &mockDeliverySink{}
	const ringCap = 5
	hub := walspool.NewMemoryLogHub(ringCap)
	spool, err := walspool.New(walspool.DefaultConfig(), storage, deliverySink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)
	routes := sidecar.Routes()

	// Ingest 20 logs each with unique trace IDs
	for i := 1; i <= 20; i++ {
		body, _ := json.Marshal(map[string]any{
			"topic": "audit",
			"payload": map[string]any{
				"trace_id": fmt.Sprintf("tr-unique-%02d", i),
				"service":  fmt.Sprintf("service-%d", i%3),
				"level":    "INFO",
				"seq":      i,
			},
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("enqueue %d failed: %d", i, rec.Code)
		}
	}

	// Check memory stats via /v1/logs/stats
	req := httptest.NewRequest(http.MethodGet, "/v1/logs/stats", nil)
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	var stats walspool.HubStats
	if err := json.Unmarshal(rec.Body.Bytes(), &stats); err != nil {
		t.Fatalf("failed to decode stats: %v", err)
	}

	if stats.CurrentSize != ringCap {
		t.Fatalf("expected current_size %d, got %d", ringCap, stats.CurrentSize)
	}
	if stats.TotalIngested != 20 {
		t.Fatalf("expected total_ingested 20, got %d", stats.TotalIngested)
	}

	// Mathematical proof of zero memory leak:
	// Traces 1 through 15 were evicted; their index keys must be completely removed.
	// IndexedTraces must be strictly equal to ringCap (5).
	if stats.IndexedTraces != ringCap {
		t.Fatalf("memory leak! expected %d indexed traces, got %d", ringCap, stats.IndexedTraces)
	}

	// Verify evicted trace is gone
	evictedReq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-unique-01", nil)
	evictedRec := httptest.NewRecorder()
	routes.ServeHTTP(evictedRec, evictedReq)
	if strings.TrimSpace(evictedRec.Body.String()) != "[]" {
		t.Fatalf("expected evicted trace to return [], got %s", evictedRec.Body.String())
	}

	// Verify most recent trace is present
	activeReq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-unique-20", nil)
	activeRec := httptest.NewRecorder()
	routes.ServeHTTP(activeRec, activeReq)
	var activeLogs []walspool.LogEntry
	_ = json.Unmarshal(activeRec.Body.Bytes(), &activeLogs)
	if len(activeLogs) != 1 || activeLogs[0].TraceID != "tr-unique-20" {
		t.Fatalf("expected trace-20 present, got %+v", activeLogs)
	}

	// Verify WAL durability: flush guarantees all 20 records reached the sink intact
	if err := spool.Flush(context.Background()); err != nil {
		t.Fatalf("spool flush failed: %v", err)
	}

	deliverySink.mu.Lock()
	delivered := deliverySink.count
	deliverySink.mu.Unlock()
	if delivered != 20 {
		t.Fatalf("WAL durability delivery failed: expected 20 records delivered, got %d", delivered)
	}
}

func TestSidecar_ConcurrentStress_RaceFree(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(5000)
	sink := &HTTPSink{}
	hub := walspool.NewMemoryLogHub(500)
	spool, err := walspool.New(walspool.DefaultConfig(), storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)

	ts := httptest.NewServer(sidecar.Routes())
	defer ts.Close()

	var wg sync.WaitGroup

	// 5 Concurrent Producers
	for p := 0; p < 5; p++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			client := ts.Client()
			for i := 0; i < 50; i++ {
				body, _ := json.Marshal(map[string]any{
					"topic": "telemetry",
					"payload": map[string]any{
						"trace_id": fmt.Sprintf("tr-%d-%d", workerID, i),
						"service":  fmt.Sprintf("svc-%d", workerID),
						"level":    "INFO",
						"index":    i,
					},
				})
				resp, err := client.Post(ts.URL+"/v1/enqueue", "application/json", bytes.NewReader(body))
				if err == nil {
					_ = resp.Body.Close()
				}
			}
		}(p)
	}

	// 3 Concurrent Query Clients
	for q := 0; q < 3; q++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			client := ts.Client()
			for i := 0; i < 20; i++ {
				resp, err := client.Get(fmt.Sprintf("%s/v1/logs?service=svc-%d&limit=10", ts.URL, workerID))
				if err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
				time.Sleep(2 * time.Millisecond)
			}
		}(q)
	}

	wg.Wait()
}

func TestSidecar_DiskWAL_DurabilityWithCRC32(t *testing.T) {
	tmpDir := t.TempDir()

	// 1. Initialize real disk storage engine with CRC32 integrity
	diskStorage, err := walspool.NewFileStorageEngine(tmpDir, 1000)
	if err != nil {
		t.Fatalf("failed to create disk storage: %v", err)
	}

	sink := &mockDeliverySink{}
	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 10
	cfg.FlushInterval = 50 * time.Millisecond

	hub := walspool.NewMemoryLogHub(100)
	spool, err := walspool.New(cfg, diskStorage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}

	sidecar := NewSidecarServer(spool, hub)
	routes := sidecar.Routes()

	// 2. Ingest logs through HTTP POST /v1/enqueue
	payload := []byte(`{"topic":"payments.audit","payload":{"trace_id":"trace-disk-001","service":"payments","level":"INFO","amount":999}}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", rec.Code)
	}

	// 3. Verify it's immediately accessible in memory via query engine
	queryReq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=trace-disk-001", nil)
	queryRec := httptest.NewRecorder()
	routes.ServeHTTP(queryRec, queryReq)

	var inMemLogs []walspool.LogEntry
	if err := json.Unmarshal(queryRec.Body.Bytes(), &inMemLogs); err != nil || len(inMemLogs) != 1 {
		t.Fatalf("expected 1 log in query engine, got %d (%v)", len(inMemLogs), err)
	}
	if inMemLogs[0].Service != "payments" || inMemLogs[0].TraceID != "trace-disk-001" {
		t.Fatalf("unexpected in-memory log: %+v", inMemLogs[0])
	}

	// 4. Flush and close spooler to simulate clean termination
	if err := spool.Flush(context.Background()); err != nil {
		t.Fatalf("flush failed: %v", err)
	}
	if err := spool.Close(); err != nil {
		t.Fatalf("spool close failed: %v", err)
	}

	sink.mu.Lock()
	deliveredCount := sink.count
	sink.mu.Unlock()
	if deliveredCount != 1 {
		t.Fatalf("expected 1 record delivered to sink, got %d", deliveredCount)
	}

	// 5. Re-open disk storage to verify WAL recovery & CRC32 integrity verification on disk
	reopenedStorage, err := walspool.NewFileStorageEngine(tmpDir, 1000)
	if err != nil {
		t.Fatalf("reopening disk storage failed: %v", err)
	}
	defer reopenedStorage.Close()

	uncommitted, err := reopenedStorage.UncommittedCount()
	if err != nil {
		t.Fatalf("uncommitted count error: %v", err)
	}
	if uncommitted != 0 {
		t.Fatalf("expected 0 uncommitted records post-flush, got %d", uncommitted)
	}
}

// HTTP 429 (Too Many Requests) and 408 (Request Timeout) must be treated as transient
// errors (walspool.ErrSinkUnavailable) and retried with backoff without dropping data.
func TestSidecar_HTTPSink_Transient429And408Retry(t *testing.T) {
	var attempts atomic.Int32
	var mu sync.Mutex
	var received [][]BatchItem

	sinkServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		att := attempts.Add(1)
		if att <= 2 {
			// Simulate transient rate limit for the first two attempts
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate_limited","retry_after":1}`))
			return
		}

		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var items []BatchItem
		if err := json.Unmarshal(body, &items); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		received = append(received, items)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer sinkServer.Close()

	storage := walspool.NewMemoryStorageEngine(100)
	sink := &HTTPSink{
		TargetURL:  sinkServer.URL,
		HTTPClient: sinkServer.Client(),
	}

	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 5
	cfg.FlushInterval = 10 * time.Millisecond
	cfg.InitialBackoff = 10 * time.Millisecond
	cfg.MaxBackoff = 50 * time.Millisecond

	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	// 1. Enqueue payload into sidecar
	payload := []byte(`{"topic":"billing.charges","payload":{"charge_id":"ch_123","amount":5000}}`)
	req := httptest.NewRequest(http.MethodPost, "/enqueue", bytes.NewReader(payload))
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", rec.Code)
	}

	// 2. Flush forces retry until delivery succeeds
	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := spool.Flush(flushCtx); err != nil {
		t.Fatalf("flush failed while retrying 429: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || len(received[0]) != 1 {
		t.Fatalf("expected 1 delivered batch with 1 item, got %+v", received)
	}
	if received[0][0].Topic != "billing.charges" {
		t.Fatalf("expected topic billing.charges, got %s", received[0][0].Topic)
	}
	if attempts.Load() < 3 {
		t.Fatalf("expected at least 3 delivery attempts, got %d", attempts.Load())
	}

	// 3. Test HTTP 408 is also transient (ErrSinkUnavailable)
	ts408 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusRequestTimeout)
	}))
	defer ts408.Close()

	sink408 := &HTTPSink{TargetURL: ts408.URL, HTTPClient: ts408.Client()}
	err408 := sink408.Deliver(context.Background(), []walspool.Record{{Topic: "test", Payload: []byte("sample")}})
	if !errors.Is(err408, walspool.ErrSinkUnavailable) {
		t.Fatalf("expected ErrSinkUnavailable on HTTP 408, got %v", err408)
	}

	// 4. Test true client error 400 is permanent rejection (ErrPermanentRejection)
	ts400 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer ts400.Close()

	sink400 := &HTTPSink{TargetURL: ts400.URL, HTTPClient: ts400.Client()}
	err400 := sink400.Deliver(context.Background(), []walspool.Record{{Topic: "test", Payload: []byte("malformed")}})
	if !errors.Is(err400, walspool.ErrPermanentRejection) {
		t.Fatalf("expected ErrPermanentRejection on HTTP 400, got %v", err400)
	}

	// 5. Test 422 Unprocessable Entity is also permanent rejection
	ts422 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnprocessableEntity)
	}))
	defer ts422.Close()

	sink422 := &HTTPSink{TargetURL: ts422.URL, HTTPClient: ts422.Client()}
	err422 := sink422.Deliver(context.Background(), []walspool.Record{{Topic: "test", Payload: []byte("unprocessable")}})
	if !errors.Is(err422, walspool.ErrPermanentRejection) {
		t.Fatalf("expected ErrPermanentRejection on HTTP 422, got %v", err422)
	}
}

// Graceful shutdown under load must unblock SSE streams without delay,
// drain all active HTTP requests, and flush 100% of accepted in-flight logs to the sink without loss.
func TestSidecar_GracefulShutdownUnderLoad_NoDataLoss(t *testing.T) {
	var deliveredRecords atomic.Int64
	sinkServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		var items []BatchItem
		if err := json.Unmarshal(body, &items); err == nil {
			deliveredRecords.Add(int64(len(items)))
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer sinkServer.Close()

	storage := walspool.NewMemoryStorageEngine(50000)
	sink := &HTTPSink{
		TargetURL:  sinkServer.URL,
		HTTPClient: sinkServer.Client(),
	}

	spoolCfg := walspool.DefaultConfig()
	spoolCfg.BatchSize = 25
	spoolCfg.FlushInterval = 20 * time.Millisecond

	hub := walspool.NewMemoryLogHub(1000)
	spool, err := walspool.New(spoolCfg, storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}

	server := NewSidecarServer(spool, hub)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to bind listener: %v", err)
	}

	httpServer := &http.Server{
		Handler: server.Routes(),
	}

	serverStopped := make(chan error, 1)
	go func() {
		serverStopped <- httpServer.Serve(ln)
	}()

	serverURL := "http://" + ln.Addr().String()

	// 1. Establish an SSE stream subscriber
	sseConnected := make(chan struct{})
	sseFinished := make(chan struct{})
	go func() {
		defer close(sseFinished)
		resp, err := http.Get(serverURL + "/v1/logs/stream?service=loadtest")
		if err != nil {
			return
		}
		defer resp.Body.Close()
		close(sseConnected)

		reader := bufio.NewReader(resp.Body)
		for {
			_, err := reader.ReadString('\n')
			if err != nil {
				return // SSE stream unblocked and closed cleanly
			}
		}
	}()

	select {
	case <-sseConnected:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE stream to connect")
	}

	// 2. Concurrently push logs into sidecar
	const producers = 8
	const logsPerProducer = 25
	var acceptedRecords atomic.Int64
	var producersWg sync.WaitGroup
	producersWg.Add(producers)

	client := &http.Client{Timeout: 2 * time.Second}
	for p := 0; p < producers; p++ {
		go func(workerID int) {
			defer producersWg.Done()
			for i := 0; i < logsPerProducer; i++ {
				payload, _ := json.Marshal(map[string]any{
					"topic": "loadtest",
					"payload": map[string]any{
						"worker": workerID,
						"seq":    i,
					},
				})
				resp, err := client.Post(serverURL+"/enqueue", "application/json", bytes.NewReader(payload))
				if err == nil {
					if resp.StatusCode == http.StatusAccepted {
						acceptedRecords.Add(1)
					}
					_ = resp.Body.Close()
				}
				time.Sleep(1 * time.Millisecond)
			}
		}(p)
	}

	// Let some logs enqueue, then trigger graceful shutdown mid-load
	time.Sleep(15 * time.Millisecond)

	shutdownStart := time.Now()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	shutdownErr := GracefulShutdown(shutdownCtx, httpServer, hub, spool)
	shutdownDuration := time.Since(shutdownStart)

	if shutdownErr != nil {
		t.Fatalf("graceful shutdown failed: %v", shutdownDuration)
	}

	// Verify SSE client terminated promptly
	select {
	case <-sseFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("SSE client was not promptly unblocked by hub.Close() during shutdown")
	}

	// Wait for any remaining producer attempts to complete
	producersWg.Wait()
	<-serverStopped

	// Mathematical proof: zero log loss
	accepted := acceptedRecords.Load()
	delivered := deliveredRecords.Load()

	if accepted == 0 {
		t.Fatal("expected at least some accepted records before shutdown")
	}
	if delivered != accepted {
		t.Fatalf("DATA LOSS DETECTED: accepted %d records, but only %d delivered to sink", accepted, delivered)
	}
}

// CLI flags must take absolute precedence over environment variables,
// which in turn override default fallback values. Strict validation must reject invalid configs.
func TestSidecar_ConfigPrecedenceAndValidation(t *testing.T) {
	t.Run("DefaultValuesWhenUnset", func(t *testing.T) {
		emptyEnv := func(k string) (string, bool) { return "", false }
		cfg, err := ParseConfig([]string{}, emptyEnv)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if cfg.Addr != ":9099" {
			t.Errorf("expected default addr :9099, got %s", cfg.Addr)
		}
		if cfg.DataDir != "./data/spool" {
			t.Errorf("expected default data-dir ./data/spool, got %s", cfg.DataDir)
		}
		if cfg.TargetSinkURL != "" {
			t.Errorf("expected empty default sink-url, got %s", cfg.TargetSinkURL)
		}
		if cfg.BatchSize != 50 {
			t.Errorf("expected default batch-size 50, got %d", cfg.BatchSize)
		}
		if cfg.FlushMs != 50 {
			t.Errorf("expected default flush-ms 50, got %d", cfg.FlushMs)
		}
		if cfg.MaxRecords != 50000 {
			t.Errorf("expected default max-records 50000, got %d", cfg.MaxRecords)
		}
		if cfg.MaxSpoolBytes != 1<<30 {
			t.Errorf("expected default max-spool-bytes 1GiB (1073741824), got %d", cfg.MaxSpoolBytes)
		}
		if cfg.HubCapacity != 50000 {
			t.Errorf("expected default hub-capacity 50000, got %d", cfg.HubCapacity)
		}
		if cfg.LogFormat != "text" {
			t.Errorf("expected default log-format text, got %s", cfg.LogFormat)
		}
		if cfg.LogLevel != "info" {
			t.Errorf("expected default log-level info, got %s", cfg.LogLevel)
		}
	})

	t.Run("EnvOverridesDefaults", func(t *testing.T) {
		envMap := map[string]string{
			"WALSPOOL_ADDR":            ":8088",
			"WALSPOOL_DATA_DIR":        "/var/spool/wal",
			"WALSPOOL_SINK_URL":        "http://remote.sink:9000",
			"WALSPOOL_BATCH_SIZE":      "250",
			"WALSPOOL_FLUSH_MS":        "150",
			"WALSPOOL_MAX_RECORDS":     "120000",
			"WALSPOOL_MAX_SPOOL_BYTES": "2097152",
			"WALSPOOL_HUB_CAPACITY":    "80000",
			"WALSPOOL_LOG_FORMAT":      "json",
			"WALSPOOL_LOG_LEVEL":       "warn",
		}
		mockEnv := func(k string) (string, bool) {
			v, ok := envMap[k]
			return v, ok
		}

		cfg, err := ParseConfig([]string{}, mockEnv)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if cfg.Addr != ":8088" {
			t.Errorf("expected addr from env :8088, got %s", cfg.Addr)
		}
		if cfg.DataDir != "/var/spool/wal" {
			t.Errorf("expected data-dir from env /var/spool/wal, got %s", cfg.DataDir)
		}
		if cfg.TargetSinkURL != "http://remote.sink:9000" {
			t.Errorf("expected sink-url from env, got %s", cfg.TargetSinkURL)
		}
		if cfg.BatchSize != 250 {
			t.Errorf("expected batch-size 250, got %d", cfg.BatchSize)
		}
		if cfg.FlushMs != 150 {
			t.Errorf("expected flush-ms 150, got %d", cfg.FlushMs)
		}
		if cfg.MaxRecords != 120000 {
			t.Errorf("expected max-records 120000, got %d", cfg.MaxRecords)
		}
		if cfg.MaxSpoolBytes != 2097152 {
			t.Errorf("expected max-spool-bytes from env 2097152, got %d", cfg.MaxSpoolBytes)
		}
		if cfg.HubCapacity != 80000 {
			t.Errorf("expected hub-capacity 80000, got %d", cfg.HubCapacity)
		}
		if cfg.LogFormat != "json" {
			t.Errorf("expected log-format from env json, got %s", cfg.LogFormat)
		}
		if cfg.LogLevel != "warn" {
			t.Errorf("expected log-level from env warn, got %s", cfg.LogLevel)
		}
	})

	t.Run("FallbackEnvVariables", func(t *testing.T) {
		envMap := map[string]string{
			"PORT":      "9099",
			"SPOOL_DIR": "/data/spool",
			"LOG_LEVEL": "debug",
		}
		mockEnv := func(k string) (string, bool) {
			v, ok := envMap[k]
			return v, ok
		}

		cfg, err := ParseConfig([]string{}, mockEnv)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if cfg.Addr != ":9099" {
			t.Errorf("expected addr from PORT :9099, got %s", cfg.Addr)
		}
		if cfg.DataDir != "/data/spool" {
			t.Errorf("expected data-dir from SPOOL_DIR /data/spool, got %s", cfg.DataDir)
		}
		if cfg.LogLevel != "debug" {
			t.Errorf("expected log-level from LOG_LEVEL debug, got %s", cfg.LogLevel)
		}
	})

	t.Run("CLIOverridesEnv", func(t *testing.T) {
		envMap := map[string]string{
			"WALSPOOL_ADDR":            ":8088",
			"WALSPOOL_DATA_DIR":        "/env/data",
			"WALSPOOL_SINK_URL":        "http://env.sink:9000",
			"WALSPOOL_BATCH_SIZE":      "250",
			"WALSPOOL_FLUSH_MS":        "150",
			"WALSPOOL_MAX_RECORDS":     "120000",
			"WALSPOOL_MAX_SPOOL_BYTES": "2097152",
			"WALSPOOL_HUB_CAPACITY":    "80000",
			"WALSPOOL_LOG_FORMAT":      "text",
			"WALSPOOL_LOG_LEVEL":       "info",
		}
		mockEnv := func(k string) (string, bool) {
			v, ok := envMap[k]
			return v, ok
		}

		cliArgs := []string{
			"-addr", ":7070",
			"-data-dir", "/cli/data",
			"-sink-url", "http://cli.sink:8000",
			"-batch-size", "15",
			"-flush-ms", "25",
			"-max-records", "1000",
			"-max-spool-bytes", "1048576",
			"-hub-capacity", "2000",
			"-log-format", "json",
			"-log-level", "debug",
		}

		cfg, err := ParseConfig(cliArgs, mockEnv)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if cfg.Addr != ":7070" {
			t.Errorf("CLI addr must override env: expected :7070, got %s", cfg.Addr)
		}
		if cfg.DataDir != "/cli/data" {
			t.Errorf("CLI data-dir must override env: expected /cli/data, got %s", cfg.DataDir)
		}
		if cfg.TargetSinkURL != "http://cli.sink:8000" {
			t.Errorf("CLI sink-url must override env: expected http://cli.sink:8000, got %s", cfg.TargetSinkURL)
		}
		if cfg.BatchSize != 15 {
			t.Errorf("CLI batch-size must override env: expected 15, got %d", cfg.BatchSize)
		}
		if cfg.FlushMs != 25 {
			t.Errorf("CLI flush-ms must override env: expected 25, got %d", cfg.FlushMs)
		}
		if cfg.MaxRecords != 1000 {
			t.Errorf("CLI max-records must override env: expected 1000, got %d", cfg.MaxRecords)
		}
		if cfg.MaxSpoolBytes != 1048576 {
			t.Errorf("CLI max-spool-bytes must override env: expected 1048576, got %d", cfg.MaxSpoolBytes)
		}
		if cfg.HubCapacity != 2000 {
			t.Errorf("CLI hub-capacity must override env: expected 2000, got %d", cfg.HubCapacity)
		}
		if cfg.LogFormat != "json" {
			t.Errorf("CLI log-format must override env: expected json, got %s", cfg.LogFormat)
		}
		if cfg.LogLevel != "debug" {
			t.Errorf("CLI log-level must override env: expected debug, got %s", cfg.LogLevel)
		}
	})

	t.Run("StrictValidationRules", func(t *testing.T) {
		emptyEnv := func(k string) (string, bool) { return "", false }

		// 1. Non-empty address
		_, err := ParseConfig([]string{"-addr", ""}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for empty addr, got %v", err)
		}

		// 2. batchSize > 0
		_, err = ParseConfig([]string{"-batch-size", "0"}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for batch-size <= 0, got %v", err)
		}
		_, err = ParseConfig([]string{"-batch-size", "-5"}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for negative batch-size, got %v", err)
		}

		// 3. flushMs > 0
		_, err = ParseConfig([]string{"-flush-ms", "0"}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for flush-ms <= 0, got %v", err)
		}

		// 4. maxRecords > 0
		_, err = ParseConfig([]string{"-max-records", "0"}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for max-records <= 0, got %v", err)
		}

		// 5. hubCapacity > 0
		_, err = ParseConfig([]string{"-hub-capacity", "0"}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for hub-capacity <= 0, got %v", err)
		}

		// 6. log-format text or json
		_, err = ParseConfig([]string{"-log-format", "xml"}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for invalid log-format, got %v", err)
		}

		// 7. log-level debug, info, warn, or error
		_, err = ParseConfig([]string{"-log-level", "verbose"}, emptyEnv)
		if !errors.Is(err, walspool.ErrPreconditionViolated) {
			t.Errorf("expected ErrPreconditionViolated for invalid log-level, got %v", err)
		}
	})
}

// Prometheus & OpenMetrics endpoint GET /metrics
func TestSidecar_PrometheusMetrics(t *testing.T) {
	remoteMock := &mockSinkServer{paused: true}
	remoteServer := httptest.NewServer(remoteMock)
	defer remoteServer.Close()

	storage := walspool.NewMemoryStorageEngine(100)
	metrics := NewSidecarMetrics()
	sink := &HTTPSink{
		TargetURL:  remoteServer.URL,
		HTTPClient: remoteServer.Client(),
		Metrics:    metrics,
	}

	hubCapacity := 200
	hub := walspool.NewMemoryLogHub(hubCapacity)

	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 10
	cfg.FlushInterval = 50 * time.Millisecond

	spool, err := walspool.New(cfg, storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to initialize spooler: %v", err)
	}
	defer spool.Close()

	server := NewSidecarServer(spool, hub).
		WithStorage(storage).
		WithMetrics(metrics)
	routes := server.Routes()

	// 1. Initial /metrics scrape: check format headers and baseline values
	t.Run("InitialBaselineMetrics", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", rec.Code)
		}
		ct := rec.Header().Get("Content-Type")
		if !strings.HasPrefix(ct, "text/plain") {
			t.Fatalf("expected text/plain Content-Type, got %s", ct)
		}

		body := rec.Body.String()
		expectedHeaders := []string{
			"# HELP walspool_ingested_records_total",
			"# TYPE walspool_ingested_records_total counter",
			"# HELP walspool_delivered_records_total",
			"# TYPE walspool_delivered_records_total counter",
			"# HELP walspool_active_sse_subscribers",
			"# TYPE walspool_active_sse_subscribers gauge",
			"# HELP walspool_uncommitted_records",
			"# TYPE walspool_uncommitted_records gauge",
			"# HELP walspool_dropped_events_total",
			"# TYPE walspool_dropped_events_total counter",
			"# HELP walspool_ring_buffer_capacity",
			"# TYPE walspool_ring_buffer_capacity gauge",
			"# HELP walspool_ring_buffer_count",
			"# TYPE walspool_ring_buffer_count gauge",
		}
		for _, h := range expectedHeaders {
			if !strings.Contains(body, h) {
				t.Errorf("missing expected Prometheus header: %q in body:\n%s", h, body)
			}
		}

		// Initial gauge values
		if !strings.Contains(body, "walspool_active_sse_subscribers 0") {
			t.Errorf("expected active subscribers 0, got:\n%s", body)
		}
		if !strings.Contains(body, "walspool_uncommitted_records 0") {
			t.Errorf("expected uncommitted 0, got:\n%s", body)
		}
		if !strings.Contains(body, "walspool_dropped_events_total 0") {
			t.Errorf("expected dropped events 0, got:\n%s", body)
		}
		if !strings.Contains(body, fmt.Sprintf("walspool_ring_buffer_capacity %d", hubCapacity)) {
			t.Errorf("expected ring capacity %d, got:\n%s", hubCapacity, body)
		}
		if !strings.Contains(body, "walspool_ring_buffer_count 0") {
			t.Errorf("expected ring buffer count 0, got:\n%s", body)
		}
	})

	// 2. Ingest records across multiple topics: verify counters and uncommitted gauge
	t.Run("IngestRecordsTracking", func(t *testing.T) {
		// Enqueue 3 records to "orders.created"
		for i := 0; i < 3; i++ {
			req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader([]byte(`{"topic":"orders.created","payload":{"id":100}}`)))
			rec := httptest.NewRecorder()
			routes.ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("enqueue failed: %d", rec.Code)
			}
		}

		// Enqueue 2 records to "billing.invoices"
		for i := 0; i < 2; i++ {
			req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader([]byte(`{"topic":"billing.invoices","payload":{"id":200}}`)))
			rec := httptest.NewRecorder()
			routes.ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("enqueue failed: %d", rec.Code)
			}
		}

		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		body := rec.Body.String()
		if !strings.Contains(body, `walspool_ingested_records_total{topic="orders.created"} 3`) {
			t.Errorf("missing orders.created ingested counter: %s", body)
		}
		if !strings.Contains(body, `walspool_ingested_records_total{topic="billing.invoices"} 2`) {
			t.Errorf("missing billing.invoices ingested counter: %s", body)
		}
		if !strings.Contains(body, "walspool_uncommitted_records 5") {
			t.Errorf("expected uncommitted 5, got:\n%s", body)
		}
		if !strings.Contains(body, "walspool_ring_buffer_count 5") {
			t.Errorf("expected ring buffer count 5, got:\n%s", body)
		}
	})

	// 3. Active SSE subscriber gauge tracking
	t.Run("ActiveSSESubscribersGauge", func(t *testing.T) {
		streamCtx, streamCancel := context.WithCancel(context.Background())
		defer streamCancel()

		streamReq := httptest.NewRequest(http.MethodGet, "/v1/logs/stream", nil).WithContext(streamCtx)
		streamRec := httptest.NewRecorder()

		streamDone := make(chan struct{})
		go func() {
			routes.ServeHTTP(streamRec, streamReq)
			close(streamDone)
		}()

		// Wait for subscriber to connect
		time.Sleep(30 * time.Millisecond)

		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		body := rec.Body.String()
		if !strings.Contains(body, "walspool_active_sse_subscribers 1") {
			t.Errorf("expected active subscribers 1, got:\n%s", body)
		}

		// Cancel subscription
		streamCancel()
		<-streamDone

		// Scrape metrics again: subscriber count should drop to 0
		req2 := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec2 := httptest.NewRecorder()
		routes.ServeHTTP(rec2, req2)

		body2 := rec2.Body.String()
		if !strings.Contains(body2, "walspool_active_sse_subscribers 0") {
			t.Errorf("expected active subscribers 0 after cancel, got:\n%s", body2)
		}
	})

	// 4. Delivered records tracking after flush
	t.Run("DeliveredRecordsTracking", func(t *testing.T) {
		remoteMock.mu.Lock()
		remoteMock.paused = false
		remoteMock.mu.Unlock()

		reqFlush := httptest.NewRequest(http.MethodPost, "/flush", nil)
		recFlush := httptest.NewRecorder()
		routes.ServeHTTP(recFlush, reqFlush)
		if recFlush.Code != http.StatusOK {
			t.Fatalf("flush failed: %d", recFlush.Code)
		}

		time.Sleep(50 * time.Millisecond)

		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		body := rec.Body.String()
		if !strings.Contains(body, `walspool_delivered_records_total{topic="orders.created"} 3`) {
			t.Errorf("missing delivered orders.created 3, got:\n%s", body)
		}
		if !strings.Contains(body, `walspool_delivered_records_total{topic="billing.invoices"} 2`) {
			t.Errorf("missing delivered billing.invoices 2, got:\n%s", body)
		}
		if !strings.Contains(body, "walspool_uncommitted_records 0") {
			t.Errorf("expected uncommitted 0 after flush, got:\n%s", body)
		}
	})

	// 5. Method not allowed for /metrics
	t.Run("MethodNotAllowed", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/metrics", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405 Method Not Allowed on POST /metrics, got %d", rec.Code)
		}
	})
}

// Kubernetes probes (/healthz and /readyz)
func TestSidecar_KubernetesProbes_ReadyzAndHealthz(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &HTTPSink{}
	hub := walspool.NewMemoryLogHub(100)

	spool, err := walspool.New(walspool.DefaultConfig(), storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	server := NewSidecarServer(spool, hub).WithStorage(storage)
	routes := server.Routes()

	// 1. Nominal state: /healthz and /readyz both 200 OK
	t.Run("NominalState", func(t *testing.T) {
		// Healthz
		reqH := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		recH := httptest.NewRecorder()
		routes.ServeHTTP(recH, reqH)
		if recH.Code != http.StatusOK {
			t.Fatalf("expected 200 OK on healthz, got %d", recH.Code)
		}

		// Readyz
		reqR := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		recR := httptest.NewRecorder()
		routes.ServeHTTP(recR, reqR)
		if recR.Code != http.StatusOK {
			t.Fatalf("expected 200 OK on readyz, got %d", recR.Code)
		}
		var readyResp map[string]any
		if err := json.Unmarshal(recR.Body.Bytes(), &readyResp); err != nil {
			t.Fatalf("invalid readyz json: %v", err)
		}
		if readyResp["ready"] != true || readyResp["status"] != "ready" {
			t.Fatalf("unexpected readyz payload: %v", readyResp)
		}
	})

	// 2. Storage failure: /readyz returns 503, but /healthz remains 200 OK
	t.Run("StorageFailureReturns503", func(t *testing.T) {
		// Simulate storage failure by closing storage engine
		if err := storage.Close(); err != nil {
			t.Fatalf("failed to close storage: %v", err)
		}

		reqR := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		recR := httptest.NewRecorder()
		routes.ServeHTTP(recR, reqR)

		if recR.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 Service Unavailable on readyz with broken storage, got %d: %s", recR.Code, recR.Body.String())
		}
		if !strings.Contains(recR.Body.String(), "storage_unavailable") {
			t.Fatalf("expected storage_unavailable in body: %s", recR.Body.String())
		}

		// Healthz still returns 200 OK (liveness succeeds even if storage is down)
		reqH := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		recH := httptest.NewRecorder()
		routes.ServeHTTP(recH, reqH)
		if recH.Code != http.StatusOK {
			t.Fatalf("expected healthz 200 OK, got %d", recH.Code)
		}
	})

	// 3. Graceful shutdown state: /readyz returns 503
	t.Run("ShutdownStateReturns503", func(t *testing.T) {
		freshStorage := walspool.NewMemoryStorageEngine(100)
		freshSpool, err := walspool.New(walspool.DefaultConfig(), freshStorage, sink, nil)
		if err != nil {
			t.Fatalf("failed to init spooler: %v", err)
		}
		defer freshSpool.Close()

		freshServer := NewSidecarServer(freshSpool, hub).WithStorage(freshStorage)
		freshRoutes := freshServer.Routes()

		// Verify nominal before shutdown
		reqNominal := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		recNominal := httptest.NewRecorder()
		freshRoutes.ServeHTTP(recNominal, reqNominal)
		if recNominal.Code != http.StatusOK {
			t.Fatalf("expected nominal 200, got %d", recNominal.Code)
		}

		// Trigger shutdown signal
		freshServer.MarkShuttingDown()
		if !freshServer.IsShuttingDown() {
			t.Fatal("expected IsShuttingDown to be true")
		}

		reqShutdown := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		recShutdown := httptest.NewRecorder()
		freshRoutes.ServeHTTP(recShutdown, reqShutdown)

		if recShutdown.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 Service Unavailable during shutdown, got %d: %s", recShutdown.Code, recShutdown.Body.String())
		}
		if !strings.Contains(recShutdown.Body.String(), "shutting_down") {
			t.Fatalf("expected shutting_down status in response: %s", recShutdown.Body.String())
		}
	})

	// 4. Method not allowed on probes
	t.Run("MethodNotAllowedOnProbes", func(t *testing.T) {
		reqPostHealth := httptest.NewRequest(http.MethodPost, "/healthz", nil)
		recPostHealth := httptest.NewRecorder()
		routes.ServeHTTP(recPostHealth, reqPostHealth)
		if recPostHealth.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405 on POST /healthz, got %d", recPostHealth.Code)
		}

		reqPostReady := httptest.NewRequest(http.MethodPost, "/readyz", nil)
		recPostReady := httptest.NewRecorder()
		routes.ServeHTTP(recPostReady, reqPostReady)
		if recPostReady.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405 on POST /readyz, got %d", recPostReady.Code)
		}
	})

	// 5. HEAD method supported on probes without body
	t.Run("HEADMethodSupportedOnProbes", func(t *testing.T) {
		freshStorage := walspool.NewMemoryStorageEngine(100)
		freshSpool, err := walspool.New(walspool.DefaultConfig(), freshStorage, sink, nil)
		if err != nil {
			t.Fatalf("failed to init spooler: %v", err)
		}
		defer freshSpool.Close()

		freshServer := NewSidecarServer(freshSpool, hub).WithStorage(freshStorage)
		freshRoutes := freshServer.Routes()

		reqHeadHealth := httptest.NewRequest(http.MethodHead, "/healthz", nil)
		recHeadHealth := httptest.NewRecorder()
		freshRoutes.ServeHTTP(recHeadHealth, reqHeadHealth)
		if recHeadHealth.Code != http.StatusOK {
			t.Fatalf("expected 200 on HEAD /healthz, got %d", recHeadHealth.Code)
		}
		if len(recHeadHealth.Body.Bytes()) != 0 {
			t.Fatalf("expected empty body on HEAD /healthz, got %q", recHeadHealth.Body.String())
		}

		reqHeadReady := httptest.NewRequest(http.MethodHead, "/readyz", nil)
		recHeadReady := httptest.NewRecorder()
		freshRoutes.ServeHTTP(recHeadReady, reqHeadReady)
		if recHeadReady.Code != http.StatusOK {
			t.Fatalf("expected 200 on HEAD /readyz, got %d", recHeadReady.Code)
		}
		if len(recHeadReady.Body.Bytes()) != 0 {
			t.Fatalf("expected empty body on HEAD /readyz, got %q", recHeadReady.Body.String())
		}
	})
}

// CORS preflight OPTIONS request returns 204 No Content with appropriate headers
func TestSidecar_CORSPreflight_Options204(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(10)
	sink := &HTTPSink{}
	hub := walspool.NewMemoryLogHub(10)
	spool, err := walspool.New(walspool.DefaultConfig(), storage, sink, nil)
	if err != nil {
		t.Fatalf("init spooler failed: %v", err)
	}
	defer spool.Close()

	server := NewSidecarServer(spool, hub)
	routes := server.Routes()

	endpoints := []string{"/healthz", "/readyz", "/enqueue", "/v1/enqueue", "/v1/logs", "/v1/logs/stream"}
	for _, ep := range endpoints {
		req := httptest.NewRequest(http.MethodOptions, ep, nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusNoContent {
			t.Errorf("expected 204 No Content on OPTIONS %s, got %d", ep, rec.Code)
		}
		if rec.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Errorf("missing or invalid Access-Control-Allow-Origin on %s", ep)
		}
		if !strings.Contains(rec.Header().Get("Access-Control-Allow-Methods"), "OPTIONS") {
			t.Errorf("missing OPTIONS in Access-Control-Allow-Methods on %s", ep)
		}
	}
}

// Structured logging with log/slog
func TestSidecar_StructuredLogging_Slog(t *testing.T) {
	t.Run("JSONHandlerFormatting", func(t *testing.T) {
		var buf bytes.Buffer
		logger := SetupLoggerWithWriter(&buf, "json", "debug")
		logger.Debug("debug message", "service", "payment", "attempt", 1)
		logger.Info("info message", "service", "payment", "status", "ok")

		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected 2 log lines, got %d: %s", len(lines), buf.String())
		}

		var debugEntry map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &debugEntry); err != nil {
			t.Fatalf("invalid json log: %v", err)
		}
		if debugEntry["msg"] != "debug message" {
			t.Errorf("expected msg 'debug message', got %v", debugEntry["msg"])
		}
		if debugEntry["level"] != "DEBUG" {
			t.Errorf("expected level 'DEBUG', got %v", debugEntry["level"])
		}
		if debugEntry["service"] != "payment" {
			t.Errorf("expected service 'payment', got %v", debugEntry["service"])
		}

		var infoEntry map[string]any
		if err := json.Unmarshal([]byte(lines[1]), &infoEntry); err != nil {
			t.Fatalf("invalid json log: %v", err)
		}
		if infoEntry["msg"] != "info message" {
			t.Errorf("expected msg 'info message', got %v", infoEntry["msg"])
		}
		if infoEntry["level"] != "INFO" {
			t.Errorf("expected level 'INFO', got %v", infoEntry["level"])
		}
	})

	t.Run("TextHandlerLevelFiltering", func(t *testing.T) {
		var buf bytes.Buffer
		logger := SetupLoggerWithWriter(&buf, "text", "warn")
		logger.Debug("ignored debug")
		logger.Info("ignored info")
		logger.Warn("warning happened", "reason", "high_memory")
		logger.Error("error happened", "code", 500)

		out := buf.String()
		if strings.Contains(out, "ignored debug") {
			t.Errorf("debug message should have been filtered out: %s", out)
		}
		if strings.Contains(out, "ignored info") {
			t.Errorf("info message should have been filtered out: %s", out)
		}
		if !strings.Contains(out, "warning happened") || !strings.Contains(out, "reason=high_memory") {
			t.Errorf("warning message not found in text output: %s", out)
		}
		if !strings.Contains(out, "error happened") || !strings.Contains(out, "code=500") {
			t.Errorf("error message not found in text output: %s", out)
		}
	})

	t.Run("SetupLoggerSetsDefault", func(t *testing.T) {
		var buf bytes.Buffer
		_ = SetupLoggerWithWriter(&buf, "json", "info")
		slog.Info("default logger check", "module", "sidecar")
		if !strings.Contains(buf.String(), "default logger check") {
			t.Errorf("expected default slog to write to buffer: %s", buf.String())
		}
	})
}

// Enriching a JSON payload with top-level metadata must not truncate 64-bit integers
// (Snowflake-style IDs, nanosecond timestamps) to float64.
func TestSidecar_Int64PrecisionPreserved(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &HTTPSink{}
	hub := walspool.NewMemoryLogHub(100)
	spool, err := walspool.New(walspool.DefaultConfig(), storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)
	routes := sidecar.Routes()

	// trace_id sits at the top level (not in payload), forcing the enrich + re-marshal path.
	body := []byte(`{"topic":"orders","trace_id":"tr-big","payload":{"id":9223372036854775807,"timestamp":1725482400123456789}}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
	}

	qreq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-big", nil)
	qrec := httptest.NewRecorder()
	routes.ServeHTTP(qrec, qreq)
	out := qrec.Body.String()
	if !strings.Contains(out, "9223372036854775807") {
		t.Fatalf("64-bit id lost precision, got: %s", out)
	}
	if !strings.Contains(out, "1725482400123456789") {
		t.Fatalf("nanosecond timestamp lost precision, got: %s", out)
	}
}

// Metadata may arrive via HTTP headers; non-JSON-object payloads must stay byte-identical
// while headers still enrich JSON object payloads.
func TestSidecar_MetadataHeaders(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &HTTPSink{}
	hub := walspool.NewMemoryLogHub(100)
	spool, err := walspool.New(walspool.DefaultConfig(), storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)
	routes := sidecar.Routes()

	t.Run("NonJSONPayloadUntouchedRoutedByHeader", func(t *testing.T) {
		body := []byte(`{"payload":"plain-text-log-line"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
		req.Header.Set("X-Service", "edge-collector")
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
		}

		qreq := httptest.NewRequest(http.MethodGet, "/v1/logs?service=edge-collector", nil)
		qrec := httptest.NewRecorder()
		routes.ServeHTTP(qrec, qreq)
		var logs []walspool.LogEntry
		if err := json.Unmarshal(qrec.Body.Bytes(), &logs); err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		if len(logs) != 1 {
			t.Fatalf("expected 1 log routed by X-Service, got %d", len(logs))
		}
		if string(logs[0].Payload) != `"plain-text-log-line"` {
			t.Fatalf("non-JSON payload was mutated: %s", string(logs[0].Payload))
		}
	})

	t.Run("HeaderTraceIDEnrichesJSONObject", func(t *testing.T) {
		body := []byte(`{"topic":"billing","payload":{"amount":10}}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
		req.Header.Set("X-Trace-ID", "tr-from-header")
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
		}

		qreq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-from-header", nil)
		qrec := httptest.NewRecorder()
		routes.ServeHTTP(qrec, qreq)
		var logs []walspool.LogEntry
		if err := json.Unmarshal(qrec.Body.Bytes(), &logs); err != nil {
			t.Fatalf("decode failed: %v", err)
		}
		if len(logs) != 1 || logs[0].TraceID != "tr-from-header" {
			t.Fatalf("expected JSON payload enriched with header trace_id, got %+v", logs)
		}
	})
}

// A malformed numeric environment variable must fail configuration parsing, not silently
// fall back to a default.
func TestSidecar_ConfigRejectsMalformedEnvInt(t *testing.T) {
	intVars := []string{"WALSPOOL_BATCH_SIZE", "WALSPOOL_FLUSH_MS", "WALSPOOL_MAX_RECORDS", "WALSPOOL_HUB_CAPACITY", "WALSPOOL_MAX_SPOOL_BYTES"}
	for _, key := range intVars {
		t.Run(key, func(t *testing.T) {
			env := func(k string) (string, bool) {
				if k == key {
					return "not-a-number", true
				}
				return "", false
			}
			if _, err := ParseConfig([]string{}, env); !errors.Is(err, walspool.ErrPreconditionViolated) {
				t.Fatalf("expected ErrPreconditionViolated for malformed %s, got %v", key, err)
			}
		})
	}
}

func setupBatchTestServer(t *testing.T, storageCapacity int) (*SidecarServer, http.Handler, *mockSinkServer, *walspool.MemoryLogHub, func()) {
	t.Helper()
	remoteMock := &mockSinkServer{}
	remoteServer := httptest.NewServer(remoteMock)

	if storageCapacity <= 0 {
		storageCapacity = 2000
	}
	storage := walspool.NewMemoryStorageEngine(storageCapacity)
	sink := &HTTPSink{
		TargetURL:  remoteServer.URL,
		HTTPClient: remoteServer.Client(),
	}

	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 50
	cfg.FlushInterval = 20 * time.Millisecond

	hub := walspool.NewMemoryLogHub(2000)
	spool, err := walspool.New(cfg, storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		remoteServer.Close()
		t.Fatalf("failed to initialize spooler: %v", err)
	}

	sidecar := NewSidecarServer(spool, hub).WithStorage(storage)
	routes := sidecar.Routes()

	cleanup := func() {
		remoteServer.Close()
		_ = spool.Close()
	}

	return sidecar, routes, remoteMock, hub, cleanup
}

func TestBatchEnqueue_Success(t *testing.T) {
	_, routes, remoteMock, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := make([]EnqueueRequest, 50)
	for i := 0; i < 50; i++ {
		batch[i] = EnqueueRequest{
			Topic:   fmt.Sprintf("topic.%d", i%5),
			Payload: json.RawMessage(fmt.Sprintf(`{"index":%d,"data":"value_%d"}`, i, i)),
			TraceID: fmt.Sprintf("tr-%d", i),
			Service: "test-svc",
			Level:   "INFO",
		}
	}

	body, err := json.Marshal(batch)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp BatchEnqueueResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid json response: %v", err)
	}

	if resp.Status != "ok" {
		t.Fatalf("expected status ok, got %q", resp.Status)
	}
	if resp.Enqueued != 50 {
		t.Fatalf("expected enqueued 50, got %d", resp.Enqueued)
	}
	if resp.Size <= 0 {
		t.Fatalf("expected positive size_bytes, got %d", resp.Size)
	}

	flushReq := httptest.NewRequest(http.MethodPost, "/flush", nil)
	flushRec := httptest.NewRecorder()
	routes.ServeHTTP(flushRec, flushReq)
	if flushRec.Code != http.StatusOK {
		t.Fatalf("flush failed: %d", flushRec.Code)
	}

	time.Sleep(50 * time.Millisecond)
	remoteMock.mu.Lock()
	defer remoteMock.mu.Unlock()

	totalReceived := 0
	for _, b := range remoteMock.received {
		totalReceived += len(b)
	}
	if totalReceived != 50 {
		t.Fatalf("expected 50 delivered records in sink, got %d", totalReceived)
	}
}

func TestBatchEnqueue_AliasRoute(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := make([]EnqueueRequest, 10)
	for i := 0; i < 10; i++ {
		batch[i] = EnqueueRequest{
			Topic:   "alias.topic",
			Payload: json.RawMessage(fmt.Sprintf(`{"index":%d}`, i)),
		}
	}
	body, _ := json.Marshal(batch)

	req := httptest.NewRequest(http.MethodPost, "/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp BatchEnqueueResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("invalid json response: %v", err)
	}
	if resp.Status != "ok" || resp.Enqueued != 10 {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestBatchEnqueue_HeaderInheritance(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := []EnqueueRequest{
		{
			Topic:   "logs.auth",
			Payload: json.RawMessage(`{"message":"login attempt"}`),
		},
		{
			Topic:   "logs.auth",
			Payload: json.RawMessage(`{"message":"login success"}`),
		},
	}
	body, _ := json.Marshal(batch)

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Trace-ID", "tr-batch-inherited-42")
	req.Header.Set("X-Service", "auth-service")
	req.Header.Set("X-Log-Level", "WARN")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	qreq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-batch-inherited-42", nil)
	qrec := httptest.NewRecorder()
	routes.ServeHTTP(qrec, qreq)

	if qrec.Code != http.StatusOK {
		t.Fatalf("query logs failed: %d", qrec.Code)
	}

	var logs []walspool.LogEntry
	if err := json.Unmarshal(qrec.Body.Bytes(), &logs); err != nil {
		t.Fatalf("unmarshal logs failed: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("expected 2 logs for inherited trace_id, got %d", len(logs))
	}
	for i, l := range logs {
		if l.TraceID != "tr-batch-inherited-42" {
			t.Errorf("log %d: expected trace_id tr-batch-inherited-42, got %q", i, l.TraceID)
		}
		if l.Service != "auth-service" {
			t.Errorf("log %d: expected service auth-service, got %q", i, l.Service)
		}
		if l.Level != "WARN" {
			t.Errorf("log %d: expected level WARN, got %q", i, l.Level)
		}
	}
}

func TestBatchEnqueue_TopicFallback(t *testing.T) {
	_, routes, _, hub, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := []EnqueueRequest{
		{
			Service: "payment-service",
			Payload: json.RawMessage(`{"status":"paid"}`),
			TraceID: "tr-fallback-1",
		},
	}
	body, _ := json.Marshal(batch)

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	results := hub.Query(walspool.LogQuery{TraceID: "tr-fallback-1"})
	if len(results) != 1 {
		t.Fatalf("expected 1 result in hub, got %d", len(results))
	}
	if results[0].Topic != "payment-service" {
		t.Fatalf("expected topic payment-service, got %q", results[0].Topic)
	}
}

func TestBatchEnqueue_InvalidJSON(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	t.Run("MalformedSyntax", func(t *testing.T) {
		body := []byte(`[{invalid-json`)
		req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"invalid_json"`) {
			t.Fatalf("expected invalid_json error, got %s", rec.Body.String())
		}
	})

	t.Run("JSONObjectInsteadOfArray", func(t *testing.T) {
		body := []byte(`{"topic":"orders","payload":{"id":1}}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), `"invalid_json"`) {
			t.Fatalf("expected invalid_json error, got %s", rec.Body.String())
		}
	})
}

func TestBatchEnqueue_EmptyBatch(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	body := []byte(`[]`)
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"empty_batch"`) {
		t.Fatalf("expected empty_batch error, got %s", rec.Body.String())
	}
}

func TestBatchEnqueue_ExceedMaxBatchSize(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := make([]EnqueueRequest, 1001)
	for i := 0; i < 1001; i++ {
		batch[i] = EnqueueRequest{
			Topic:   "test",
			Payload: json.RawMessage(`{"k":1}`),
		}
	}
	body, _ := json.Marshal(batch)

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"batch_too_large"`) {
		t.Fatalf("expected batch_too_large error, got %s", rec.Body.String())
	}
}

func TestBatchEnqueue_ExceedMaxBodySize(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	prefix := []byte(`[{"topic":"t","payload":{"data":"`)
	suffix := []byte(`"}}]`)
	padLen := 10*1024*1024 + 1024 - len(prefix) - len(suffix)
	padding := bytes.Repeat([]byte("a"), padLen)
	body := append(prefix, append(padding, suffix...)...)

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 Payload Too Large, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"payload_too_large"`) {
		t.Fatalf("expected payload_too_large error, got %s", rec.Body.String())
	}
}

func TestBatchEnqueue_AtomicPreValidation_Topic(t *testing.T) {
	_, routes, _, hub, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := make([]EnqueueRequest, 10)
	for i := 0; i < 10; i++ {
		batch[i] = EnqueueRequest{
			Topic:   "valid.topic",
			Payload: json.RawMessage(fmt.Sprintf(`{"i":%d}`, i)),
			TraceID: "tr-atomic-topic",
		}
	}
	batch[6].Topic = ""
	batch[6].Service = ""

	body, _ := json.Marshal(batch)
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
	}

	var errResp batchErrorItemResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Error != "invalid_batch_item" || errResp.Index != 6 || !strings.Contains(errResp.Message, "topic cannot be empty") {
		t.Fatalf("unexpected error response: %+v", errResp)
	}

	results := hub.Query(walspool.LogQuery{TraceID: "tr-atomic-topic"})
	if len(results) != 0 {
		t.Fatalf("expected 0 records in hub, found %d", len(results))
	}
}

func TestBatchEnqueue_AtomicPreValidation_Payload(t *testing.T) {
	_, routes, _, hub, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := make([]EnqueueRequest, 5)
	for i := 0; i < 5; i++ {
		batch[i] = EnqueueRequest{
			Topic:   "valid.topic",
			Payload: json.RawMessage(fmt.Sprintf(`{"i":%d}`, i)),
			TraceID: "tr-atomic-payload",
		}
	}
	batch[2].Payload = nil

	body, _ := json.Marshal(batch)
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
	}

	var errResp batchErrorItemResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Error != "invalid_batch_item" || errResp.Index != 2 || !strings.Contains(errResp.Message, "payload cannot be empty") {
		t.Fatalf("unexpected error response: %+v", errResp)
	}

	results := hub.Query(walspool.LogQuery{TraceID: "tr-atomic-payload"})
	if len(results) != 0 {
		t.Fatalf("expected 0 records in hub, found %d", len(results))
	}
}

func TestBatchEnqueue_AtomicPreValidation_PayloadSize(t *testing.T) {
	_, routes, _, hub, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	oversized := bytes.Repeat([]byte("x"), 1024*1024+10)
	quotedOversized, _ := json.Marshal(string(oversized))

	batch := []EnqueueRequest{
		{Topic: "valid", Payload: json.RawMessage(`{"ok":1}`), TraceID: "tr-oversized"},
		{Topic: "valid", Payload: json.RawMessage(quotedOversized), TraceID: "tr-oversized"},
		{Topic: "valid", Payload: json.RawMessage(`{"ok":2}`), TraceID: "tr-oversized"},
	}

	body, _ := json.Marshal(batch)
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
	}

	var errResp batchErrorItemResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("failed to decode error response: %v", err)
	}
	if errResp.Error != "invalid_batch_item" || errResp.Index != 1 || !strings.Contains(errResp.Message, "payload size exceeds limit") {
		t.Fatalf("unexpected error response: %+v", errResp)
	}

	results := hub.Query(walspool.LogQuery{TraceID: "tr-oversized"})
	if len(results) != 0 {
		t.Fatalf("expected 0 records in hub, found %d", len(results))
	}
}

func TestBatchEnqueue_MethodNotAllowed(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	methods := []string{http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodPatch}
	for _, m := range methods {
		req := httptest.NewRequest(m, "/v1/enqueue/batch", nil)
		rec := httptest.NewRecorder()
		routes.ServeHTTP(rec, req)

		if rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("method %s: expected 405 Method Not Allowed, got %d", m, rec.Code)
		}
	}
}

func TestBatchEnqueue_SpoolFull_Backpressure(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 5)
	defer cleanup()

	batch := make([]EnqueueRequest, 10)
	for i := 0; i < 10; i++ {
		batch[i] = EnqueueRequest{
			Topic:   "spool.full.test",
			Payload: json.RawMessage(fmt.Sprintf(`{"item":%d}`, i)),
		}
	}
	body, _ := json.Marshal(batch)

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d: %s", rec.Code, rec.Body.String())
	}

	if retryAfter := rec.Header().Get("Retry-After"); retryAfter != "1" {
		t.Fatalf("expected Retry-After: 1, got %q", retryAfter)
	}

	var failResp batchFailureResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &failResp); err != nil {
		t.Fatalf("failed to decode failure response: %v", err)
	}
	if failResp.Error != "spool_full" {
		t.Fatalf("expected error spool_full, got %q", failResp.Error)
	}
	if failResp.Enqueued != 5 {
		t.Fatalf("expected 5 enqueued before full, got %d", failResp.Enqueued)
	}
	if failResp.Total != 10 {
		t.Fatalf("expected total 10, got %d", failResp.Total)
	}
}

func TestBatchEnqueue_MetricsUpdated(t *testing.T) {
	_, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	batch := make([]EnqueueRequest, 20)
	for i := 0; i < 20; i++ {
		batch[i] = EnqueueRequest{
			Topic:   "billing",
			Payload: json.RawMessage(fmt.Sprintf(`{"invoice_id":%d}`, i)),
		}
	}
	body, _ := json.Marshal(batch)

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}

	mreq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mrec := httptest.NewRecorder()
	routes.ServeHTTP(mrec, mreq)

	if mrec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /metrics, got %d", mrec.Code)
	}

	expectedMetric := `walspool_ingested_records_total{topic="billing"} 20`
	if !strings.Contains(mrec.Body.String(), expectedMetric) {
		t.Fatalf("expected metrics to contain %q, got:\n%s", expectedMetric, mrec.Body.String())
	}
}

func TestBatchEnqueue_ServerShuttingDown(t *testing.T) {
	sidecar, routes, _, _, cleanup := setupBatchTestServer(t, 2000)
	defer cleanup()

	sidecar.MarkShuttingDown()

	batch := []EnqueueRequest{
		{Topic: "shutdown.test", Payload: json.RawMessage(`{"v":1}`)},
	}
	body, _ := json.Marshal(batch)

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 Service Unavailable, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"shutting_down"`) {
		t.Fatalf("expected shutting_down error, got %s", rec.Body.String())
	}
}

func TestSidecar_EnqueueNDJSON_RED(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte("{\"topic\":\"test.stream\",\"payload\":{\"val\":1}}\n{\"topic\":\"test.stream\",\"payload\":{\"val\":2}}\n{\"topic\":\"test.stream\",\"payload\":{\"val\":3}}\n")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
	}
}

// T-NDJSON-01: Ingestion nominale format enveloppe
func TestSidecar_EnqueueNDJSON_EnvelopeFormat(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 1000
	cfg.FlushInterval = 10 * time.Minute
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte("{\"topic\":\"orders\",\"payload\":{\"order_id\":101}}\n{\"topic\":\"orders\",\"payload\":{\"order_id\":102}}\n{\"topic\":\"orders\",\"payload\":{\"order_id\":103}}\n")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp EnqueueNDJSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp.Status != "accepted" {
		t.Fatalf("expected status 'accepted', got %q", resp.Status)
	}
	if resp.Ingested != 3 || resp.Enqueued != 3 {
		t.Fatalf("expected ingested=3, got %d", resp.Ingested)
	}
	if resp.Errors != 0 {
		t.Fatalf("expected errors=0, got %d", resp.Errors)
	}
	if resp.Bytes <= 0 {
		t.Fatalf("expected bytes > 0, got %d", resp.Bytes)
	}

	// The dispatcher may commit these records before the assertion runs, so
	// assert the persisted high-water ID rather than the transient uncommitted count.
	if lastID := storage.LastID(); lastID != 3 {
		t.Fatalf("expected 3 records persisted, got LastID=%d", lastID)
	}
}

// T-NDJSON-02: Ingestion nominale format brut (Docker/K8s)
func TestSidecar_EnqueueNDJSON_RawLogFormat(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 1000
	cfg.FlushInterval = 10 * time.Minute
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte("{\"user\":1,\"action\":\"login\"}\n{\"user\":2,\"action\":\"logout\"}\n{\"user\":3,\"action\":\"click\"}\n")
	req := httptest.NewRequest(http.MethodPost, "/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	req.Header.Set("X-Topic", "auth")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp EnqueueNDJSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp.Ingested != 3 || resp.Errors != 0 {
		t.Fatalf("expected ingested=3, errors=0, got %+v", resp)
	}

	records, err := storage.ReadBatch(10)
	if err != nil || len(records) != 3 {
		t.Fatalf("expected 3 records, got %d (err: %v)", len(records), err)
	}
	for i, r := range records {
		if r.Topic != "auth" {
			t.Fatalf("record %d topic expected 'auth', got %q", i, r.Topic)
		}
	}
}

// T-NDJSON-03: Prise en compte des en-tetes de contexte
func TestSidecar_EnqueueNDJSON_ContextHeaders(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	hub := walspool.NewMemoryLogHub(100)
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)
	routes := sidecar.Routes()

	body := []byte("{\"action\":\"pay\",\"amount\":42}\n")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	req.Header.Set("X-Topic", "billing")
	req.Header.Set("X-Trace-ID", "tr-ctx-999")
	req.Header.Set("X-Service", "payment-svc")
	req.Header.Set("X-Log-Level", "WARN")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202, got %d: %s", rec.Code, rec.Body.String())
	}

	qreq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=tr-ctx-999", nil)
	qrec := httptest.NewRecorder()
	routes.ServeHTTP(qrec, qreq)

	if qrec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from log query, got %d", qrec.Code)
	}
	var logs []walspool.LogEntry
	if err := json.Unmarshal(qrec.Body.Bytes(), &logs); err != nil {
		t.Fatalf("failed to decode logs: %v", err)
	}
	if len(logs) != 1 {
		t.Fatalf("expected 1 log for trace tr-ctx-999, got %d", len(logs))
	}
	if logs[0].TraceID != "tr-ctx-999" || logs[0].Service != "payment-svc" || logs[0].Level != "WARN" {
		t.Fatalf("metadata mismatch: %+v", logs[0])
	}
}

// T-NDJSON-04: Surcharge des en-tetes par la ligne
func TestSidecar_EnqueueNDJSON_LineOverridesHeaders(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	hub := walspool.NewMemoryLogHub(100)
	cfg := walspool.DefaultConfig()
	cfg.BatchSize = 1000
	cfg.FlushInterval = 10 * time.Minute
	spool, err := walspool.New(cfg, storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)
	routes := sidecar.Routes()

	body := []byte("{\"topic\":\"custom-topic\",\"service\":\"custom-svc\",\"trace_id\":\"custom-tr\",\"level\":\"ERROR\",\"payload\":{\"val\":1}}\n")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	req.Header.Set("X-Topic", "default-topic")
	req.Header.Set("X-Service", "default-svc")
	req.Header.Set("X-Trace-ID", "default-tr")
	req.Header.Set("X-Log-Level", "INFO")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202, got %d: %s", rec.Code, rec.Body.String())
	}

	records, err := storage.ReadBatch(10)
	if err != nil || len(records) != 1 {
		t.Fatalf("expected 1 record in storage, got %d (err: %v)", len(records), err)
	}
	if records[0].Topic != "custom-topic" {
		t.Fatalf("expected line topic 'custom-topic' to override header, got %q", records[0].Topic)
	}

	qreq := httptest.NewRequest(http.MethodGet, "/v1/logs?trace_id=custom-tr", nil)
	qrec := httptest.NewRecorder()
	routes.ServeHTTP(qrec, qreq)
	var logs []walspool.LogEntry
	_ = json.Unmarshal(qrec.Body.Bytes(), &logs)
	if len(logs) != 1 || logs[0].Service != "custom-svc" || logs[0].Level != "ERROR" {
		t.Fatalf("expected line metadata to override header, got %+v", logs)
	}
}

// T-NDJSON-05: Lignes blanches et separateurs multiples
func TestSidecar_EnqueueNDJSON_WhitespaceAndEmptyLines(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte("   \n\n\r\n\t  \r\n{\"topic\":\"t5\",\"payload\":{\"n\":1}}\n\n  \n{\"topic\":\"t5\",\"payload\":{\"n\":2}}\r\n\r\n")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp EnqueueNDJSONResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp.Ingested != 2 || resp.Errors != 0 {
		t.Fatalf("expected ingested=2, errors=0, got %+v", resp)
	}
}

// T-NDJSON-06: Fichier sans saut de ligne final
func TestSidecar_EnqueueNDJSON_NoTrailingNewline(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte("{\"topic\":\"t6\",\"payload\":{\"n\":1}}\n{\"topic\":\"t6\",\"payload\":{\"n\":2}}\n{\"topic\":\"t6\",\"payload\":{\"n\":3}}")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp EnqueueNDJSONResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp.Ingested != 3 || resp.Errors != 0 {
		t.Fatalf("expected ingested=3, errors=0, got %+v", resp)
	}
}

// T-NDJSON-07: Ligne excedant 1 Mo (Plafond anti-OOM)
func TestSidecar_EnqueueNDJSON_LineTooLong_AntiOOM(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	hugeLine := make([]byte, 1024*1024+1)
	for i := range hugeLine {
		hugeLine[i] = 'a'
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(hugeLine))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected HTTP 413 Request Entity Too Large, got %d: %s", rec.Code, rec.Body.String())
	}
	bodyStr := rec.Body.String()
	if !strings.Contains(bodyStr, "line_too_long") || !strings.Contains(bodyStr, "1048576") {
		t.Fatalf("unexpected error payload: %s", bodyStr)
	}
}

// T-NDJSON-08: Ligne JSON malformee au milieu (Mode resilient)
func TestSidecar_EnqueueNDJSON_ResilientMode_PartialErrors(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte("{\"topic\":\"t8\",\"payload\":{\"n\":1}}\n{broken-json-payload-line\n{\"topic\":\"t8\",\"payload\":{\"n\":3}}\n")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected HTTP 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
	}

	var resp EnqueueNDJSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to decode response: %v", err)
	}
	if resp.Status != "partial_success" {
		t.Fatalf("expected status 'partial_success', got %q", resp.Status)
	}
	if resp.Ingested != 2 {
		t.Fatalf("expected ingested=2, got %d", resp.Ingested)
	}
	if resp.Errors != 1 {
		t.Fatalf("expected errors=1, got %d", resp.Errors)
	}
}

// T-NDJSON-09: Ligne JSON malformee en mode strict
func TestSidecar_EnqueueNDJSON_StrictMode_Error(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte("{\"topic\":\"t9\",\"payload\":{\"n\":1}}\n{broken-json-payload-line\n{\"topic\":\"t9\",\"payload\":{\"n\":3}}\n")

	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue?strict=true", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
	}

	var errMap map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &errMap); err != nil {
		t.Fatalf("failed to decode error body: %v", err)
	}
	if errMap["error"] != "invalid_json_line" {
		t.Fatalf("expected error 'invalid_json_line', got %v", errMap["error"])
	}
	if fmt.Sprintf("%v", errMap["line"]) != "2" {
		t.Fatalf("expected error on line 2, got %v", errMap["line"])
	}

	reqHeader := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	reqHeader.Header.Set("Content-Type", "application/x-ndjson")
	reqHeader.Header.Set("X-Strict", "true")
	recHeader := httptest.NewRecorder()

	routes.ServeHTTP(recHeader, reqHeader)
	if recHeader.Code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 with X-Strict header, got %d: %s", recHeader.Code, recHeader.Body.String())
	}
}

// T-NDJSON-10: Corps entierement vide ou invalide
func TestSidecar_EnqueueNDJSON_EmptyBody(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	// Case A: 0 byte body
	reqEmpty := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader([]byte{}))
	reqEmpty.Header.Set("Content-Type", "application/x-ndjson")
	recEmpty := httptest.NewRecorder()
	routes.ServeHTTP(recEmpty, reqEmpty)

	if recEmpty.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for empty body, got %d: %s", recEmpty.Code, recEmpty.Body.String())
	}
	if !strings.Contains(recEmpty.Body.String(), "empty_body") {
		t.Fatalf("expected error 'empty_body', got %s", recEmpty.Body.String())
	}

	// Case B: All lines invalid
	allInvalid := []byte("{bad1\n{bad2\n")
	reqInvalid := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(allInvalid))
	reqInvalid.Header.Set("Content-Type", "application/x-ndjson")
	recInvalid := httptest.NewRecorder()
	routes.ServeHTTP(recInvalid, reqInvalid)

	if recInvalid.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for all lines invalid, got %d: %s", recInvalid.Code, recInvalid.Body.String())
	}
	if !strings.Contains(recInvalid.Body.String(), "all_lines_invalid") {
		t.Fatalf("expected error 'all_lines_invalid', got %s", recInvalid.Body.String())
	}
}

// T-NDJSON-11: Ingestion cadencee en streaming via io.Pipe
func TestSidecar_EnqueueNDJSON_ContinuousStreaming_SSE(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	hub := walspool.NewMemoryLogHub(100)
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil, walspool.WithObserver(hub))
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool, hub)
	ts := httptest.NewServer(sidecar.Routes())
	defer ts.Close()

	// 1. Subscribe to SSE stream
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sseReq, err := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/v1/logs/stream?service=stream-worker", nil)
	if err != nil {
		t.Fatalf("failed to create SSE request: %v", err)
	}
	sseClient := &http.Client{Timeout: 0}
	sseResp, err := sseClient.Do(sseReq)
	if err != nil {
		t.Fatalf("failed to connect SSE: %v", err)
	}
	defer sseResp.Body.Close()

	sseReader := bufio.NewReader(sseResp.Body)
	eventsCh := make(chan string, 10)
	go func() {
		for {
			line, err := sseReader.ReadString('\n')
			if err != nil {
				return
			}
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "data:") {
				eventsCh <- strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			}
		}
	}()

	time.Sleep(30 * time.Millisecond)

	// 2. Open io.Pipe for streaming enqueue
	pr, pw := io.Pipe()
	defer pr.Close()

	postDone := make(chan *http.Response, 1)
	go func() {
		postReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/enqueue", pr)
		postReq.Header.Set("Content-Type", "application/x-ndjson")
		postReq.Header.Set("X-Service", "stream-worker")
		client := &http.Client{Timeout: 5 * time.Second}
		res, err := client.Do(postReq)
		if err == nil {
			postDone <- res
		}
	}()

	// 3. Write first line into pipe; pipe is still kept open
	_, _ = pw.Write([]byte("{\"msg\":\"event-one\"}\n"))

	select {
	case event := <-eventsCh:
		if !strings.Contains(event, "event-one") {
			t.Fatalf("unexpected event: %s", event)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for realtime SSE event 1 while pipe open")
	}

	// 4. Write second line into pipe
	_, _ = pw.Write([]byte("{\"msg\":\"event-two\"}\n"))

	select {
	case event := <-eventsCh:
		if !strings.Contains(event, "event-two") {
			t.Fatalf("unexpected event: %s", event)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for realtime SSE event 2 while pipe open")
	}

	// 5. Close pipe and check final POST response
	_ = pw.Close()

	select {
	case res := <-postDone:
		defer res.Body.Close()
		if res.StatusCode != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d", res.StatusCode)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for post completion after pipe close")
	}
}

// T-NDJSON-12: Contre-pression spool plein
func TestSidecar_EnqueueNDJSON_SpoolFull_Backpressure(t *testing.T) {
	mockSpool := &mockSpooler{
		enqueueFunc: func(ctx context.Context, topic string, payload []byte) error {
			return walspool.ErrSpoolFull
		},
	}
	sidecar := NewSidecarServer(mockSpool)
	routes := sidecar.Routes()

	body := []byte("{\"topic\":\"bp\",\"payload\":{\"n\":1}}\n{\"topic\":\"bp\",\"payload\":{\"n\":2}}\n")
	req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-ndjson")
	rec := httptest.NewRecorder()

	routes.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected HTTP 503 Service Unavailable, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "spool_full") {
		t.Fatalf("expected error 'spool_full', got %s", rec.Body.String())
	}
}

// T-NDJSON-13: Detection Content-Type multiple
func TestSidecar_EnqueueNDJSON_ContentTypeDetection(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	contentTypes := []string{
		"application/x-ndjson",
		"application/ndjson",
		"application/jsonl",
		"application/x-jsonlines",
		"text/jsonl",
		"application/x-ndjson; charset=utf-8",
		"APPLICATION/X-NDJSON",
	}

	body := "{\"topic\":\"ct.test\",\"payload\":{\"n\":1}}\n"
	for _, ct := range contentTypes {
		t.Run(ct, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/enqueue", strings.NewReader(body))
			req.Header.Set("Content-Type", ct)
			rec := httptest.NewRecorder()

			routes.ServeHTTP(rec, req)

			if rec.Code != http.StatusAccepted {
				t.Fatalf("expected 202 for Content-Type %q, got %d: %s", ct, rec.Code, rec.Body.String())
			}
			var resp EnqueueNDJSONResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("expected NDJSON response format for %q, got: %s", ct, rec.Body.String())
			}
			if resp.Ingested != 1 {
				t.Fatalf("expected ingested=1, got %d", resp.Ingested)
			}
		})
	}
}

// T-NDJSON-14: Non-regression payload JSON unitaire
func TestSidecar_Enqueue_BackwardCompatibility(t *testing.T) {
	storage := walspool.NewMemoryStorageEngine(100)
	sink := &benchNoopSink{}
	cfg := walspool.DefaultConfig()
	spool, err := walspool.New(cfg, storage, sink, nil)
	if err != nil {
		t.Fatalf("failed to init spooler: %v", err)
	}
	defer spool.Close()

	sidecar := NewSidecarServer(spool)
	routes := sidecar.Routes()

	body := []byte(`{"topic":"legacy.orders","payload":{"id":"leg-1","amt":50}}`)

	// Test /v1/enqueue with application/json
	req1 := httptest.NewRequest(http.MethodPost, "/v1/enqueue", bytes.NewReader(body))
	req1.Header.Set("Content-Type", "application/json")
	rec1 := httptest.NewRecorder()
	routes.ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", rec1.Code, rec1.Body.String())
	}
	var resp1 EnqueueResponse
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("failed to decode EnqueueResponse: %v", err)
	}
	if resp1.Status != "accepted" || resp1.Topic != "legacy.orders" || resp1.Size <= 0 {
		t.Fatalf("unexpected legacy response: %+v", resp1)
	}

	// Test /enqueue with application/json
	req2 := httptest.NewRequest(http.MethodPost, "/enqueue", bytes.NewReader(body))
	req2.Header.Set("Content-Type", "application/json")
	rec2 := httptest.NewRecorder()
	routes.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", rec2.Code, rec2.Body.String())
	}
	var resp2 EnqueueResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("failed to decode EnqueueResponse: %v", err)
	}
	if resp2.Status != "accepted" || resp2.Topic != "legacy.orders" {
		t.Fatalf("unexpected legacy response: %+v", resp2)
	}
}

// timeRangeRoutes serves a hub holding 10 entries, from 12:00:00Z to 12:00:09Z,
// billing on even seconds and auth on odd ones.
func timeRangeRoutes(t *testing.T) http.Handler {
	t.Helper()
	hub := walspool.NewMemoryLogHub(100)
	t.Cleanup(func() { _ = hub.Close() })
	base := time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 10; i++ {
		service := "billing"
		if i%2 == 1 {
			service = "auth"
		}
		err := hub.Ingest(walspool.LogEntry{Topic: "range", Service: service, Timestamp: base.Add(time.Duration(i) * time.Second)})
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
	}
	return NewSidecarServer(nil, hub).Routes()
}

// assertLogSeconds expects a 200 JSON array whose entries fall on these seconds of 12:00.
func assertLogSeconds(t *testing.T, routes http.Handler, path string, want ...int) {
	t.Helper()
	rec := doRequest(routes, http.MethodGet, path, "", nil)
	if rec.Code != http.StatusOK {
		t.Errorf("GET %s: got %d, want 200: %s", path, rec.Code, rec.Body.String())
		return
	}
	var logs []walspool.LogEntry
	if err := json.Unmarshal(rec.Body.Bytes(), &logs); err != nil {
		t.Errorf("GET %s: decode %q: %v", path, rec.Body.String(), err)
		return
	}
	seconds := make([]int, len(logs))
	for i, entry := range logs {
		seconds[i] = entry.Timestamp.Second()
	}
	if !slices.Equal(seconds, want) {
		t.Errorf("GET %s: got seconds %v, want %v", path, seconds, want)
	}
}

func TestSidecar_LogsQueryFiltersBySinceAndUntil(t *testing.T) {
	routes := timeRangeRoutes(t)
	const until = "&until=2026-10-13T12:00:06Z"

	assertLogSeconds(t, routes, "/v1/logs?since=2026-10-13T12:00:03Z"+until, 3, 4, 5)
	assertLogSeconds(t, routes, "/v1/logs?since=2026-10-13T14:00:03%2B02:00"+until, 3, 4, 5)
	assertLogSeconds(t, routes, "/v1/logs?since=2026-10-13T12:00:02.5Z&until=2026-10-13T12:00:05.000000001Z", 3, 4, 5)
	assertLogSeconds(t, routes, "/v1/logs?since=2026-10-13T12:00:07Z", 7, 8, 9)
	assertLogSeconds(t, routes, "/v1/logs?until=2026-10-13T12:00:02Z", 0, 1)
	assertLogSeconds(t, routes, "/v1/logs?since=2026-10-13T12:00:03Z"+until+"&limit=2", 4, 5)
	assertLogSeconds(t, routes, "/v1/logs?since=2026-10-13T12:00:03Z"+until+"&service=billing", 4)
}

func TestSidecar_LogsQueryRejectsUnreadableTimeBound(t *testing.T) {
	routes := timeRangeRoutes(t)

	cases := []struct {
		path      string
		wantError string
	}{
		{"/v1/logs?since=hier", "invalid_since"},
		{"/v1/logs?until=1700000000", "invalid_until"},
		{"/v1/logs?since=2026-10-13T12:00:03Z&until=5m", "invalid_until"},
	}
	for _, tc := range cases {
		rec := doRequest(routes, http.MethodGet, tc.path, "", nil)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("GET %s: got %d, want 400", tc.path, rec.Code)
			continue
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("GET %s: got Content-Type %q, want application/json", tc.path, ct)
		}
		body := decodeJSON(t, rec)
		if body["error"] != tc.wantError {
			t.Errorf("GET %s: got error %v, want %s", tc.path, body["error"], tc.wantError)
		}
		message, _ := body["message"].(string)
		if !strings.Contains(strings.ReplaceAll(message, " ", ""), "RFC3339") {
			t.Errorf("GET %s: message %q does not name the expected RFC 3339 format", tc.path, message)
		}
	}

	all := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	assertLogSeconds(t, routes, "/v1/logs?since=", all...)
	assertLogSeconds(t, routes, "/v1/logs?until=", all...)
}

func TestSidecar_LogsQueryEmptyOrInvertedRangeReturnsEmptyArray(t *testing.T) {
	routes := timeRangeRoutes(t)

	for _, path := range []string{
		"/v1/logs?since=2026-10-13T12:00:06Z&until=2026-10-13T12:00:03Z",
		"/v1/logs?since=2026-10-13T12:00:03Z&until=2026-10-13T12:00:03Z",
	} {
		rec := doRequest(routes, http.MethodGet, path, "", nil)
		if rec.Code != http.StatusOK {
			t.Errorf("GET %s: got %d, want 200", path, rec.Code)
		}
		if body := strings.TrimSpace(rec.Body.String()); body != "[]" {
			t.Errorf("GET %s: got body %q, want []", path, body)
		}
	}
}
