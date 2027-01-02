package walspool_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YohannHommet/walspool"
)

func TestHub_Preconditions(t *testing.T) {
	hub := walspool.NewMemoryLogHub(100)
	defer hub.Close()

	// Empty topic and empty service must fail with ErrPreconditionViolated
	err := hub.Ingest(walspool.LogEntry{
		Payload: json.RawMessage(`{"msg":"test"}`),
	})
	if !errors.Is(err, walspool.ErrPreconditionViolated) {
		t.Fatalf("expected ErrPreconditionViolated, got %v", err)
	}
}

func TestHub_TraceIDAndServiceIndexing(t *testing.T) {
	hub := walspool.NewMemoryLogHub(1000)
	defer hub.Close()

	now := time.Now().UTC()
	entries := []walspool.LogEntry{
		{
			Timestamp: now.Add(1 * time.Millisecond),
			Topic:     "auth",
			Service:   "auth-service",
			TraceID:   "tr-100",
			Level:     "INFO",
			Payload:   json.RawMessage(`{"msg":"login attempt"}`),
		},
		{
			Timestamp: now.Add(2 * time.Millisecond),
			Topic:     "billing",
			Service:   "billing-service",
			TraceID:   "tr-200",
			Level:     "WARN",
			Payload:   json.RawMessage(`{"msg":"card expiring"}`),
		},
		{
			Timestamp: now.Add(3 * time.Millisecond),
			Topic:     "billing",
			Service:   "billing-service",
			TraceID:   "tr-100",
			Level:     "ERROR",
			Payload:   json.RawMessage(`{"msg":"payment failed"}`),
		},
		{
			Timestamp: now.Add(4 * time.Millisecond),
			Topic:     "auth",
			Service:   "auth-service",
			TraceID:   "tr-100",
			Level:     "DEBUG",
			Payload:   json.RawMessage(`{"msg":"token refreshed"}`),
		},
	}

	for _, e := range entries {
		if err := hub.Ingest(e); err != nil {
			t.Fatalf("unexpected ingest error: %v", err)
		}
	}

	// 1. Query by TraceID: tr-100
	start := time.Now()
	res := hub.Query(walspool.LogQuery{TraceID: "tr-100"})
	queryDuration := time.Since(start)

	if queryDuration > 1*time.Millisecond {
		t.Fatalf("query took %v, must be < 1ms", queryDuration)
	}

	if len(res) != 3 {
		t.Fatalf("expected 3 entries for tr-100, got %d", len(res))
	}
	// Verify chronological ordering
	if res[0].Level != "INFO" || res[1].Level != "ERROR" || res[2].Level != "DEBUG" {
		t.Fatalf("unexpected chronological order: %+v", res)
	}

	// 2. Query by TraceID + Service filter
	res = hub.Query(walspool.LogQuery{TraceID: "tr-100", Service: "billing-service"})
	if len(res) != 1 {
		t.Fatalf("expected 1 entry, got %d", len(res))
	}
	if res[0].TraceID != "tr-100" || res[0].Service != "billing-service" {
		t.Fatalf("unexpected result: %+v", res[0])
	}

	// 3. Query by Service: billing-service
	res = hub.Query(walspool.LogQuery{Service: "billing-service"})
	if len(res) != 2 {
		t.Fatalf("expected 2 entries for billing-service, got %d", len(res))
	}

	// 4. Query by Level: ERROR
	res = hub.Query(walspool.LogQuery{Level: "ERROR"})
	if len(res) != 1 || res[0].Level != "ERROR" {
		t.Fatalf("expected 1 ERROR entry, got %+v", res)
	}
}

func TestHub_EvictionAndNoMemoryLeak(t *testing.T) {
	const capacity = 5
	hub := walspool.NewMemoryLogHub(capacity)
	defer hub.Close()

	// Ingest 15 distinct logs each with unique TraceID
	for i := 1; i <= 15; i++ {
		err := hub.Ingest(walspool.LogEntry{
			Topic:   "logs",
			Service: fmt.Sprintf("svc-%d", i%3),
			TraceID: fmt.Sprintf("trace-%03d", i),
			Level:   "INFO",
			Payload: json.RawMessage(fmt.Sprintf(`{"index":%d}`, i)),
		})
		if err != nil {
			t.Fatalf("ingest error: %v", err)
		}
	}

	stats := hub.Stats()
	if stats.CurrentSize != capacity {
		t.Fatalf("expected current_size %d, got %d", capacity, stats.CurrentSize)
	}
	if stats.TotalIngested != 15 {
		t.Fatalf("expected total_ingested 15, got %d", stats.TotalIngested)
	}

	// Because traces 1 to 10 were evicted, their keys MUST be deleted from the index!
	// Exactly 5 traces (trace-011 through trace-015) must remain indexed.
	if stats.IndexedTraces != capacity {
		t.Fatalf("memory leak detected! expected %d indexed traces, got %d", capacity, stats.IndexedTraces)
	}

	// Query evicted trace: must return empty
	evicted := hub.Query(walspool.LogQuery{TraceID: "trace-001"})
	if len(evicted) != 0 {
		t.Fatalf("expected 0 results for evicted trace-001, got %d", len(evicted))
	}

	// Query present trace: must return entry
	present := hub.Query(walspool.LogQuery{TraceID: "trace-015"})
	if len(present) != 1 {
		t.Fatalf("expected 1 result for present trace-015, got %d", len(present))
	}
}

func TestHub_RealtimeStreaming(t *testing.T) {
	hub := walspool.NewMemoryLogHub(100)
	defer hub.Close()

	// Subscriber interested only in "billing" and "ERROR"
	filter := walspool.StreamFilter{
		Service: "billing",
		Level:   "ERROR",
	}
	_, ch, cancel := hub.Subscribe(filter)
	defer cancel()

	// Log 1: billing INFO (should NOT be received)
	_ = hub.Ingest(walspool.LogEntry{
		Service: "billing",
		Level:   "INFO",
		Payload: json.RawMessage(`{"step":1}`),
	})

	// Log 2: auth ERROR (should NOT be received)
	_ = hub.Ingest(walspool.LogEntry{
		Service: "auth",
		Level:   "ERROR",
		Payload: json.RawMessage(`{"step":2}`),
	})

	// Log 3: billing ERROR (SHOULD be received)
	_ = hub.Ingest(walspool.LogEntry{
		Service: "billing",
		Level:   "ERROR",
		Payload: json.RawMessage(`{"step":3,"matched":true}`),
	})

	select {
	case entry := <-ch:
		if entry.Service != "billing" || entry.Level != "ERROR" {
			t.Fatalf("received mismatched entry: %+v", entry)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("timeout waiting for matching SSE log entry")
	}

	// Ensure no spurious events were queued
	select {
	case unexpected := <-ch:
		t.Fatalf("received unexpected entry: %+v", unexpected)
	default:
	}

	// Cancel subscription and verify channel is closed
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected channel to be closed after cancel")
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatalf("timed out waiting for subscription channel closure")
	}
}

func TestHub_ConcurrentRaceFree(t *testing.T) {
	hub := walspool.NewMemoryLogHub(500)
	defer hub.Close()

	var wg sync.WaitGroup

	// 5 concurrent producers
	for p := 0; p < 5; p++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = hub.Ingest(walspool.LogEntry{
					Topic:   "audit",
					Service: fmt.Sprintf("service-%d", workerID),
					TraceID: fmt.Sprintf("trace-%d-%d", workerID, i),
					Level:   "INFO",
					Payload: json.RawMessage(`{"data":"event"}`),
				})
			}
		}(p)
	}

	// 3 concurrent query workers
	for q := 0; q < 3; q++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				_ = hub.Query(walspool.LogQuery{
					Service: fmt.Sprintf("service-%d", workerID),
					Limit:   20,
				})
			}
		}(q)
	}

	// 2 concurrent subscribers
	for s := 0; s < 2; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ch, cancel := hub.Subscribe(walspool.StreamFilter{})
			defer cancel()
			for i := 0; i < 20; i++ {
				select {
				case <-ch:
				case <-time.After(50 * time.Millisecond):
					return
				}
			}
		}()
	}

	wg.Wait()
}

func TestHub_SSE_Concurrent100Subscribers_NoLockContention(t *testing.T) {
	hub := walspool.NewMemoryLogHub(10000)
	defer hub.Close()

	const numSubscribers = 100
	type subRecord struct {
		id     uint64
		ch     <-chan walspool.LogEntry
		cancel func()
	}

	subs := make([]subRecord, numSubscribers)
	for i := 0; i < numSubscribers; i++ {
		filter := walspool.StreamFilter{}
		if i%2 == 0 {
			filter.Service = "stream-svc"
		}
		id, ch, cancel := hub.Subscribe(filter)
		subs[i] = subRecord{id: id, ch: ch, cancel: cancel}
	}
	defer func() {
		for _, s := range subs {
			s.cancel()
		}
	}()

	var receivedCounts [numSubscribers]int64
	var subWg sync.WaitGroup
	stopCh := make(chan struct{})

	for i := 0; i < numSubscribers; i++ {
		subWg.Add(1)
		go func(idx int, ch <-chan walspool.LogEntry) {
			defer subWg.Done()
			for {
				select {
				case _, ok := <-ch:
					if !ok {
						return
					}
					atomic.AddInt64(&receivedCounts[idx], 1)
				case <-stopCh:
					return
				}
			}
		}(i, subs[i].ch)
	}

	// 10 concurrent producers each ingesting 50 logs under high throughput
	const numProducers = 10
	const logsPerProducer = 50
	var prodWg sync.WaitGroup

	ingestStart := time.Now()
	for p := 0; p < numProducers; p++ {
		prodWg.Add(1)
		go func(pID int) {
			defer prodWg.Done()
			for j := 0; j < logsPerProducer; j++ {
				_ = hub.Ingest(walspool.LogEntry{
					Topic:   "telemetry",
					Service: "stream-svc",
					Level:   "INFO",
					Payload: json.RawMessage(`{"status":"ok"}`),
				})
			}
		}(p)
	}

	prodWg.Wait()
	ingestDuration := time.Since(ingestStart)

	// Ingestion of 500 logs distributed to 100 subscribers must be fast (< 500ms without lock contention)
	if ingestDuration > 500*time.Millisecond {
		t.Fatalf("ingestion took %v, expected < 500ms without lock bottleneck", ingestDuration)
	}

	// Allow subscribers to consume buffered channels
	time.Sleep(50 * time.Millisecond)
	close(stopCh)
	subWg.Wait()

	stats := hub.Stats()
	if stats.ActiveStreams != numSubscribers {
		t.Fatalf("expected %d active streams, got %d", numSubscribers, stats.ActiveStreams)
	}
	if stats.TotalIngested != numProducers*logsPerProducer {
		t.Fatalf("expected %d total ingested, got %d", numProducers*logsPerProducer, stats.TotalIngested)
	}

	// Verify subscribers received logs
	for i := 0; i < numSubscribers; i++ {
		if count := atomic.LoadInt64(&receivedCounts[i]); count == 0 {
			t.Fatalf("subscriber %d received 0 logs", i)
		}
	}
}

func TestHub_QueryPerformanceAndBoundedAllocations(t *testing.T) {
	hub := walspool.NewMemoryLogHub(50000)
	defer hub.Close()

	// Pre-populate 10,000 logs across 10 services
	for i := 0; i < 10000; i++ {
		_ = hub.Ingest(walspool.LogEntry{
			Topic:   "telemetry",
			Service: fmt.Sprintf("svc-%d", i%10),
			TraceID: fmt.Sprintf("tr-%04d", i%500),
			Level:   "INFO",
			Payload: json.RawMessage(`{"step":1}`),
		})
	}

	// Dedicated service with 25 logs to test strict < 5 KB allocation limit for limit=50
	for i := 0; i < 25; i++ {
		_ = hub.Ingest(walspool.LogEntry{
			Topic:   "audit",
			Service: "audit-bounded",
			Level:   "WARN",
			Payload: json.RawMessage(`{"auth":true}`),
		})
	}

	qBounded := walspool.LogQuery{
		Service: "audit-bounded",
		Limit:   50,
	}

	// 1. Warm up
	_ = hub.Query(qBounded)

	// 2. Performance: execution time is < 20 microseconds in normal execution,
	// and bounded under 200 microseconds under the Go race detector (-race adds ~50-100µs instrumentation).
	const iterations = 100
	start := time.Now()
	for i := 0; i < iterations; i++ {
		res := hub.Query(qBounded)
		if len(res) != 25 {
			t.Fatalf("expected 25 entries, got %d", len(res))
		}
	}
	avgDuration := time.Since(start) / iterations
	maxDuration := 200 * time.Microsecond
	if avgDuration > maxDuration {
		t.Fatalf("Query execution took %v, expected < %v", avgDuration, maxDuration)
	}

	// 3. Memory verification: allocations bounded < 5 KB for limit=50 (when returning 25 entries)
	var m1, m2 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m1)
	res := hub.Query(qBounded)
	runtime.ReadMemStats(&m2)
	_ = res

	allocBytes := m2.TotalAlloc - m1.TotalAlloc
	if allocBytes > 5*1024 {
		t.Fatalf("Query allocated %d bytes, expected < 5 KB (5120 bytes)", allocBytes)
	}

	// 4. Test limit=50 on svc-1 (1,000 logs in the index)
	q50 := walspool.LogQuery{
		Service: "svc-1",
		Limit:   50,
	}
	_ = hub.Query(q50)
	var res50 []walspool.LogEntry
	start50 := time.Now()
	for i := 0; i < 20; i++ {
		res50 = hub.Query(q50)
	}
	avgDur50 := time.Since(start50) / 20

	// 500µs tolerance for shared cloud CI runners (Windows timer resolution is ~15ms without high-res timer)
	if avgDur50 > 500*time.Microsecond {
		t.Fatalf("Query for 50 items took %v on average, expected < 500µs", avgDur50)
	}
	if len(res50) != 50 {
		t.Fatalf("expected 50 items, got %d", len(res50))
	}
}

func TestHub_CaseInsensitiveService(t *testing.T) {
	hub := walspool.NewMemoryLogHub(100)
	defer hub.Close()

	entries := []walspool.LogEntry{
		{Topic: "billing", Service: "Billing-Service", Level: "INFO", Payload: json.RawMessage(`{"v":1}`)},
		{Topic: "billing", Service: "BILLING-SERVICE", Level: "WARN", Payload: json.RawMessage(`{"v":2}`)},
		{Topic: "billing", Service: "billing-service", Level: "ERROR", Payload: json.RawMessage(`{"v":3}`)},
		{Topic: "auth", Service: "Auth-Service", Level: "INFO", Payload: json.RawMessage(`{"v":4}`)},
	}

	for _, e := range entries {
		if err := hub.Ingest(e); err != nil {
			t.Fatalf("unexpected ingest error: %v", err)
		}
	}

	// Case variations for billing-service
	cases := []string{
		"billing-service",
		"BILLING-SERVICE",
		"BiLLiNg-SeRvIcE",
		" Billing-Service ",
	}

	for _, tc := range cases {
		res := hub.Query(walspool.LogQuery{Service: tc})
		if len(res) != 3 {
			t.Fatalf("lookup with service %q: expected 3 results, got %d", tc, len(res))
		}
		for _, item := range res {
			if item.Service != "billing-service" {
				t.Fatalf("expected normalized service 'billing-service', got %q", item.Service)
			}
		}
	}

	// Single service lookup
	resAuth := hub.Query(walspool.LogQuery{Service: "AUTH-SERVICE"})
	if len(resAuth) != 1 {
		t.Fatalf("expected 1 result for AUTH-SERVICE, got %d", len(resAuth))
	}
	if resAuth[0].Service != "auth-service" {
		t.Fatalf("expected normalized service 'auth-service', got %q", resAuth[0].Service)
	}

	// Defensive copy verification
	resAuth[0].Payload[0] = 'X'
	resAuthSecond := hub.Query(walspool.LogQuery{Service: "auth-service"})
	if string(resAuthSecond[0].Payload) != `{"v":4}` {
		t.Fatalf("defensive copy violated: original payload was corrupted: %s", string(resAuthSecond[0].Payload))
	}
}

func TestHub_SlowSubscriber_DroppedEvents(t *testing.T) {
	hub := walspool.NewMemoryLogHub(1000)
	defer hub.Close()

	// Channel buffer size is 256. Slow subscriber does not read from channel.
	_, _, cancel := hub.Subscribe(walspool.StreamFilter{})
	defer cancel()

	// Ingest 300 logs (44 more than channel capacity 256)
	const totalLogs = 300
	for i := 0; i < totalLogs; i++ {
		err := hub.Ingest(walspool.LogEntry{
			Topic:   "load",
			Service: "slow-test",
			Level:   "INFO",
			Payload: json.RawMessage(`{"index":1}`),
		})
		if err != nil {
			t.Fatalf("unexpected error during ingest: %v", err)
		}
	}

	stats := hub.Stats()
	if stats.DroppedEvents < 44 {
		t.Fatalf("expected at least 44 dropped events, got %d", stats.DroppedEvents)
	}
}

func TestHub_Subscribe_ClosedHub(t *testing.T) {
	hub := walspool.NewMemoryLogHub(100)

	// Close the hub first
	if err := hub.Close(); err != nil {
		t.Fatalf("failed to close hub: %v", err)
	}

	// Subscribe on closed hub
	subID, ch, cancel := hub.Subscribe(walspool.StreamFilter{})
	if subID != 0 {
		t.Fatalf("expected subID 0 on closed hub, got %d", subID)
	}

	// Channel must be closed immediately
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected channel to be closed, but received value")
		}
	default:
		t.Fatalf("channel was not closed immediately")
	}

	// Cancel must be a safe no-op
	cancel()
	cancel() // idempotent

	// Ingest on closed hub must return ErrSpoolerClosed
	err := hub.Ingest(walspool.LogEntry{
		Topic:   "test",
		Service: "test-svc",
		Payload: json.RawMessage(`{}`),
	})
	if !errors.Is(err, walspool.ErrSpoolerClosed) {
		t.Fatalf("expected ErrSpoolerClosed, got %v", err)
	}

	// Query on closed hub must return nil
	res := hub.Query(walspool.LogQuery{Service: "test-svc"})
	if res != nil {
		t.Fatalf("expected nil results from closed hub, got %+v", res)
	}
}

func TestHub_OnIngested_ObserverContract(t *testing.T) {
	hub := walspool.NewMemoryLogHub(100)
	defer hub.Close()

	rec := walspool.Record{
		ID:        99,
		Offset:    walspool.Offset(5),
		Timestamp: time.Now().UTC(),
		Topic:     "payments",
		Payload:   []byte(`{"trace_id":"tr-obs-1","service":"billing","level":"WARN","val":42}`),
	}

	hub.OnIngested(rec)

	res := hub.Query(walspool.LogQuery{TraceID: "tr-obs-1"})
	if len(res) != 1 {
		t.Fatalf("expected 1 query result for tr-obs-1, got %d", len(res))
	}
	if res[0].Service != "billing" || res[0].Level != "WARN" || res[0].TraceID != "tr-obs-1" {
		t.Fatalf("unexpected entry: %+v", res[0])
	}
	if res[0].ID != 99 {
		t.Fatalf("expected entry ID 99, got %d", res[0].ID)
	}
}

func TestHub_ConcurrentHighContention(t *testing.T) {
	hub := walspool.NewMemoryLogHub(1000)
	defer hub.Close()

	// Saturated subscriber without reader to trigger droppedEvents (buffer is 256)
	_, subCh, unsub := hub.Subscribe(walspool.StreamFilter{})
	defer unsub()

	const numWorkers = 32
	const itersPerWorker = 500

	var wg sync.WaitGroup
	wg.Add(numWorkers)

	for w := 0; w < numWorkers; w++ {
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < itersPerWorker; i++ {
				entry := walspool.LogEntry{
					Topic:   "bench.contention",
					Service: fmt.Sprintf("svc-%d", workerID%4),
					TraceID: fmt.Sprintf("tr-%d-%d", workerID, i),
					Payload: json.RawMessage(`{"status":"ok"}`),
				}
				if err := hub.Ingest(entry); err != nil {
					t.Errorf("worker %d ingest failed: %v", workerID, err)
					return
				}
			}
		}(w)
	}

	wg.Wait()

	stats := hub.Stats()
	if stats.TotalIngested != numWorkers*itersPerWorker {
		t.Fatalf("expected TotalIngested %d, got %d", numWorkers*itersPerWorker, stats.TotalIngested)
	}
	if stats.DroppedEvents == 0 {
		t.Fatalf("expected DroppedEvents > 0 under saturated subscriber, got 0")
	}

	// Drain subscriber channel to prevent leaks
	for {
		select {
		case <-subCh:
		default:
			return
		}
	}
}

func TestHub_RingBufferOrderAfterEviction(t *testing.T) {
	const capacity = 10
	hub := walspool.NewMemoryLogHub(capacity)
	defer hub.Close()

	baseTime := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	const totalEvents = 25

	// Ingest 25 events interleaved between 2 services and 3 traces
	for i := 1; i <= totalEvents; i++ {
		svc := "billing"
		if i%2 == 0 {
			svc = "auth"
		}
		tr := fmt.Sprintf("tr-%d", (i%3)+1)
		err := hub.Ingest(walspool.LogEntry{
			ID:        uint64(i),
			Topic:     "events",
			Service:   svc,
			TraceID:   tr,
			Level:     "INFO",
			Timestamp: baseTime.Add(time.Duration(i) * time.Second),
			Payload:   json.RawMessage(fmt.Sprintf(`{"seq":%d}`, i)),
		})
		if err != nil {
			t.Fatalf("failed to ingest event %d: %v", i, err)
		}
	}

	stats := hub.Stats()
	if stats.CurrentSize != capacity {
		t.Fatalf("expected hub size %d, got %d", capacity, stats.CurrentSize)
	}

	// 15 elements evicted, leaving items 16 to 25
	globalRes := hub.Query(walspool.LogQuery{Limit: 50})
	if len(globalRes) != capacity {
		t.Fatalf("expected %d results, got %d", capacity, len(globalRes))
	}
	for i, entry := range globalRes {
		expectedID := uint64(16 + i)
		if entry.ID != expectedID {
			t.Fatalf("globalRes[%d] expected ID %d, got %d", i, expectedID, entry.ID)
		}
	}

	// Query by trace tr-1: elements 16 to 25 with (i%3)+1 == 1: IDs 18, 21, 24
	tr1Res := hub.Query(walspool.LogQuery{TraceID: "tr-1"})
	if len(tr1Res) != 3 {
		t.Fatalf("expected 3 entries for tr-1, got %d", len(tr1Res))
	}
	expectedTr1IDs := []uint64{18, 21, 24}
	for i, entry := range tr1Res {
		if entry.ID != expectedTr1IDs[i] {
			t.Fatalf("tr-1 result[%d] expected ID %d, got %d", i, expectedTr1IDs[i], entry.ID)
		}
	}

	// Query by service auth: even IDs in [16..25]: [16, 18, 20, 22, 24]
	authRes := hub.Query(walspool.LogQuery{Service: "auth"})
	if len(authRes) != 5 {
		t.Fatalf("expected 5 entries for service auth, got %d", len(authRes))
	}
	expectedAuthIDs := []uint64{16, 18, 20, 22, 24}
	for i, entry := range authRes {
		if entry.ID != expectedAuthIDs[i] {
			t.Fatalf("auth result[%d] expected ID %d, got %d", i, expectedAuthIDs[i], entry.ID)
		}
	}

	// Test isolated key eviction
	err := hub.Ingest(walspool.LogEntry{
		ID:        999,
		Topic:     "isolated",
		Service:   "isolated-svc",
		TraceID:   "isolated-tr",
		Level:     "WARN",
		Timestamp: baseTime.Add(100 * time.Second),
	})
	if err != nil {
		t.Fatalf("failed to ingest isolated entry: %v", err)
	}

	isoRes := hub.Query(walspool.LogQuery{TraceID: "isolated-tr"})
	if len(isoRes) != 1 {
		t.Fatalf("expected 1 result for isolated-tr, got %d", len(isoRes))
	}

	// Overwrite ring buffer completely with capacity entries
	for i := 1; i <= capacity; i++ {
		_ = hub.Ingest(walspool.LogEntry{
			ID:        uint64(1000 + i),
			Topic:     "flood",
			Service:   "flood-svc",
			TraceID:   "flood-tr",
			Level:     "INFO",
			Timestamp: baseTime.Add(time.Duration(100+i) * time.Second),
		})
	}

	// Isolated trace and service must now be completely evicted
	isoResAfter := hub.Query(walspool.LogQuery{TraceID: "isolated-tr"})
	if len(isoResAfter) != 0 {
		t.Fatalf("expected 0 results for isolated-tr after eviction, got %d", len(isoResAfter))
	}
	isoSvcResAfter := hub.Query(walspool.LogQuery{Service: "isolated-svc"})
	if len(isoSvcResAfter) != 0 {
		t.Fatalf("expected 0 results for isolated-svc after eviction, got %d", len(isoSvcResAfter))
	}
}

func TestHub_EvictionAllocationEfficiency(t *testing.T) {
	const capacity = 1000
	hub := walspool.NewMemoryLogHub(capacity)
	defer hub.Close()

	entry := walspool.LogEntry{
		Topic:   "bench",
		Service: "service-perf",
		TraceID: "trace-perf",
		Level:   "INFO",
	}

	// Pre-fill to 100% capacity
	for i := 0; i < capacity; i++ {
		_ = hub.Ingest(entry)
	}

	// Under saturation with existing trace and service keys,
	// eviction must be O(1) with zero slice reallocations.
	// Only the pointer to LogEntry (&entry) may allocate (1 alloc).
	// With the legacy s[1:] slicing, append triggered growslice (3 allocs/op).
	allocs := testing.AllocsPerRun(200, func() {
		_ = hub.Ingest(entry)
	})

	if allocs > 1.0 {
		t.Fatalf("expected at most 1 alloc per ingest on saturated buffer, got %f (slice reallocation detected)", allocs)
	}
}

var timeRangeBase = time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)

func atSecond(sec int) time.Time {
	return timeRangeBase.Add(time.Duration(sec) * time.Second)
}

// withBounds sets LogQuery.Since and LogQuery.Until by name, so that this package
// (and its non-regression tests) still compiles against a LogQuery without them.
func withBounds(t *testing.T, q walspool.LogQuery, since, until time.Time) walspool.LogQuery {
	t.Helper()
	v := reflect.ValueOf(&q).Elem()
	for i, bound := range []time.Time{since, until} {
		name := []string{"Since", "Until"}[i]
		field := v.FieldByName(name)
		if !field.IsValid() || field.Type() != reflect.TypeOf(bound) {
			t.Fatalf("LogQuery has no %s field of type time.Time", name)
		}
		field.Set(reflect.ValueOf(bound))
	}
	return q
}

// hubWithSeconds ingests one entry per offset (in seconds after timeRangeBase), in the given order.
func hubWithSeconds(t *testing.T, capacity int, seconds ...int) *walspool.MemoryLogHub {
	t.Helper()
	hub := walspool.NewMemoryLogHub(capacity)
	t.Cleanup(func() { _ = hub.Close() })
	for _, sec := range seconds {
		if err := hub.Ingest(walspool.LogEntry{Topic: "range", Timestamp: atSecond(sec)}); err != nil {
			t.Fatalf("ingest T+%ds: %v", sec, err)
		}
	}
	return hub
}

func assertSeconds(t *testing.T, label string, got []walspool.LogEntry, want ...int) {
	t.Helper()
	seconds := make([]int, len(got))
	for i, entry := range got {
		seconds[i] = int(entry.Timestamp.Sub(timeRangeBase) / time.Second)
	}
	if !slices.Equal(seconds, want) {
		t.Errorf("%s: got seconds %v, want %v", label, seconds, want)
	}
}

func TestHub_QueryTimeRangeIncludesSinceAndExcludesUntil(t *testing.T) {
	hub := hubWithSeconds(t, 50, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9)

	got := hub.Query(withBounds(t, walspool.LogQuery{}, atSecond(3), atSecond(6)))
	assertSeconds(t, "[T+3s, T+6s)", got, 3, 4, 5)
}

func TestHub_QueryTimeRangeZeroOrFarBoundDoesNotLimit(t *testing.T) {
	hub := hubWithSeconds(t, 50, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
	all := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}
	var none time.Time
	farPast := time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC)
	farFuture := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

	query := func(since, until time.Time) []walspool.LogEntry {
		return hub.Query(withBounds(t, walspool.LogQuery{}, since, until))
	}
	assertSeconds(t, "since only", query(atSecond(7), none), 7, 8, 9)
	assertSeconds(t, "until only", query(none, atSecond(2)), 0, 1)
	assertSeconds(t, "no bound", query(none, none), all...)
	assertSeconds(t, "until year 9999", query(none, farFuture), all...)
	assertSeconds(t, "since year 1", query(farPast, none), all...)
	assertSeconds(t, "since year 9999", query(farFuture, none))
}

func TestHub_QueryTimeRangeOutOfOrderArrivalsKeepArrivalOrder(t *testing.T) {
	hub := hubWithSeconds(t, 50, 0, 5, 2, 9, 4)

	got := hub.Query(withBounds(t, walspool.LogQuery{}, atSecond(2), atSecond(5)))
	assertSeconds(t, "[T+2s, T+5s)", got, 2, 4)
}

func TestHub_QueryTimeRangeExactAfterWrapAroundWithEvictedOutlier(t *testing.T) {
	hub := hubWithSeconds(t, 5, 100, 1, 2, 3, 4, 5)

	got := hub.Query(withBounds(t, walspool.LogQuery{}, atSecond(2), atSecond(4)))
	assertSeconds(t, "[T+2s, T+4s)", got, 2, 3)

	got = hub.Query(withBounds(t, walspool.LogQuery{}, atSecond(50), time.Time{}))
	assertSeconds(t, "since T+50s", got)
}

// Compares Query with a naive entry-by-entry filter over the live entries, on
// fixed-seed sequences: several laps of small rings, weak and strong disorder,
// outliers, and bounds falling exactly on ingested timestamps.
func TestHub_QueryTimeRangeMatchesEntryByEntryFilterOnShuffledTimestamps(t *testing.T) {
	outliers := []time.Time{
		time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC),
		time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC),
	}
	zone := time.FixedZone("plus2", 2*60*60)
	pick := func(r *rand.Rand, values ...string) string { return values[r.IntN(len(values))] }

	for _, capacity := range []int{1, 2, 3, 5, 8, 16, 64} {
		for _, disorder := range []string{"weak", "strong", "outliers"} {
			t.Run(fmt.Sprintf("capacity=%d/%s", capacity, disorder), func(t *testing.T) {
				r := rand.New(rand.NewPCG(uint64(capacity), uint64(len(disorder))))
				hub := walspool.NewMemoryLogHub(capacity)
				defer hub.Close()
				var live []walspool.LogEntry

				for i := 0; i < 6*capacity+20; i++ {
					ts := timeRangeBase.Add(time.Duration(i-r.IntN(4)) * time.Millisecond)
					switch {
					case disorder == "strong":
						ts = timeRangeBase.Add(time.Duration(r.IntN(4*capacity+8)) * time.Millisecond)
					case disorder == "outliers" && r.IntN(12) == 0:
						ts = outliers[r.IntN(len(outliers))]
					}
					entry := walspool.LogEntry{
						ID:        uint64(i + 1),
						Topic:     "range",
						Service:   pick(r, "billing", "auth"),
						TraceID:   pick(r, "tr-a", "tr-b"),
						Level:     pick(r, "INFO", "ERROR"),
						Timestamp: ts,
					}
					if err := hub.Ingest(entry); err != nil {
						t.Fatalf("ingest: %v", err)
					}
					live = append(live, entry)
					if len(live) > capacity {
						live = live[1:]
					}

					bound := func() time.Time {
						present := live[r.IntN(len(live))].Timestamp
						switch r.IntN(5) {
						case 0:
							return time.Time{}
						case 1:
							return present.Add(time.Nanosecond)
						case 2:
							return present.Add(-time.Nanosecond)
						case 3:
							return present.In(zone)
						default:
							return present
						}
					}
					for n := 0; n < 4; n++ {
						since, until := bound(), bound()
						q := walspool.LogQuery{Limit: []int{0, 1, 3}[r.IntN(3)]}
						if n > 0 {
							q.Service = pick(r, "", "billing")
							q.TraceID = pick(r, "", "tr-a")
							q.Level = pick(r, "", "ERROR")
						}

						var want []uint64
						for _, e := range live {
							if (!since.IsZero() && e.Timestamp.Before(since)) ||
								(!until.IsZero() && !e.Timestamp.Before(until)) ||
								(q.Service != "" && e.Service != q.Service) ||
								(q.TraceID != "" && e.TraceID != q.TraceID) ||
								(q.Level != "" && e.Level != q.Level) {
								continue
							}
							want = append(want, e.ID)
						}
						if q.Limit > 0 && len(want) > q.Limit {
							want = want[len(want)-q.Limit:]
						}

						var got []uint64
						for _, e := range hub.Query(withBounds(t, q, since, until)) {
							got = append(got, e.ID)
						}
						if !slices.Equal(got, want) {
							t.Fatalf("after %d ingests, query %+v since=%v until=%v: got IDs %v, want %v",
								i+1, q, since, until, got, want)
						}
					}
				}
			})
		}
	}
}

func TestHub_QueryTimeRangeCombinesWithOtherFiltersAndLimit(t *testing.T) {
	hub := walspool.NewMemoryLogHub(50)
	defer hub.Close()

	// billing on even seconds, tr-a every third second, ERROR every fourth second.
	for i := 0; i < 10; i++ {
		entry := walspool.LogEntry{Topic: "range", Service: "auth", TraceID: "tr-b", Level: "INFO", Timestamp: atSecond(i)}
		if i%2 == 0 {
			entry.Service = "billing"
		}
		if i%3 == 0 {
			entry.TraceID = "tr-a"
		}
		if i%4 == 0 {
			entry.Level = "ERROR"
		}
		if err := hub.Ingest(entry); err != nil {
			t.Fatalf("ingest: %v", err)
		}
	}

	query := func(q walspool.LogQuery, since, until int) []walspool.LogEntry {
		return hub.Query(withBounds(t, q, atSecond(since), atSecond(until)))
	}
	assertSeconds(t, "service and limit", query(walspool.LogQuery{Service: "billing", Limit: 2}, 0, 8), 4, 6)
	assertSeconds(t, "trace_id", query(walspool.LogQuery{TraceID: "tr-a"}, 1, 9), 3, 6)
	assertSeconds(t, "trace_id and limit", query(walspool.LogQuery{TraceID: "tr-a", Limit: 1}, 0, 9), 6)
	assertSeconds(t, "level", query(walspool.LogQuery{Level: "ERROR"}, 1, 8), 4)
	assertSeconds(t, "level and limit", query(walspool.LogQuery{Level: "ERROR", Limit: 1}, 0, 8), 4)
	assertSeconds(t, "trace_id and service", query(walspool.LogQuery{TraceID: "tr-a", Service: "billing"}, 1, 10), 6)
	assertSeconds(t, "service and level", query(walspool.LogQuery{Service: "billing", Level: "INFO"}, 2, 7), 2, 6)
}

func TestHub_SaturatedIngestAllocationsWithOrderedAndShuffledTimestamps(t *testing.T) {
	const capacity = 1000
	ordered := func(i int) time.Time { return timeRangeBase.Add(time.Duration(i) * time.Millisecond) }
	shuffled := func(i int) time.Time {
		return timeRangeBase.Add(time.Duration(i*7919%capacity) * time.Millisecond)
	}
	cases := []struct {
		name      string
		timestamp func(int) time.Time
		payload   json.RawMessage
		maxAllocs float64
	}{
		{"ordered", ordered, nil, 1},
		{"ordered with payload", ordered, json.RawMessage(`{"step":1}`), 2},
		{"shuffled", shuffled, nil, 1},
		{"shuffled with payload", shuffled, json.RawMessage(`{"step":1}`), 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hub := walspool.NewMemoryLogHub(capacity)
			defer hub.Close()

			entry := walspool.LogEntry{
				Topic:   "bench",
				Service: "service-perf",
				TraceID: "trace-perf",
				Level:   "INFO",
				Payload: tc.payload,
			}
			i := 0
			ingest := func() {
				entry.Timestamp = tc.timestamp(i)
				i++
				_ = hub.Ingest(entry)
			}
			for i < capacity {
				ingest()
			}

			// Enough runs to cross several laps of the ring.
			if allocs := testing.AllocsPerRun(3*capacity, ingest); allocs > tc.maxAllocs {
				t.Fatalf("got %v allocs per ingest on saturated buffer, want at most %v", allocs, tc.maxAllocs)
			}
		})
	}
}
