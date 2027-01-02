package walspool

import (
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func TestMemoryLogHub_CacheLineAlignment(t *testing.T) {
	var h MemoryLogHub

	assertOffset := func(name string, offset uintptr, expected uintptr) {
		t.Helper()
		if offset%64 != 0 {
			t.Errorf("field %s offset %d is not a multiple of 64 bytes", name, offset)
		}
		if offset != expected {
			t.Errorf("field %s offset got %d, want %d", name, offset, expected)
		}
	}

	assertOffset("mu", unsafe.Offsetof(h.mu), 0)
	assertOffset("head", unsafe.Offsetof(h.head), 64)
	assertOffset("count", unsafe.Offsetof(h.count), 128)
	assertOffset("seqID", unsafe.Offsetof(h.seqID), 192)
	assertOffset("totalIngested", unsafe.Offsetof(h.totalIngested), 256)
	assertOffset("droppedEvents", unsafe.Offsetof(h.droppedEvents), 320)

	// Verification of cold fields starting point (capacity)
	if capOffset := unsafe.Offsetof(h.capacity); capOffset != 384 {
		t.Errorf("cold fields start (capacity) got offset %d, want 384", capOffset)
	}

	// Pairwise check: ensure at least 64 bytes between each pair of hot fields
	offsets := []struct {
		name string
		off  uintptr
	}{
		{"mu", unsafe.Offsetof(h.mu)},
		{"head", unsafe.Offsetof(h.head)},
		{"count", unsafe.Offsetof(h.count)},
		{"seqID", unsafe.Offsetof(h.seqID)},
		{"totalIngested", unsafe.Offsetof(h.totalIngested)},
		{"droppedEvents", unsafe.Offsetof(h.droppedEvents)},
	}

	for i := 0; i < len(offsets); i++ {
		for j := i + 1; j < len(offsets); j++ {
			diff := offsets[j].off - offsets[i].off
			if diff < 64 {
				t.Errorf("insufficient distance between %s and %s: got %d bytes, want >= 64",
					offsets[i].name, offsets[j].name, diff)
			}
		}
	}
}

// BenchmarkHub_FalseSharingContention measures contention when 16 parallel goroutines
// mutate seqID and droppedEvents concurrently.
func BenchmarkHub_FalseSharingContention(b *testing.B) {
	hub := NewMemoryLogHub(50000)
	defer hub.Close()

	b.ResetTimer()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			atomic.AddUint64(&hub.seqID, 1)
			atomic.AddUint64(&hub.droppedEvents, 1)
		}
	})
}

// BenchmarkHub_FalseSharingSeparateFields measures the pure speedup when distinct worker
// goroutines write to separate fields without invalidating each other's cache lines.
func BenchmarkHub_FalseSharingSeparateFields(b *testing.B) {
	hub := NewMemoryLogHub(50000)
	defer hub.Close()

	var workerID uint64
	b.ResetTimer()
	b.SetParallelism(16)
	b.RunParallel(func(pb *testing.PB) {
		id := atomic.AddUint64(&workerID, 1)
		for pb.Next() {
			if id%2 == 0 {
				atomic.AddUint64(&hub.seqID, 1)
			} else {
				atomic.AddUint64(&hub.droppedEvents, 1)
			}
		}
	})
}

// timeWindower is the bound location step of Query, without the copy of results.
// It is looked up at run time so that the package compiles without it.
type timeWindower interface {
	timeWindowLocked(since, until time.Time) (lo, hi int)
}

func requireTimeWindower(tb testing.TB, h *MemoryLogHub) timeWindower {
	tb.Helper()
	w, ok := any(h).(timeWindower)
	if !ok {
		tb.Fatal("MemoryLogHub has no timeWindowLocked(since, until time.Time) (lo, hi int): bounds are not located")
	}
	return w
}

var windowTestBase = time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC)

// millisTimestamp spaces entries by 1 ms. When late is true, one entry out of ten
// is 1 to 4 ms behind.
func millisTimestamp(i int, late bool) time.Time {
	ts := windowTestBase.Add(time.Duration(i) * time.Millisecond)
	if late && i%10 == 0 {
		ts = ts.Add(-time.Duration(1+i/10%4) * time.Millisecond)
	}
	return ts
}

func ingestAtTime(tb testing.TB, h *MemoryLogHub, ts time.Time) {
	tb.Helper()
	if err := h.Ingest(LogEntry{Topic: "window", Timestamp: ts}); err != nil {
		tb.Fatalf("ingest: %v", err)
	}
}

// assertNarrowWindow checks that [lo, hi) holds every live entry of [since, until)
// and hardly anything else.
func assertNarrowWindow(t *testing.T, h *MemoryLogHub, since, until time.Time) {
	t.Helper()
	w := requireTimeWindower(t, h)

	h.mu.RLock()
	defer h.mu.RUnlock()
	lo, hi := w.timeWindowLocked(since, until)

	matching := 0
	for p := 0; p < h.count; p++ {
		ts := h.entries[(h.head+p)%h.capacity].Timestamp
		if ts.Before(since) || !ts.Before(until) {
			continue
		}
		matching++
		if p < lo || p >= hi {
			t.Fatalf("entry at logical position %d is in the interval but outside window [%d, %d)", p, lo, hi)
		}
	}
	if matching == 0 {
		t.Fatal("test setup: no entry in the interval")
	}
	if hi-lo > 2*matching {
		t.Fatalf("window [%d, %d) spans %d entries for %d matching out of %d: not located",
			lo, hi, hi-lo, matching, h.count)
	}
}

func TestMemoryLogHub_TimeWindowStaysNarrowWithSmallDisorder(t *testing.T) {
	const capacity = 10000
	h := NewMemoryLogHub(capacity)
	defer h.Close()

	// Two and a half laps: live entries are 15000 to 24999.
	for i := 0; i < 25000; i++ {
		ingestAtTime(t, h, millisTimestamp(i, true))
	}

	assertNarrowWindow(t, h, millisTimestamp(20000, false), millisTimestamp(20100, false))
}

func TestMemoryLogHub_TimeWindowNarrowsAgainThreeLapsAfterOutlier(t *testing.T) {
	const capacity = 1000
	outliers := map[string]time.Time{
		"far past":   time.Date(1, 1, 2, 0, 0, 0, 0, time.UTC),
		"far future": time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC),
	}

	for name, outlier := range outliers {
		t.Run(name, func(t *testing.T) {
			h := NewMemoryLogHub(capacity)
			defer h.Close()

			i := 0
			for ; i < 1500; i++ {
				ingestAtTime(t, h, millisTimestamp(i, false))
			}
			ingestAtTime(t, h, outlier)
			for ; i < 1500+3*capacity; i++ {
				ingestAtTime(t, h, millisTimestamp(i, false))
			}

			assertNarrowWindow(t, h, millisTimestamp(i-500, false), millisTimestamp(i-400, false))
		})
	}
}

var windowSink int

// linearWindow is the reference scan: from the newest entry down to the first one
// older than since by more than the largest disorder of the benchmark.
func linearWindow(h *MemoryLogHub, since, until time.Time) (lo, hi int) {
	floor := since.Add(-10 * time.Millisecond)
	for p := h.count - 1; p >= 0; p-- {
		ts := h.entries[(h.head+p)%h.capacity].Timestamp
		if ts.Before(floor) {
			return p + 1, hi
		}
		if hi == 0 && ts.Before(until) {
			hi = p + 1
		}
	}
	return 0, hi
}

// BenchmarkHub_TimeWindow compares the location of the bounds of a 100 ms interval,
// in the middle of a saturated hub, with a linear scan.
func BenchmarkHub_TimeWindow(b *testing.B) {
	const capacity = 50000
	for _, order := range []struct {
		name string
		late bool
	}{{"sorted", false}, {"disordered", true}} {
		h := NewMemoryLogHub(capacity)
		for i := 0; i < capacity; i++ {
			ingestAtTime(b, h, millisTimestamp(i, order.late))
		}
		since := millisTimestamp(capacity/2, false)
		until := since.Add(100 * time.Millisecond)

		b.Run(order.name+"/linear", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				lo, hi := linearWindow(h, since, until)
				windowSink = hi - lo
			}
		})
		b.Run(order.name+"/binary", func(b *testing.B) {
			w := requireTimeWindower(b, h)
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				lo, hi := w.timeWindowLocked(since, until)
				windowSink = hi - lo
			}
		})
		_ = h.Close()
	}
}
