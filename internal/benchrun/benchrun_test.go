package benchrun

import (
	"context"
	"testing"
	"time"

	"orderbook-wal-lab/matching"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/persistence"
)

func testOptions(t *testing.T, mode string) Options {
	return Options{Mode: mode, DataDir: t.TempDir(), Duration: 20 * time.Millisecond, BookOrders: 100, Scenario: "mixed", Window: 64, Batch: 4, Workers: 2, RecordBytes: 32, Tail: 40}
}
func TestHistogramQuantileAndMerge(t *testing.T) {
	var h histogram
	for i := 1; i <= 100; i++ {
		h.add(int64(i) * 1000)
	}
	for _, p := range []struct {
		q    float64
		want int64
	}{{.5, 50000}, {.95, 95000}, {.99, 99000}} {
		got := h.quantile(p.q)
		if got < p.want || float64(got) > float64(p.want)*1.008 {
			t.Fatalf("q=%v got=%d want~%d", p.q, got, p.want)
		}
	}
	var other histogram
	other.add(int64(20 * time.Second))
	h.merge(&other)
	if h.count != 101 || h.quantile(1) != int64(20*time.Second) {
		t.Fatal("merge/max broken")
	}
	for _, ns := range []int64{0, 1, 127, 128, 255, 256, 257, 511, 512, 1000000, int64(time.Hour)} {
		var one histogram
		one.add(ns)
		if one.quantile(.99) != ns {
			t.Fatalf("single sample %d", ns)
		}
	}
}
func TestMatchCountsDurabilityAndSteadyBook(t *testing.T) {
	for _, scenario := range []string{"cross", "mixed"} {
		for _, wal := range []bool{false, true} {
			name := scenario
			if wal {
				name += "-wal"
			}
			t.Run(name, func(t *testing.T) {
				o := testOptions(t, "match")
				o.Commands = 128
				o.WAL = wal
				o.Scenario = scenario
				o.Warmup = 3 * time.Millisecond
				r, err := RunMatch(o)
				if err != nil {
					t.Fatal(err)
				}
				if !r.Verified || r.Completed != 128 || r.SubmissionLatency.Samples != 128 || r.FinalBookOrders != 100 || r.Events != expectedEvents(128, scenario) {
					t.Fatalf("bad result %+v", r)
				}
				if wal && r.WALFlushes == 0 {
					t.Fatal("did not measure durable writes")
				}
			})
		}
	}
}
func TestScheduledLatencyIncludesPacingDelay(t *testing.T) {
	o := testOptions(t, "match")
	o.Commands = 8
	o.Rate = 1000
	r, err := RunMatch(o)
	if err != nil {
		t.Fatal(err)
	}
	if r.ScheduledLatency.Samples != 8 || r.Seconds < .007 {
		t.Fatalf("invalid pacing %+v", r)
	}
	if r.ScheduledLatency.P99US < r.SubmissionLatency.P99US {
		t.Fatal("scheduled latency excluded scheduling delay")
	}
}
func TestRecoveryReplaysActualState(t *testing.T) {
	for _, tail := range []int{0, 40} {
		o := testOptions(t, "recovery")
		o.Tail = tail
		r, err := RunRecovery(o)
		if err != nil {
			t.Fatal(err)
		}
		if !r.Verified || r.Completed != int64(tail) || r.SnapshotBytes <= 0 || r.StateSHA256 == "" || r.RestoreMS <= 0 {
			t.Fatalf("bad recovery %+v", r)
		}
		again, err := RunRecovery(o)
		if err != nil {
			t.Fatal(err)
		}
		if again.StateSHA256 != r.StateSHA256 {
			t.Fatal("non-deterministic recovery state")
		}
	}
}
func TestWALReopenValidatesAllWriters(t *testing.T) {
	o := testOptions(t, "wal")
	o.Warmup = 5 * time.Millisecond
	r, err := RunWAL(o)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Verified || r.Completed <= 0 || uint64(r.Completed/int64(o.Batch)) != r.BatchLatency.Samples || r.CommandsPerFlush < float64(o.Batch) {
		t.Fatalf("bad WAL result %+v", r)
	}
}
func TestObserverRunsAfterDurabilityAndExecution(t *testing.T) {
	wal, err := persistence.NewWALEngine(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer wal.Close()
	sink := &counter{}
	var got []uint64
	bad := false
	book := matching.NewOrderBook(market, sink, matching.WithCommandObserver(func(cmd *protocol.Command) {
		got = append(got, cmd.SeqID)
		if wal.LastOffset(market) < cmd.SeqID || sink.events.Open != 1 {
			bad = true
		}
	}))
	book.SetWALEngine(wal)
	go book.Start()
	defer book.Shutdown(context.Background())
	for _, cmd := range []*protocol.Command{seed(0), seed(0)} {
		if err := book.EnqueueCommand(cmd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := book.GetStats(); err != nil {
		t.Fatal(err)
	}
	if bad || len(got) != 1 || got[0] != 1 {
		t.Fatalf("observer must skip dropped seq and follow durable execution: %v bad=%v", got, bad)
	}
}
func TestObserverNotCalledOnFailedWAL(t *testing.T) {
	wal, err := persistence.NewWALEngine(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	wal.Close()
	called := false
	book := matching.NewOrderBook(market, &counter{}, matching.WithCommandObserver(func(*protocol.Command) { called = true }))
	book.SetWALEngine(wal)
	go book.Start()
	defer book.Shutdown(context.Background())
	if err := book.EnqueueCommand(seed(0)); err != nil {
		t.Fatal(err)
	}
	if _, err := book.GetStats(); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("failed WAL counted as completion")
	}
}
