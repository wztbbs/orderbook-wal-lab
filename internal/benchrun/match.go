package benchrun

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"orderbook-wal-lab/matching"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/persistence"
)

type sample struct{ start, scheduled time.Time }
type observer struct {
	first             uint64
	samples           []sample
	seen              int
	invalid           bool
	submit, scheduled histogram
}

func (o *observer) complete(cmd *protocol.Command) {
	if len(o.samples) == 0 {
		return
	} // preload / warmup barrier synchronization
	now := time.Now()
	index := int(cmd.SeqID - o.first)
	if index != o.seen || index < 0 || index >= len(o.samples) {
		o.invalid = true
		return
	}
	s := o.samples[index]
	if s.start.IsZero() {
		o.invalid = true
		return
	}
	o.submit.add(now.Sub(s.start).Nanoseconds())
	if !s.scheduled.IsZero() {
		o.scheduled.add(now.Sub(s.scheduled).Nanoseconds())
	}
	o.seen++
}
func preload(book *matching.OrderBook, n int) error {
	for i := 0; i < n; i++ {
		if err := book.EnqueueCommand(seed(i)); err != nil {
			return err
		}
		if i%1024 == 1023 {
			if _, err := book.GetStats(); err != nil {
				return err
			}
		}
	}
	_, err := book.GetStats()
	return err
}
func checkBook(book *matching.OrderBook, n int, seq uint64) error {
	stats, err := book.GetStats()
	if err != nil {
		return err
	}
	if stats.BidOrderCount+stats.AskOrderCount != int64(n) || book.LastCmdSeqID() != seq {
		return fmt.Errorf("book validation failed: orders=%d want=%d seq=%d want=%d", stats.BidOrderCount+stats.AskOrderCount, n, book.LastCmdSeqID(), seq)
	}
	return nil
}

// RunMatch generates unique immutable commands. A complete cross cycle adds
// and fully fills an order; a mixed cycle adds, partially fills, amends, cancels.
// Thus the preloaded book is unchanged at EVERY drain boundary.
func RunMatch(o Options) (Run, error) {
	if err := o.Validate(); err != nil {
		return Run{}, err
	}
	dir, err := tempDir(o.DataDir, "match")
	if err != nil {
		return Run{}, err
	}
	defer os.RemoveAll(dir)
	var wal *persistence.WALEngine
	if o.WAL {
		wal, err = persistence.NewWALEngine(filepath.Join(dir, "wal"))
		if err != nil {
			return Run{}, err
		}
		defer wal.Close()
	}
	sink := &counter{}
	obs := &observer{}
	book := matching.NewOrderBook(market, sink, matching.WithCommandObserver(obs.complete))
	if wal != nil {
		book.SetWALEngine(wal)
	}
	go book.Start()
	defer book.Shutdown(context.Background())
	if err := preload(book, o.BookOrders); err != nil {
		return Run{}, err
	}
	if sink.events != (Events{Open: int64(o.BookOrders)}) {
		return Run{}, fmt.Errorf("preload events invalid: %+v", sink.events)
	}
	if err := checkBook(book, o.BookOrders, uint64(o.BookOrders)); err != nil {
		return Run{}, err
	}
	if o.Warmup > 0 {
		warm := o
		warm.Duration = o.Warmup
		warm.Commands = 0
		warm.Rate = 0
		if _, err := matchPhase(warm, book, sink, obs); err != nil {
			return Run{}, err
		}
	}
	var beforeFlush, beforeCmd int64
	if wal != nil {
		beforeFlush = wal.FlushStats.FlushCount.Load()
		beforeCmd = wal.FlushStats.TotalCmdCount.Load()
	}
	result, err := matchPhase(o, book, sink, obs)
	if err != nil {
		return Run{}, err
	}
	if wal != nil {
		result.WALFlushes = wal.FlushStats.FlushCount.Load() - beforeFlush
		durable := wal.FlushStats.TotalCmdCount.Load() - beforeCmd
		if durable != result.Completed {
			return Run{}, fmt.Errorf("durable count=%d completed=%d", durable, result.Completed)
		}
		if result.WALFlushes > 0 {
			result.CommandsPerFlush = float64(durable) / float64(result.WALFlushes)
		}
	}
	result.Verified = true
	return result, nil
}
func matchPhase(o Options, book *matching.OrderBook, sink *counter, obs *observer) (Run, error) {
	obs.submit = histogram{}
	obs.scheduled = histogram{}
	obs.invalid = false
	sink.events = Events{}
	base := book.LastCmdSeqID()
	seq := base + 1
	width := 2
	if o.Scenario == "mixed" {
		width = 4
	}
	chunkSize := o.Window / width * width
	var count int64
	start := time.Now()
	for {
		// Finish whole cycles; never leave unbounded resting orders behind.
		if count > 0 && ((o.Commands > 0 && count >= int64(o.Commands)) || (o.Commands == 0 && time.Since(start) >= o.Duration)) {
			break
		}
		n := chunkSize
		if o.Commands > 0 && int64(n) > int64(o.Commands)-count {
			n = int(int64(o.Commands) - count)
			n = (n + width - 1) / width * width
		}
		if o.Rate > 0 && o.Commands == 0 {
			remaining := int64(o.Duration.Seconds()*float64(o.Rate)) - count
			if remaining <= 0 {
				break
			}
			if int64(n) > remaining {
				n = int(remaining)
				n = (n + width - 1) / width * width
			}
		}
		commands := make([]*protocol.Command, 0, n)
		for len(commands) < n {
			commands = append(commands, cycle(seq+uint64(len(commands)), o.Scenario)...)
		}
		obs.first = seq
		obs.samples = make([]sample, n)
		obs.seen = 0
		for i, cmd := range commands {
			if o.Rate > 0 {
				planned := start.Add(time.Duration(float64(count+int64(i)) * float64(time.Second) / float64(o.Rate)))
				obs.samples[i].scheduled = planned
				if delay := time.Until(planned); delay > 0 {
					time.Sleep(delay)
				}
			}
			obs.samples[i].start = time.Now() // includes enqueue backpressure
			if err := book.EnqueueCommand(cmd); err != nil {
				return Run{}, err
			}
		}
		// The barrier is INSIDE elapsed time; no enqueue-only throughput.
		if _, err := book.GetStats(); err != nil {
			return Run{}, err
		}
		if obs.invalid || obs.seen != n {
			return Run{}, fmt.Errorf("completion mismatch: seen=%d expected=%d invalid=%v", obs.seen, n, obs.invalid)
		}
		obs.samples = nil
		count += int64(n)
		seq += uint64(n)
	}
	elapsed := time.Since(start).Seconds()
	if count == 0 {
		return Run{}, fmt.Errorf("no commands measured; increase duration/rate")
	}
	if err := checkBook(book, o.BookOrders, base+uint64(count)); err != nil {
		return Run{}, err
	}
	if sink.events != expectedEvents(count, o.Scenario) {
		return Run{}, fmt.Errorf("event counts invalid: got %+v want %+v", sink.events, expectedEvents(count, o.Scenario))
	}
	return Run{Seconds: elapsed, Completed: count, CommandsPerSecond: float64(count) / elapsed, SubmissionLatency: obs.submit.summary(), ScheduledLatency: obs.scheduled.summary(), Events: sink.events, FinalBookOrders: int64(o.BookOrders)}, nil
}
