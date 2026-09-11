package benchrun

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"orderbook-wal-lab/persistence"
)

// Reproducible non-constant payload; production command compression ratios may differ.
func payload(worker int, seq uint64, n int) []byte {
	out := make([]byte, n)
	binary.LittleEndian.PutUint64(out, seq)
	x := seq ^ uint64(worker+1)*0x9e3779b97f4a7c15
	for i := 8; i < n; i++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		out[i] = byte(x)
	}
	return out
}
func RunWAL(o Options) (Run, error) {
	if err := o.Validate(); err != nil {
		return Run{}, err
	}
	dir, err := tempDir(o.DataDir, "wal")
	if err != nil {
		return Run{}, err
	}
	defer os.RemoveAll(dir)
	wal, err := persistence.NewWALEngine(filepath.Join(dir, "wal"))
	if err != nil {
		return Run{}, err
	}
	closed := false
	defer func() {
		if !closed {
			wal.Close()
		}
	}()
	seqs := make([]uint64, o.Workers)
	phase := func(duration time.Duration) (int64, float64, histogram, error) {
		var wg sync.WaitGroup
		counts := make([]int64, o.Workers)
		hists := make([]histogram, o.Workers)
		errs := make([]error, o.Workers)
		gate := make(chan struct{})
		start := time.Now()
		for w := 0; w < o.Workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				<-gate
				for time.Since(start) < duration {
					records := make([]persistence.WALRecord, o.Batch)
					for i := range records {
						seqs[w]++
						records[i] = persistence.WALRecord{MarketID: fmt.Sprintf("W-%d", w), SeqID: seqs[w], Data: payload(w, seqs[w], o.RecordBytes)}
					}
					begin := time.Now()
					if err := wal.AppendBatch(records); err != nil {
						errs[w] = err
						return
					}
					hists[w].add(time.Since(begin).Nanoseconds())
					counts[w] += int64(len(records))
				}
			}(w)
		}
		start = time.Now()
		close(gate)
		wg.Wait()
		elapsed := time.Since(start).Seconds()
		var count int64
		var hist histogram
		for w := range counts {
			if errs[w] != nil {
				return 0, 0, hist, errs[w]
			}
			count += counts[w]
			hist.merge(&hists[w])
		}
		return count, elapsed, hist, nil
	}
	if o.Warmup > 0 {
		if _, _, _, err := phase(o.Warmup); err != nil {
			return Run{}, err
		}
	}
	before := wal.FlushStats.FlushCount.Load()
	beforeCmd := wal.FlushStats.TotalCmdCount.Load()
	count, elapsed, hist, err := phase(o.Duration)
	if err != nil {
		return Run{}, err
	}
	if count == 0 {
		return Run{}, fmt.Errorf("no durable commands measured")
	}
	flushes := wal.FlushStats.FlushCount.Load() - before
	if wal.FlushStats.TotalCmdCount.Load()-beforeCmd != count {
		return Run{}, fmt.Errorf("WAL durable count mismatch")
	}
	wal.Close()
	closed = true
	// Durability verification is outside timed interval, after close/reopen.
	reader, err := persistence.NewWALEngine(filepath.Join(dir, "wal"))
	if err != nil {
		return Run{}, err
	}
	defer reader.Close()
	for w, expected := range seqs {
		var seen uint64
		var bad bool
		err := reader.ReadLogs(fmt.Sprintf("W-%d", w), 0, func(seq uint64, value []byte) {
			seen++
			if seq != seen || !bytes.Equal(value, payload(w, seq, o.RecordBytes)) {
				bad = true
			}
		})
		if err != nil {
			return Run{}, err
		}
		if bad || seen != expected {
			return Run{}, fmt.Errorf("WAL reopen validation failed writer=%d seen=%d expected=%d", w, seen, expected)
		}
	}
	return Run{Seconds: elapsed, Completed: count, CommandsPerSecond: float64(count) / elapsed, BatchLatency: hist.summary(), WALFlushes: flushes, CommandsPerFlush: float64(count) / float64(flushes), MBPerSecond: float64(count) * float64(o.RecordBytes) / elapsed / (1024 * 1024), Verified: true}, nil
}
