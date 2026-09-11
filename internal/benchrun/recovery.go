package benchrun

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"orderbook-wal-lab/matching"
	"orderbook-wal-lab/persistence"
)

func fingerprint(book *matching.OrderBook) (string, error) {
	snapshot, err := book.TakeSnapshot()
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(snapshot)
	if err != nil {
		return "", err
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:]), nil
}

// RunRecovery times DB reopen + actual snapshot parsing/checksums + command replay
// to the recovery barrier. Setup, full-state comparison and shutdown are excluded.
// This is a same-process warm-cache recovery benchmark, not a kill/power-loss test.
func RunRecovery(o Options) (Run, error) {
	if err := o.Validate(); err != nil {
		return Run{}, err
	}
	dir, err := tempDir(o.DataDir, "recovery")
	if err != nil {
		return Run{}, err
	}
	defer os.RemoveAll(dir)
	walPath := filepath.Join(dir, "wal")
	snapPath := filepath.Join(dir, "snapshot")
	wal, err := persistence.NewWALEngine(walPath)
	if err != nil {
		return Run{}, err
	}
	sink := &counter{}
	engine := matching.NewMatchingEngine(sink)
	engine.SetWALEngine(wal)
	alive := true
	defer func() {
		if alive {
			engine.Shutdown(context.Background())
			wal.Close()
		}
	}()
	if _, err := engine.AddOrderBook("bench", market); err != nil {
		return Run{}, err
	}
	book := engine.OrderBook(market)
	if err := preload(book, o.BookOrders); err != nil {
		return Run{}, err
	}
	if err := checkBook(book, o.BookOrders, uint64(o.BookOrders)); err != nil {
		return Run{}, err
	}
	if _, err := engine.TakeSnapshot(snapPath); err != nil {
		return Run{}, err
	}
	var snapshotBytes int64
	if err := filepath.WalkDir(snapPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			info, err := d.Info()
			if err != nil {
				return err
			}
			snapshotBytes += info.Size()
		}
		return nil
	}); err != nil {
		return Run{}, err
	}
	sink.events = Events{}
	for i := 0; i < o.Tail; i += 4 {
		for _, cmd := range cycle(uint64(o.BookOrders+i+1), "mixed") {
			if err := engine.EnqueueCommand(cmd); err != nil {
				return Run{}, err
			}
		}
		if i%1024 == 1020 {
			if _, err := book.GetStats(); err != nil {
				return Run{}, err
			}
		}
	}
	if err := checkBook(book, o.BookOrders, uint64(o.BookOrders+o.Tail)); err != nil {
		return Run{}, err
	}
	if sink.events != expectedEvents(int64(o.Tail), "mixed") {
		return Run{}, fmt.Errorf("recovery fixture events invalid")
	}
	expected, err := fingerprint(book)
	if err != nil {
		return Run{}, err
	}
	if err := engine.Shutdown(context.Background()); err != nil {
		return Run{}, err
	}
	wal.Close()
	alive = false
	engine = nil
	book = nil
	runtime.GC()
	start := time.Now()
	wal2, err := persistence.NewWALEngine(walPath)
	if err != nil {
		return Run{}, err
	}
	defer wal2.Close()
	openElapsed := time.Since(start)
	sink2 := &counter{}
	engine2 := matching.NewMatchingEngine(sink2)
	engine2.SetWALEngine(wal2)
	defer engine2.Shutdown(context.Background())
	restoreStart := time.Now()
	if _, err := engine2.RestoreFromSnapshot(snapPath); err != nil {
		return Run{}, err
	}
	restoreElapsed := time.Since(restoreStart)
	elapsed := time.Since(start)
	restored := engine2.OrderBook(market)
	if restored == nil {
		return Run{}, fmt.Errorf("restored market missing")
	}
	if err := checkBook(restored, o.BookOrders, uint64(o.BookOrders+o.Tail)); err != nil {
		return Run{}, err
	}
	actual, err := fingerprint(restored)
	if err != nil {
		return Run{}, err
	}
	if actual != expected || sink2.events != expectedEvents(int64(o.Tail), "mixed") {
		return Run{}, fmt.Errorf("recovered full state or event counts differ from reference")
	}
	if wal2.LastOffset(market) != uint64(o.BookOrders+o.Tail) {
		return Run{}, fmt.Errorf("WAL changed or missing commands")
	}
	result := Run{Seconds: elapsed.Seconds(), Completed: int64(o.Tail), SnapshotBytes: snapshotBytes, OpenMS: float64(openElapsed) / 1e6, RestoreMS: float64(restoreElapsed) / 1e6, StateSHA256: actual, Events: sink2.events, FinalBookOrders: int64(o.BookOrders), Verified: true}
	if o.Tail > 0 {
		result.CommandsPerSecond = float64(o.Tail) / elapsed.Seconds()
	}
	return result, nil
}
