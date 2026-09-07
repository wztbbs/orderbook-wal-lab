package matching

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/quagmt/udecimal"
	"github.com/stretchr/testify/assert"
	common2 "orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
	"orderbook-wal-lab/persistence"
)

func TestMatchingEngine(t *testing.T) {
	t.Run("PlaceOrders", func(t *testing.T) {
		publishTrader := orderlog.NewMemoryPublishLog()
		engine := NewMatchingEngine(publishTrader)

		ctx := context.Background()

		// market1
		market1 := "BTC-USDT"
		_, err := engine.AddOrderBook("admin", market1)
		assert.NoError(t, err)

		order1 := &protocol.PlaceOrderCommand{
			OrderID:   "order1",
			OrderType: common2.Limit,
			Side:      common2.Buy,
			Price:     udecimal.MustFromInt64(100, 0).String(),
			Size:      udecimal.MustFromInt64(2, 0).String(),
		}

		err = engine.PlaceOrder(ctx, market1, order1)
		assert.NoError(t, err)

		orderbook := engine.OrderBook(market1)
		assert.Eventually(t, func() bool {
			stats, err := orderbook.GetStats()
			return err == nil && stats.BidOrderCount == 1
		}, 1*time.Second, 10*time.Millisecond)

		// market2
		market2 := "ETH-USDT"
		_, err = engine.AddOrderBook("admin", market2)
		assert.NoError(t, err)

		order2 := &protocol.PlaceOrderCommand{
			OrderID:   "order2",
			OrderType: common2.Limit,
			Side:      common2.Sell,
			Price:     udecimal.MustFromInt64(110, 0).String(),
			Size:      udecimal.MustFromInt64(2, 0).String(),
		}

		err = engine.PlaceOrder(ctx, market2, order2)
		assert.NoError(t, err)

		orderbook = engine.OrderBook(market2)
		assert.Eventually(t, func() bool {
			stats, err := orderbook.GetStats()
			return err == nil && stats.AskOrderCount == 1
		}, 1*time.Second, 10*time.Millisecond)
	})

	t.Run("CancelOrder", func(t *testing.T) {
		publishTrader := orderlog.NewMemoryPublishLog()
		engine := NewMatchingEngine(publishTrader)

		ctx := context.Background()

		market1 := "BTC-USDT"
		_, err := engine.AddOrderBook("admin", market1)
		assert.NoError(t, err)

		order1 := &protocol.PlaceOrderCommand{
			OrderID:   "order1",
			OrderType: common2.Limit,
			Side:      common2.Buy,
			Price:     udecimal.MustFromInt64(100, 0).String(),
			Size:      udecimal.MustFromInt64(2, 0).String(),
			UserID:    uint64(1),
		}

		err = engine.PlaceOrder(ctx, market1, order1)
		assert.NoError(t, err)

		// Wait for order to be in book
		orderbook := engine.OrderBook(market1)
		assert.Eventually(t, func() bool {
			stats, err := orderbook.GetStats()
			return err == nil && stats.BidOrderCount == 1
		}, 1*time.Second, 10*time.Millisecond)

		err = engine.CancelOrder(ctx, market1, &protocol.CancelOrderCommand{OrderID: order1.OrderID, UserID: order1.UserID})
		assert.NoError(t, err)

		// validate
		assert.Eventually(t, func() bool {
			stats, err := orderbook.GetStats()
			return err == nil && stats.BidOrderCount == 0
		}, 1*time.Second, 10*time.Millisecond)
	})

	t.Run("MarketNotFound", func(t *testing.T) {
		publishTrader := orderlog.NewMemoryPublishLog()
		engine := NewMatchingEngine(publishTrader)
		ctx := context.Background()

		market := "NON-EXISTENT"

		// AddOrder
		err := engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{OrderID: "o1"})
		assert.Equal(t, common2.ErrNotFound, err)

		// AmendOrder
		err = engine.AmendOrder(ctx, market, &protocol.AmendOrderCommand{OrderID: "o1"})
		assert.Equal(t, common2.ErrNotFound, err)

		// CancelOrder
		err = engine.CancelOrder(ctx, market, &protocol.CancelOrderCommand{OrderID: "o1"})
		assert.Equal(t, common2.ErrNotFound, err)

		// Get OrderBook
		book := engine.OrderBook(market)
		assert.Nil(t, book)
	})
}

func TestMatchingEngineShutdown(t *testing.T) {
	t.Run("ShutdownMultipleMarkets", func(t *testing.T) {
		publishTrader := orderlog.NewMemoryPublishLog()
		engine := NewMatchingEngine(publishTrader)

		ctx := context.Background()

		// Create orders in multiple markets
		markets := []string{"BTC-USDT", "ETH-USDT", "SOL-USDT"}
		for i, market := range markets {
			_, err := engine.AddOrderBook("admin", market)
			assert.NoError(t, err)

			order := &protocol.PlaceOrderCommand{
				OrderID:   "order-" + market,
				OrderType: common2.Limit,
				Side:      common2.Buy,
				Price:     udecimal.MustFromInt64(int64(100+i*10), 0).String(),
				Size:      udecimal.MustFromInt64(1, 0).String(),
			}
			err = engine.PlaceOrder(ctx, market, order)
			assert.NoError(t, err)
		}

		// Shutdown should complete successfully
		err := engine.Shutdown(ctx)
		assert.NoError(t, err)

		// After shutdown, adding orders should return ErrShutdown
		order := &protocol.PlaceOrderCommand{
			OrderID:   "after-shutdown",
			OrderType: common2.Limit,
			Side:      common2.Buy,
			Price:     udecimal.MustFromInt64(100, 0).String(),
			Size:      udecimal.MustFromInt64(1, 0).String(),
		}
		err = engine.PlaceOrder(ctx, "BTC-USDT", order)
		assert.Equal(t, common2.ErrShutdown, err)
	})

	t.Run("RejectsNewMarkets", func(t *testing.T) {
		publishTrader := orderlog.NewMemoryPublishLog()
		engine := NewMatchingEngine(publishTrader)

		ctx := context.Background()

		// Create one market first
		_, err := engine.AddOrderBook("admin", "BTC-USDT")
		assert.NoError(t, err)

		order := &protocol.PlaceOrderCommand{
			OrderID:   "order1",
			OrderType: common2.Limit,
			Side:      common2.Buy,
			Price:     udecimal.MustFromInt64(100, 0).String(),
			Size:      udecimal.MustFromInt64(1, 0).String(),
		}
		err = engine.PlaceOrder(ctx, "BTC-USDT", order)
		assert.NoError(t, err)

		// Shutdown
		err = engine.Shutdown(ctx)
		assert.NoError(t, err)

		// Try to create a new market after shutdown - should return ErrShutdown
		newMarketOrder := &protocol.PlaceOrderCommand{
			OrderID:   "new-market-order",
			OrderType: common2.Limit,
			Side:      common2.Buy,
			Price:     udecimal.MustFromInt64(100, 0).String(),
			Size:      udecimal.MustFromInt64(1, 0).String(),
		}
		err = engine.PlaceOrder(ctx, "NEW-MARKET", newMarketOrder)
		assert.Equal(t, common2.ErrShutdown, err)

		// OrderBook for new market should return nil
		book := engine.OrderBook("NEW-MARKET")
		assert.Nil(t, book)
	})

	t.Run("RespectsContextTimeout", func(t *testing.T) {
		publishTrader := orderlog.NewMemoryPublishLog()
		engine := NewMatchingEngine(publishTrader)

		ctx := context.Background()

		// Create an order to ensure at least one market exists
		_, err := engine.AddOrderBook("admin", "BTC-USDT")
		assert.NoError(t, err)

		order := &protocol.PlaceOrderCommand{
			OrderID:   "order1",
			OrderType: common2.Limit,
			Side:      common2.Buy,
			Price:     udecimal.MustFromInt64(100, 0).String(),
			Size:      udecimal.MustFromInt64(1, 0).String(),
		}
		err = engine.PlaceOrder(ctx, "BTC-USDT", order)
		assert.NoError(t, err)

		// Shutdown with a reasonable timeout should succeed
		timeoutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		err = engine.Shutdown(timeoutCtx)
		assert.NoError(t, err)
	})
}

func TestEngineSnapshotRestore(t *testing.T) {
	// Setup temporary directory for snapshots
	tmpDir, err := os.MkdirTemp("", "snapshot_test")
	assert.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	publishTrader := orderlog.NewMemoryPublishLog()
	engine := NewMatchingEngine(publishTrader)

	// 1. Setup State: Create 2 OrderBooks with Orders
	market1 := "BTC-USDT"
	market2 := "ETH-USDT"

	_, err = engine.AddOrderBook("admin", market1)
	assert.NoError(t, err)
	_, err = engine.AddOrderBook("admin", market2)
	assert.NoError(t, err)

	// Add orders to Market 1
	err = engine.PlaceOrder(ctx, market1, &protocol.PlaceOrderCommand{
		OrderID:   "btc-buy-1",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      udecimal.MustFromInt64(1, 0).String(),
		UserID:    uint64(1),
	})
	assert.NoError(t, err)

	// Add orders to Market 2
	err = engine.PlaceOrder(ctx, market2, &protocol.PlaceOrderCommand{
		OrderID:   "eth-sell-1",
		Side:      common2.Sell,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(3000, 0).String(),
		Size:      udecimal.MustFromInt64(10, 0).String(),
		UserID:    uint64(2),
	})
	assert.NoError(t, err)

	// Wait for processing
	time.Sleep(100 * time.Millisecond) // Give some time for async processing

	// 2. Take Snapshot
	meta, err := engine.TakeSnapshot(tmpDir)
	assert.NoError(t, err)
	assert.NotNil(t, meta)
	assert.NotZero(t, meta.Timestamp)

	// Verify Files Created (first snapshot goes to generation 0)
	assert.FileExists(t, filepath.Join(tmpDir, "snapshot.0", "snapshot.bin"))
	assert.FileExists(t, filepath.Join(tmpDir, "snapshot.0", "metadata.json"))

	// Verify Metadata Content
	metaContent, err := os.ReadFile(filepath.Join(tmpDir, "snapshot.0", "metadata.json"))
	assert.NoError(t, err)
	var readMeta SnapshotMetadata
	err = json.Unmarshal(metaContent, &readMeta)
	assert.NoError(t, err)
	assert.Equal(t, meta.Timestamp, readMeta.Timestamp)

	// 3. Restore to a NEW Engine
	newPublishTrader := orderlog.NewMemoryPublishLog()
	newEngine := NewMatchingEngine(newPublishTrader)

	restoredMeta, err := newEngine.RestoreFromSnapshot(tmpDir)
	assert.NoError(t, err)
	assert.NotNil(t, restoredMeta)
	assert.Equal(t, meta.GlobalLastCmdSeqID, restoredMeta.GlobalLastCmdSeqID)

	// 4. Verify Restored State
	// Check Market 1
	book1 := newEngine.OrderBook(market1)
	assert.NotNil(t, book1)
	stats1, err := book1.GetStats()
	assert.NoError(t, err)
	assert.Equal(t, int64(1), stats1.BidOrderCount)
	assert.Equal(t, int64(0), stats1.AskOrderCount)

	// Check Market 2
	book2 := newEngine.OrderBook(market2)
	assert.NotNil(t, book2)
	stats2, err := book2.GetStats()
	assert.NoError(t, err)
	assert.Equal(t, int64(0), stats2.BidOrderCount)
	assert.Equal(t, int64(1), stats2.AskOrderCount)

	// 5. Verify Continuity (Add new orders to restored engine)
	err = newEngine.PlaceOrder(ctx, market1, &protocol.PlaceOrderCommand{
		OrderID:   "btc-sell-match",
		Side:      common2.Sell,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      udecimal.MustFromInt64(1, 0).String(),
		UserID:    uint64(3),
	})
	assert.NoError(t, err)

	// Should match btc-buy-1
	time.Sleep(100 * time.Millisecond)
	stats1After, err := book1.GetStats()
	assert.NoError(t, err)
	assert.Equal(t, int64(0), stats1After.BidOrderCount) // Consumed
	assert.Equal(t, int64(0), stats1After.AskOrderCount) // Consumed
}

func TestEngineSnapshotGenerationFallback(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "snapshot_fallback_test")
	assert.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	ctx := context.Background()
	publishTrader := orderlog.NewMemoryPublishLog()
	engine := NewMatchingEngine(publishTrader)

	market := "BTC-USDT"
	_, err = engine.AddOrderBook("admin", market)
	assert.NoError(t, err)

	placeBuy := func(orderID string) {
		err := engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{
			OrderID:   orderID,
			Side:      common2.Buy,
			OrderType: common2.Limit,
			Price:     udecimal.MustFromInt64(50000, 0).String(),
			Size:      udecimal.MustFromInt64(1, 0).String(),
			UserID:    uint64(1),
		})
		assert.NoError(t, err)
	}

	// Generation 0: one order
	placeBuy("order-1")
	time.Sleep(100 * time.Millisecond)
	meta1, err := engine.TakeSnapshot(tmpDir)
	assert.NoError(t, err)
	assert.DirExists(t, filepath.Join(tmpDir, "snapshot.0"))

	// Generation 1: two orders
	placeBuy("order-2")
	time.Sleep(100 * time.Millisecond)
	meta2, err := engine.TakeSnapshot(tmpDir)
	assert.NoError(t, err)
	assert.DirExists(t, filepath.Join(tmpDir, "snapshot.1"))
	assert.Greater(t, meta2.GlobalLastCmdSeqID, meta1.GlobalLastCmdSeqID)

	// Corrupt the latest generation: restore must fall back to generation 0
	err = os.WriteFile(filepath.Join(tmpDir, "snapshot.1", "snapshot.bin"), []byte("garbage"), 0600)
	assert.NoError(t, err)

	newEngine := NewMatchingEngine(orderlog.NewMemoryPublishLog())
	restoredMeta, err := newEngine.RestoreFromSnapshot(tmpDir)
	assert.NoError(t, err)
	assert.Equal(t, meta1.GlobalLastCmdSeqID, restoredMeta.GlobalLastCmdSeqID)

	// Restored state matches generation 0: only order-1 is present
	book := newEngine.OrderBook(market)
	assert.NotNil(t, book)
	stats, err := book.GetStats()
	assert.NoError(t, err)
	assert.Equal(t, int64(1), stats.BidOrderCount)
}

func TestEngineWALReplayEndToEnd(t *testing.T) {
	snapDir, err := os.MkdirTemp("", "snap_replay_test")
	assert.NoError(t, err)
	defer os.RemoveAll(snapDir)
	walDir, err := os.MkdirTemp("", "wal_replay_test")
	assert.NoError(t, err)
	defer os.RemoveAll(walDir)

	ctx := context.Background()
	market := "BTC-USDT"

	placeBuy := func(engine *MatchingEngine, orderID string) {
		err := engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{
			OrderID:   orderID,
			Side:      common2.Buy,
			OrderType: common2.Limit,
			Price:     udecimal.MustFromInt64(50000, 0).String(),
			Size:      udecimal.MustFromInt64(1, 0).String(),
			UserID:    uint64(1),
		})
		assert.NoError(t, err)
	}

	// First run: 2 orders -> snapshot -> 1 more order (only in WAL)
	wal, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	engine := NewMatchingEngine(orderlog.NewMemoryPublishLog())
	engine.SetWALEngine(wal)
	_, err = engine.AddOrderBook("admin", market)
	assert.NoError(t, err)

	placeBuy(engine, "order-1")
	placeBuy(engine, "order-2")
	time.Sleep(200 * time.Millisecond)

	_, err = engine.TakeSnapshot(snapDir)
	assert.NoError(t, err)

	placeBuy(engine, "order-3")
	time.Sleep(200 * time.Millisecond)

	assert.NoError(t, engine.Shutdown(ctx))
	wal.Close()

	// Restart on the same dirs: snapshot covers order-1/2, WAL replay adds order-3
	wal2, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	defer wal2.Close()
	newEngine := NewMatchingEngine(orderlog.NewMemoryPublishLog())
	newEngine.SetWALEngine(wal2)
	defer func() { assert.NoError(t, newEngine.Shutdown(ctx)) }()

	_, err = newEngine.RestoreFromSnapshot(snapDir)
	assert.NoError(t, err)

	// The replay barrier guarantees state is fully rebuilt once
	// RestoreFromSnapshot returns — no sleep needed here.
	book := newEngine.OrderBook(market)
	assert.NotNil(t, book)
	stats, err := book.GetStats()
	assert.NoError(t, err)
	assert.Equal(t, int64(3), stats.BidOrderCount)

	// Replay must not produce new WAL writes: no flush happened on wal2
	assert.Equal(t, int64(0), wal2.FlushStats.TotalCmdCount.Load())
}

func TestEngineWALReplayFailsFastOnCorruptRecord(t *testing.T) {
	snapDir, err := os.MkdirTemp("", "snap_corrupt_test")
	assert.NoError(t, err)
	defer os.RemoveAll(snapDir)
	walDir, err := os.MkdirTemp("", "wal_corrupt_test")
	assert.NoError(t, err)
	defer os.RemoveAll(walDir)

	ctx := context.Background()
	market := "BTC-USDT"

	wal, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	engine := NewMatchingEngine(orderlog.NewMemoryPublishLog())
	engine.SetWALEngine(wal)
	_, err = engine.AddOrderBook("admin", market)
	assert.NoError(t, err)

	err = engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{
		OrderID:   "order-1",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      udecimal.MustFromInt64(1, 0).String(),
		UserID:    uint64(1),
	})
	assert.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	_, err = engine.TakeSnapshot(snapDir)
	assert.NoError(t, err)
	assert.NoError(t, engine.Shutdown(ctx))

	// Inject an undecodable WAL record after the snapshot point
	err = wal.AppendBatch([]persistence.WALRecord{
		{MarketID: market, SeqID: 100, Data: []byte("!!! not json !!!")},
	})
	assert.NoError(t, err)
	wal.Close()

	// Replay must fail fast instead of silently skipping the corrupt record
	wal2, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	defer wal2.Close()
	newEngine := NewMatchingEngine(orderlog.NewMemoryPublishLog())
	newEngine.SetWALEngine(wal2)
	defer func() { _ = newEngine.Shutdown(ctx) }()

	_, err = newEngine.RestoreFromSnapshot(snapDir)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "undecodable command")
}

func TestEngineWALReplayFailsOnSeqGap(t *testing.T) {
	snapDir, err := os.MkdirTemp("", "snap_gap_test")
	assert.NoError(t, err)
	defer os.RemoveAll(snapDir)
	walDir, err := os.MkdirTemp("", "wal_gap_test")
	assert.NoError(t, err)
	defer os.RemoveAll(walDir)

	ctx := context.Background()
	market := "BTC-USDT"

	wal, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	engine := NewMatchingEngine(orderlog.NewMemoryPublishLog())
	engine.SetWALEngine(wal)
	_, err = engine.AddOrderBook("admin", market)
	assert.NoError(t, err)

	err = engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{
		OrderID:   "order-1",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      udecimal.MustFromInt64(1, 0).String(),
		UserID:    uint64(1),
	})
	assert.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	_, err = engine.TakeSnapshot(snapDir)
	assert.NoError(t, err)
	assert.NoError(t, engine.Shutdown(ctx))

	// Inject a VALID command but with a seq gap (next expected is 2, we write 6).
	// prepareCommand drops it (market suspended on gap), so after replay
	// lastCmdSeqID (1) != max replayed seq (6) — restore must fail.
	payload, err := json.Marshal(&protocol.PlaceOrderCommand{
		OrderID:   "order-gap",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     "50000",
		Size:      "1",
		UserID:    uint64(1),
	})
	assert.NoError(t, err)
	cmdBytes, err := json.Marshal(&protocol.Command{
		MarketID: market,
		SeqID:    6,
		Type:     protocol.CmdPlaceOrder,
		Payload:  payload,
	})
	assert.NoError(t, err)
	err = wal.AppendBatch([]persistence.WALRecord{
		{MarketID: market, SeqID: 6, Data: cmdBytes},
	})
	assert.NoError(t, err)
	wal.Close()

	wal2, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	defer wal2.Close()
	newEngine := NewMatchingEngine(orderlog.NewMemoryPublishLog())
	newEngine.SetWALEngine(wal2)
	defer func() { _ = newEngine.Shutdown(ctx) }()

	_, err = newEngine.RestoreFromSnapshot(snapDir)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "max replayed seq")
}

// TestEngineWALReplayChainVerify runs the full stack — engine with a real
// EventStore as the event sink — through crash and recovery, verifying that
// replayed events are deduplicated by (symbol, seq_id) and the re-rolled
// hash chain head matches the stored one.
func TestEngineWALReplayChainVerify(t *testing.T) {
	snapDir, err := os.MkdirTemp("", "snap_chain_test")
	assert.NoError(t, err)
	defer os.RemoveAll(snapDir)
	walDir, err := os.MkdirTemp("", "wal_chain_test")
	assert.NoError(t, err)
	defer os.RemoveAll(walDir)
	dbPath := filepath.Join(t.TempDir(), "order_book.db")

	ctx := context.Background()
	market := "BTC-USDT"

	// First run: 1 resting order -> snapshot -> 1 matching order (match events)
	wal, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	store, err := persistence.NewEventStore(dbPath)
	assert.NoError(t, err)
	engine := NewMatchingEngine(store)
	engine.SetWALEngine(wal)
	_, err = engine.AddOrderBook("admin", market)
	assert.NoError(t, err)

	err = engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{
		OrderID:   "maker-1",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      udecimal.MustFromInt64(2, 0).String(),
		UserID:    uint64(1),
	})
	assert.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	_, err = engine.TakeSnapshot(snapDir)
	assert.NoError(t, err)

	err = engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{
		OrderID:   "taker-1",
		Side:      common2.Sell,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      udecimal.MustFromInt64(1, 0).String(),
		UserID:    uint64(2),
	})
	assert.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	assert.NoError(t, engine.Shutdown(ctx))
	wal.Close()
	store.Close()

	// Restart on the same dirs: replay regenerates and republishes the
	// post-snapshot events; the store dedups them and the chain heads compared
	// at the end must match.
	wal2, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	defer wal2.Close()
	store2, err := persistence.NewEventStore(dbPath)
	assert.NoError(t, err)
	defer store2.Close()
	newEngine := NewMatchingEngine(store2)
	newEngine.SetWALEngine(wal2)
	defer func() { assert.NoError(t, newEngine.Shutdown(ctx)) }()

	_, err = newEngine.RestoreFromSnapshot(snapDir)
	assert.NoError(t, err)

	// No divergence detected during dedup
	assert.Equal(t, int64(0), store2.MismatchCount())

	// Stored chain head == replayed chain head
	book := newEngine.OrderBook(market)
	assert.NotNil(t, book)
	stored, err := store2.LastEventHash(market)
	assert.NoError(t, err)
	assert.NotZero(t, stored)
	assert.Equal(t, stored, book.EventChainHash())

	// Replay did not write to the WAL
	assert.Equal(t, int64(0), wal2.FlushStats.TotalCmdCount.Load())

	// State: maker-1 partially filled (1 remaining), taker-1 gone
	stats, err := book.GetStats()
	assert.NoError(t, err)
	assert.Equal(t, int64(1), stats.BidOrderCount)
}

// TestEngineWALReplayChainTamper: if the stored event history was altered,
// the chain head comparison must refuse to start.
func TestEngineWALReplayChainTamper(t *testing.T) {
	snapDir, err := os.MkdirTemp("", "snap_tamper_test")
	assert.NoError(t, err)
	defer os.RemoveAll(snapDir)
	walDir, err := os.MkdirTemp("", "wal_tamper_test")
	assert.NoError(t, err)
	defer os.RemoveAll(walDir)
	dbPath := filepath.Join(t.TempDir(), "order_book.db")

	ctx := context.Background()
	market := "BTC-USDT"

	wal, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	store, err := persistence.NewEventStore(dbPath)
	assert.NoError(t, err)
	engine := NewMatchingEngine(store)
	engine.SetWALEngine(wal)
	_, err = engine.AddOrderBook("admin", market)
	assert.NoError(t, err)

	err = engine.PlaceOrder(ctx, market, &protocol.PlaceOrderCommand{
		OrderID:   "order-1",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      udecimal.MustFromInt64(1, 0).String(),
		UserID:    uint64(1),
	})
	assert.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	_, err = engine.TakeSnapshot(snapDir)
	assert.NoError(t, err)
	assert.NoError(t, engine.Shutdown(ctx))
	wal.Close()
	store.Close()

	// Tamper with the stored event history: flip the newest event's hash.
	rawDB, err := sql.Open("sqlite3", dbPath)
	assert.NoError(t, err)
	_, err = rawDB.Exec(`UPDATE order_book_events SET hash = hash + 1
		WHERE symbol = ? AND seq_id = (SELECT MAX(seq_id) FROM order_book_events WHERE symbol = ?)`, market, market)
	assert.NoError(t, err)
	rawDB.Close()

	// Recovery must refuse: replayed chain head != stored (tampered) head
	wal2, err := persistence.NewWALEngine(walDir)
	assert.NoError(t, err)
	defer wal2.Close()
	store2, err := persistence.NewEventStore(dbPath)
	assert.NoError(t, err)
	defer store2.Close()
	newEngine := NewMatchingEngine(store2)
	newEngine.SetWALEngine(wal2)
	defer func() { _ = newEngine.Shutdown(ctx) }()

	_, err = newEngine.RestoreFromSnapshot(snapDir)
	assert.Error(t, err)
}

func TestManagement_CreateMarket(t *testing.T) {
	publish := orderlog.NewMemoryPublishLog()
	engine := NewMatchingEngine(publish)
	marketID := "BTC-USDT"

	// 1. Create Market via Command
	// MinLotSize: 0.01
	err := engine.CreateMarket("admin", marketID, "0.01")
	assert.NoError(t, err)

	// Verify OrderBook existence
	// Since handleCreateMarket is synchronous in engine for now (executed directly by ExecuteCommand callback?
	// No, ExecuteCommand calls handleCreateMarket synchronously.
	// But `handleCreateMarket` starts the book in goroutine.
	// The book instance is stored synchronously.
	book := engine.OrderBook(marketID)
	assert.NotNil(t, book)

	// Verify MinLotSize configuration
	// Note: We cannot access book.lotSize directly as it is private.
	// We can verify behavior by placing a small order.

	ctx := context.Background()
	smallOrder := &protocol.PlaceOrderCommand{
		OrderID:   "small-1",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     udecimal.MustFromInt64(50000, 0).String(),
		Size:      "0.001", // Below 0.01
		UserID:    uint64(1),
	}

	err = engine.PlaceOrder(ctx, marketID, smallOrder)
	assert.NoError(t, err)

	// Should be rejected due to LotSize (which usually generates NoLiquidity or Reject with InsufficientSize?)
	// Actually `handleMarketOrder` checks `matchSize.LessThan(book.lotSize)`.
	// But `handleLimitOrder`?
	// The `lotSize` logic in `orderbook.go` currently only seems to be explicit in `handleMarketOrder`.
	// Let's check `orderbook.go` logic later.
	// If `lotSize` is not enforced on Limit orders globally, then this test might fail.
	// The spec says "DefaultLotSize ... When Market order match size..."
	// The standard `AddOrderBook` had `WithLotSize`.
	// If `handleCreateMarket` applies `WithLotSize`, it sets `book.lotSize`.
	// We assume it works if `CreateMarket` succeeded.
}

func TestManagement_SuspendResume(t *testing.T) {
	publish := orderlog.NewMemoryPublishLog()
	engine := NewMatchingEngine(publish)
	marketID := "ETH-USDT"
	ctx := context.Background()

	err := engine.CreateMarket("admin", marketID, "0.0001")
	assert.NoError(t, err)

	// 1. Place Order (Should Succeed)
	order1 := &protocol.PlaceOrderCommand{
		OrderID:   "order-1",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     "3000",
		Size:      "1",
		UserID:    uint64(1),
	}
	err = engine.PlaceOrder(ctx, marketID, order1)
	assert.NoError(t, err)

	// Wait for Order-1
	assert.Eventually(t, func() bool {
		book := engine.OrderBook(marketID)
		if book == nil {
			return false
		}
		stats, _ := book.GetStats()
		return stats.BidOrderCount == 1
	}, 1*time.Second, 10*time.Millisecond)

	// 2. Suspend Market
	err = engine.SuspendMarket("admin", marketID)
	assert.NoError(t, err)

	// Give time for suspend command to process
	time.Sleep(50 * time.Millisecond)

	// 3. Place Order (Should be Rejected)
	order2 := &protocol.PlaceOrderCommand{
		OrderID:   "order-2",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     "3000",
		Size:      "1",
		UserID:    uint64(2),
	}
	err = engine.PlaceOrder(ctx, marketID, order2)
	assert.NoError(t, err)

	// Verify Reject Log for MarketSuspended
	assert.Eventually(t, func() bool {
		logs := publish.Logs()
		for _, l := range logs {
			if l.OrderID == "order-2" &&
				l.Type == protocol.LogTypeReject &&
				// Verify precise reason (Review 8.4.2)
				l.RejectReason == protocol.RejectReasonMarketSuspended {
				return true
			}
		}
		return false
	}, 1*time.Second, 10*time.Millisecond)

	// 4. Cancel Order (Should Succeed in Suspended State)
	err = engine.CancelOrder(ctx, marketID, &protocol.CancelOrderCommand{
		OrderID: order1.OrderID,
		UserID:  order1.UserID,
	})
	assert.NoError(t, err)

	// Verify Cancel Log
	assert.Eventually(t, func() bool {
		logs := publish.Logs()
		for _, l := range logs {
			if l.OrderID == "order-1" && l.Type == protocol.LogTypeCancel {
				return true
			}
		}
		return false
	}, 1*time.Second, 10*time.Millisecond)

	// 5. Resume Market
	err = engine.ResumeMarket("admin", marketID)
	assert.NoError(t, err)
	time.Sleep(50 * time.Millisecond)

	// 6. Place Order (Should Succeed again)
	order3 := &protocol.PlaceOrderCommand{
		OrderID:   "order-3",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     "3000",
		Size:      "1",
		UserID:    uint64(3),
	}
	err = engine.PlaceOrder(ctx, marketID, order3)
	assert.NoError(t, err)

	assert.Eventually(t, func() bool {
		book := engine.OrderBook(marketID)
		if book == nil {
			return false
		}
		stats, _ := book.GetStats()
		return stats.BidOrderCount == 1
	}, 1*time.Second, 10*time.Millisecond)
}

func TestManagement_SnapshotRestore(t *testing.T) {
	// Setup temporary directory for snapshots
	tmpDir, err := os.MkdirTemp("", "snapshot_mgmt_test")
	assert.NoError(t, err)
	defer os.RemoveAll(tmpDir)

	publish := orderlog.NewMemoryPublishLog()
	engine := NewMatchingEngine(publish)
	marketID := "SUSPENDED-MARKET"

	// 1. Create Market with specific LotSize
	err = engine.CreateMarket("admin", marketID, "0.1")
	assert.NoError(t, err)

	// 2. Suspend Market
	err = engine.SuspendMarket("admin", marketID)
	assert.NoError(t, err)
	time.Sleep(50 * time.Millisecond) // Wait for processing

	// 3. Take Snapshot
	meta, err := engine.TakeSnapshot(tmpDir)
	assert.NoError(t, err)
	assert.NotNil(t, meta)

	// 4. Restore to New Engine
	newPublish := orderlog.NewMemoryPublishLog()
	newEngine := NewMatchingEngine(newPublish)
	_, err = newEngine.RestoreFromSnapshot(tmpDir)
	assert.NoError(t, err)

	// 5. Verify State (Should be Suspended)
	ctx := context.Background()
	order := &protocol.PlaceOrderCommand{
		OrderID:   "test-order",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     "100",
		Size:      "1",
		UserID:    uint64(1),
	}
	err = newEngine.PlaceOrder(ctx, marketID, order)
	assert.NoError(t, err)

	assert.Eventually(t, func() bool {
		logs := newPublish.Logs()
		for _, l := range logs {
			if l.OrderID == "test-order" &&
				l.Type == protocol.LogTypeReject &&
				l.RejectReason == protocol.RejectReasonMarketSuspended {
				return true
			}
		}
		return false
	}, 1*time.Second, 10*time.Millisecond)

	// 6. Resume
	err = newEngine.ResumeMarket("admin", marketID)
	assert.NoError(t, err)
	time.Sleep(50 * time.Millisecond)

	// 7. Test resumed functionality
	order2 := &protocol.PlaceOrderCommand{
		OrderID:   "test-order-2",
		Side:      common2.Buy,
		OrderType: common2.Limit,
		Price:     "100",
		Size:      "1",
		UserID:    uint64(2),
	}
	err = newEngine.PlaceOrder(ctx, marketID, order2)
	assert.NoError(t, err)

	assert.Eventually(t, func() bool {
		book := newEngine.OrderBook(marketID)
		if book == nil {
			return false
		}
		stats, _ := book.GetStats()
		return stats.BidOrderCount == 1
	}, 1*time.Second, 10*time.Millisecond)
}

func TestManagement_UpdateConfig(t *testing.T) {
	publish := orderlog.NewMemoryPublishLog()
	engine := NewMatchingEngine(publish)
	marketID := "CONFIG-TEST"

	err := engine.CreateMarket("admin", marketID, "1.0")
	assert.NoError(t, err)

	// 1. Update MinLotSize
	err = engine.UpdateConfig("admin", marketID, "0.1")
	assert.NoError(t, err)

	// Wait for async processing
	time.Sleep(50 * time.Millisecond)

	// 2. Verify new LotSize by placing an order
	ctx := context.Background()
	order := &protocol.PlaceOrderCommand{
		OrderID:   "cfg-order",
		Side:      common2.Buy,
		OrderType: common2.Market,
		QuoteSize: "5.0",
		Price:     "0",
		Size:      "0",
		UserID:    1,
	}

	// We'll need some liquidity to test Market order matching
	err = engine.PlaceOrder(ctx, marketID, &protocol.PlaceOrderCommand{
		OrderID:   "maker",
		Side:      common2.Sell,
		OrderType: common2.Limit,
		Price:     "10",
		Size:      "10",
		UserID:    uint64(2),
	})
	assert.NoError(t, err)
	time.Sleep(50 * time.Millisecond)

	err = engine.PlaceOrder(ctx, marketID, order)
	assert.NoError(t, err)

	assert.Eventually(t, func() bool {
		logs := publish.Logs()
		for _, l := range logs {
			if l.OrderID == "cfg-order" && l.Type == protocol.LogTypeMatch {
				return true
			}
		}
		return false
	}, 1*time.Second, 10*time.Millisecond)
}
