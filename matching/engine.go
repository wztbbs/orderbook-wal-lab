package matching

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quagmt/udecimal"
	common2 "orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
	"orderbook-wal-lab/persistence"
)

// MatchingEngine manages multiple order books for different markets.
type MatchingEngine struct {
	isShutdown    atomic.Bool
	orderbooks    sync.Map
	publishTrader orderlog.PublishLog
	serializer    protocol.Serializer
	walEngine     *persistence.WALEngine
	isWork        atomic.Bool
}

// NewMatchingEngine creates a new matching engine instance.
func NewMatchingEngine(publishTrader orderlog.PublishLog) *MatchingEngine {
	return &MatchingEngine{
		orderbooks:    sync.Map{},
		publishTrader: publishTrader,
		serializer:    &protocol.DefaultJSONSerializer{},
	}
}

// SetWALEngine 设置 WAL 引擎，用于恢复时重放日志
func (engine *MatchingEngine) SetWALEngine(wal *persistence.WALEngine) {
	engine.walEngine = wal
}

// EnqueueCommand routes the command to the correct OrderBook based on the MarketID.
// 命令直接提交到 OrderBook，由 OrderBook 单线程处理 WAL 和撮合
func (engine *MatchingEngine) EnqueueCommand(cmd *protocol.Command) error {
	if engine.isShutdown.Load() {
		return common2.ErrShutdown
	}

	switch cmd.Type {
	case protocol.CmdCreateMarket:
		return engine.handleCreateMarket(cmd)
	case protocol.CmdSuspendMarket:
		return engine.handleSuspendMarket(cmd)
	case protocol.CmdResumeMarket:
		return engine.handleResumeMarket(cmd)
	case protocol.CmdUpdateConfig:
		return engine.handleUpdateConfig(cmd)
	default:
		// Other commands (e.g. Trading commands) are routed to the OrderBook below
	}

	// Host layer extracts MarketID directly from envelope.
	marketID := cmd.MarketID

	if len(marketID) == 0 {
		return common2.ErrNotFound
	}

	orderbook := engine.OrderBook(marketID)
	if orderbook == nil {
		return common2.ErrNotFound
	}

	return orderbook.EnqueueCommand(cmd)
}

// PlaceOrder adds an order to the appropriate order book based on the market ID.
// Returns ErrShutdown if the engine is shutting down or ErrNotFound if market doesn't exist.
func (engine *MatchingEngine) PlaceOrder(ctx context.Context, marketID string, cmd *protocol.PlaceOrderCommand) error {
	bytes, err := engine.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	protoCmd := &protocol.Command{
		MarketID: marketID,
		Type:     protocol.CmdPlaceOrder,
		Payload:  bytes,
	}
	return engine.EnqueueCommand(protoCmd)
}

// AmendOrder modifies an existing order in the appropriate order book.
// Returns ErrShutdown if the engine is shutting down or ErrNotFound if market doesn't exist.
func (engine *MatchingEngine) AmendOrder(ctx context.Context, marketID string, cmd *protocol.AmendOrderCommand) error {
	bytes, err := engine.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	protoCmd := &protocol.Command{
		MarketID: marketID,
		Type:     protocol.CmdAmendOrder,
		Payload:  bytes,
	}
	return engine.EnqueueCommand(protoCmd)
}

// CancelOrder cancels an order in the appropriate order book.
// Returns ErrShutdown if the engine is shutting down or ErrNotFound if market doesn't exist.
func (engine *MatchingEngine) CancelOrder(ctx context.Context, marketID string, cmd *protocol.CancelOrderCommand) error {
	bytes, err := engine.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	protoCmd := &protocol.Command{
		MarketID: marketID,
		Type:     protocol.CmdCancelOrder,
		Payload:  bytes,
	}
	return engine.EnqueueCommand(protoCmd)
}

// AddOrderBook creates and starts a new order book for the specified market ID.
//
// Deprecated: Use CreateMarket instead.
func (engine *MatchingEngine) AddOrderBook(userID string, marketID string) (*OrderBook, error) {
	if err := engine.CreateMarket(userID, marketID, ""); err != nil {
		return nil, err
	}
	return engine.OrderBook(marketID), nil
}

// CreateMarket sends a command to create a new market.
func (engine *MatchingEngine) CreateMarket(userID string, marketID string, minLotSize string) error {
	cmd := &protocol.CreateMarketCommand{
		UserID:     userID,
		MarketID:   marketID,
		MinLotSize: minLotSize,
	}
	bytes, err := engine.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	return engine.EnqueueCommand(&protocol.Command{
		Type:     protocol.CmdCreateMarket,
		MarketID: marketID,
		Payload:  bytes,
	})
}

// SuspendMarket sends a command to suspend a market.
func (engine *MatchingEngine) SuspendMarket(userID string, marketID string) error {
	cmd := &protocol.SuspendMarketCommand{
		UserID:   userID,
		MarketID: marketID,
		Reason:   string(protocol.RejectReasonMarketSuspended),
	}
	bytes, err := engine.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	return engine.EnqueueCommand(&protocol.Command{
		Type:     protocol.CmdSuspendMarket,
		MarketID: marketID,
		Payload:  bytes,
	})
}

// ResumeMarket sends a command to resume a market.
func (engine *MatchingEngine) ResumeMarket(userID string, marketID string) error {
	cmd := &protocol.ResumeMarketCommand{
		UserID:   userID,
		MarketID: marketID,
	}
	bytes, err := engine.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	return engine.EnqueueCommand(&protocol.Command{
		Type:     protocol.CmdResumeMarket,
		MarketID: marketID,
		Payload:  bytes,
	})
}

// UpdateConfig sends a command to update market configuration.
func (engine *MatchingEngine) UpdateConfig(userID string, marketID string, minLotSize string) error {
	cmd := &protocol.UpdateConfigCommand{
		UserID:     userID,
		MarketID:   marketID,
		MinLotSize: minLotSize,
	}
	bytes, err := engine.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	return engine.EnqueueCommand(&protocol.Command{
		Type:     protocol.CmdUpdateConfig,
		MarketID: marketID,
		Payload:  bytes,
	})
}

// OrderBook retrieves the order book for a specific market ID.
// Returns nil if the market does not exist.
func (engine *MatchingEngine) OrderBook(marketID string) *OrderBook {
	book, found := engine.orderbooks.Load(marketID)
	if !found {
		return nil
	}

	orderbook, _ := book.(*OrderBook)
	return orderbook
}

// Shutdown gracefully shuts down all order books in the engine.
// It blocks until all order books have completed their shutdown or the context is cancelled.
// Returns nil if all order books shut down successfully, or an aggregated error otherwise.
func (engine *MatchingEngine) Shutdown(ctx context.Context) error {
	// Set shutdown flag to prevent new orders and new market creation
	engine.isShutdown.Store(true)

	var wg sync.WaitGroup
	var errs []error
	var errMu sync.Mutex

	// Shutdown all order books in parallel
	engine.orderbooks.Range(func(key, value any) bool {
		wg.Add(1)
		go func(marketID string, book *OrderBook) {
			defer wg.Done()
			if err := book.Shutdown(ctx); err != nil {
				errMu.Lock()
				errs = append(errs, err)
				errMu.Unlock()
			}
		}(key.(string), value.(*OrderBook))
		return true
	})

	// Wait for all order books to complete shutdown
	wg.Wait()

	// Return aggregated errors if any
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

// snapshotResult wraps a snapshot result with potential error
type snapshotResult struct {
	snap *OrderBookSnapshot
	err  error
}

// takeSnapshot orchestrates the snapshot process across all order books.
// It returns a channel that streams snapshot results (including errors).
func (e *MatchingEngine) takeSnapshot() chan snapshotResult {
	ch := make(chan snapshotResult)

	go func() {
		defer close(ch)
		var wg sync.WaitGroup

		e.orderbooks.Range(func(key, value any) bool {
			book := value.(*OrderBook)
			wg.Add(1)
			go func(b *OrderBook, marketID string) {
				defer wg.Done()
				snap, err := b.TakeSnapshot()
				if err != nil {
					ch <- snapshotResult{snap: nil, err: errors.New("snapshot failed for market " + marketID + ": " + err.Error())}
					return
				}
				if snap != nil {
					ch <- snapshotResult{snap: snap, err: nil}
				}
			}(book, key.(string))
			return true
		})

		wg.Wait()
	}()

	return ch
}

// TakeSnapshot captures a consistent snapshot of all order books and writes it
// as a new generation under baseDir.
//
// Snapshots rotate over two generations (snapshot.0/ and snapshot.1/). The new
// generation is fully written and fsynced under snapshot.N.tmp/ before being
// swapped in, and it always goes to the slot NOT holding the latest valid
// snapshot — so a crash at any point leaves at least one complete generation
// on disk.
//
// Each generation directory contains `snapshot.bin` (binary data) and
// `metadata.json` (metadata). Returns the metadata object or an error.
func (e *MatchingEngine) TakeSnapshot(baseDir string) (*SnapshotMetadata, error) {
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, err
	}

	// Pick the next generation: the slot not holding the latest valid
	// snapshot, so the other slot stays intact during the whole write.
	latestGen, _, _, found := findLatestSnapshot(baseDir)
	gen := 0
	if found {
		gen = (latestGen + 1) % snapshotGenerations
	}

	tmpDir := snapshotTmpDir(baseDir, gen)
	finalDir := snapshotGenDir(baseDir, gen)
	// Clean up half-written staging dirs on failure paths; after a successful
	// rename tmpDir no longer exists and this is a no-op.
	defer func() { _ = os.RemoveAll(tmpDir) }()

	if err := os.RemoveAll(tmpDir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, err
	}

	snapChan := e.takeSnapshot()

	// Track GlobalLastCmdSeqID as max of all snapshots
	var globalSeqID uint64

	// Open snapshot.bin
	binPath := filepath.Join(tmpDir, "snapshot.bin")
	binFile, err := os.Create(binPath)
	if err != nil {
		return nil, err
	}

	// Prepare Footer info
	markets := make([]MarketSegment, 0)
	currentOffset := int64(0)
	var snapshotErrors []error

	// Stream write
	for result := range snapChan {
		// Check for snapshot errors
		if result.err != nil {
			snapshotErrors = append(snapshotErrors, result.err)
			continue
		}

		snap := result.snap

		// Serialize Market Data
		data, err := json.Marshal(snap)
		if err != nil {
			binFile.Close()
			return nil, err // Should probably handle partial failure better, but fail-fast for now
		}

		n, err := binFile.Write(data)
		if err != nil {
			binFile.Close()
			return nil, err
		}

		length := int64(n)

		// Record Segment
		checksum := crc32.ChecksumIEEE(data)

		markets = append(markets, MarketSegment{
			MarketID: snap.MarketID,
			Offset:   currentOffset,
			Length:   length,
			Checksum: checksum,
		})

		currentOffset += length

		// Update GlobalLastCmdSeqID to max observed
		if snap.LastCmdSeqID > globalSeqID {
			globalSeqID = snap.LastCmdSeqID
		}
	}

	// If any snapshots failed, return error
	if len(snapshotErrors) > 0 {
		binFile.Close()
		return nil, errors.Join(snapshotErrors...)
	}

	// Write Footer
	footer := SnapshotFileFooter{Markets: markets}
	footerData, err := json.Marshal(footer)
	if err != nil {
		binFile.Close()
		return nil, err
	}

	// Write Footer JSON
	if _, err := binFile.Write(footerData); err != nil {
		binFile.Close()
		return nil, err
	}

	// Write Footer Length (4 bytes, Big Endian)
	if len(footerData) > 4294967295 {
		binFile.Close()
		return nil, errors.New("footer too large")
	}
	//nolint:gosec // Verified length above
	footerLen := uint32(len(footerData))
	if err := binary.Write(binFile, binary.BigEndian, footerLen); err != nil {
		binFile.Close()
		return nil, err
	}

	// Sync to ensure data is flushed to disk before checksum calculation
	if err := binFile.Sync(); err != nil {
		binFile.Close()
		return nil, err
	}

	// Close file before calculating checksum
	if err := binFile.Close(); err != nil {
		return nil, err
	}

	// Calculate full file checksum (Issue 2)
	snapshotChecksum, err := calculateFileCRC32(binPath)
	if err != nil {
		return nil, err
	}

	// Write metadata.json
	meta := &SnapshotMetadata{
		SchemaVersion:      common2.SnapshotSchemaVersion,
		Timestamp:          time.Now().UnixNano(),
		GlobalLastCmdSeqID: globalSeqID,
		EngineVersion:      common2.EngineVersion,
		SnapshotChecksum:   snapshotChecksum,
	}

	metaBytes, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return nil, err
	}

	// Write metadata.json (fsync so the content survives power loss)
	metaPath := filepath.Join(tmpDir, "metadata.json")
	if err := writeFileSync(metaPath, metaBytes, 0600); err != nil {
		return nil, err
	}

	// fsync the staging dir so both file entries are durable before the swap
	if err := fsyncDir(tmpDir); err != nil {
		return nil, err
	}

	// Swap in the new generation. The other generation stays intact the whole
	// time, so a crash anywhere here still leaves one valid snapshot on disk.
	if err := os.RemoveAll(finalDir); err != nil {
		return nil, err
	}
	if err := os.Rename(tmpDir, finalDir); err != nil {
		return nil, err
	}

	// fsync the base dir so the rename itself is durable
	if err := fsyncDir(baseDir); err != nil {
		return nil, err
	}

	return meta, nil
}

// RestoreFromSnapshot restores the entire matching engine state from the latest
// valid snapshot generation found in baseDir. All generations are scanned and
// verified; the valid one with the largest GlobalLastCmdSeqID wins, so a
// corrupted latest generation automatically falls back to the previous one.
// Returns the metadata from the snapshot for MQ replay positioning.
func (e *MatchingEngine) RestoreFromSnapshot(baseDir string) (*SnapshotMetadata, error) {
	// Drop staging dirs left behind by a crash in the middle of TakeSnapshot
	cleanupStaleSnapshotTmp(baseDir)

	// 1. Find the latest valid generation (metadata parsed, whole-file CRC verified)
	_, genDir, meta, ok := findLatestSnapshot(baseDir)
	if !ok {
		return nil, errors.New("no valid snapshot found in " + baseDir)
	}

	// 2. Open snapshot.bin (whole-file checksum already verified during selection)
	binPath := filepath.Join(genDir, "snapshot.bin")
	binFile, err := os.Open(binPath)
	if err != nil {
		return nil, err
	}
	defer binFile.Close()

	// 3. Read Footer Length (last 4 bytes)
	footerLenBytes := make([]byte, 4)
	stat, err := binFile.Stat()
	if err != nil {
		return nil, err
	}
	fileSize := stat.Size()

	if _, err := binFile.ReadAt(footerLenBytes, fileSize-4); err != nil {
		return nil, err
	}
	footerLen := binary.BigEndian.Uint32(footerLenBytes)

	// 4. Read Footer JSON
	footerOffset := fileSize - 4 - int64(footerLen)
	footerBytes := make([]byte, footerLen)
	if _, err := binFile.ReadAt(footerBytes, footerOffset); err != nil {
		return nil, err
	}

	var footer SnapshotFileFooter
	if err := json.Unmarshal(footerBytes, &footer); err != nil {
		return nil, err
	}

	// 5. Restore OrderBooks
	for _, segment := range footer.Markets {
		// Read segment data
		segmentData := make([]byte, segment.Length)
		if _, err := binFile.ReadAt(segmentData, segment.Offset); err != nil {
			return nil, err
		}

		// Checksum verification
		if crc32.ChecksumIEEE(segmentData) != segment.Checksum {
			return nil, errors.New("checksum mismatch for market " + segment.MarketID)
		}

		// Deserialize
		var snap OrderBookSnapshot
		if err := json.Unmarshal(segmentData, &snap); err != nil {
			return nil, err
		}

		// Create and restore OrderBook
		book := NewOrderBook(segment.MarketID, e.publishTrader)
		book.Restore(&snap)

		// 设置 WAL 引擎（如果配置了）
		if e.walEngine != nil {
			book.SetWALEngine(e.walEngine)
		}

		// Add to engine map and start
		e.orderbooks.Store(segment.MarketID, book)
		go func(b *OrderBook) {
			_ = b.Start()
		}(book)
	}

	// 6. 重放 WAL 日志（在恢复完所有 OrderBook 后，按市场分别重放）
	//    遇到无法解码或无法入队的记录立即失败 —— 静默跳过会让订单簿处于
	//    隐蔽的错误状态，比恢复失败更危险。
	if e.walEngine != nil {
		verifier, canVerifyChain := e.publishTrader.(interface {
			LastEventHash(marketID string) (uint64, error)
		})
		// 事件落地端若是异步写盘（如 EventStore），链头比对前必须先排空其写盘队列
		flusher, canFlush := e.publishTrader.(interface{ Flush() error })

		var replayErr error
		e.orderbooks.Range(func(_, value any) bool {
			book := value.(*OrderBook)
			var maxSeq uint64
			// 每个市场的 SeqID 独立递增，从该市场快照后的位置继续重放
			readErr := e.walEngine.ReadLogs(book.marketID, book.LastCmdSeqID(), func(seqID uint64, value []byte) {
				if replayErr != nil {
					return // 已失败：跳过后续记录，等 ReadLogs 迭代结束后返回
				}
				var cmd protocol.Command
				if err := json.Unmarshal(value, &cmd); err != nil {
					replayErr = fmt.Errorf("replay %s seq %d: undecodable command: %w", book.marketID, seqID, err)
					return
				}
				if err := book.ReplayCommand(&cmd); err != nil {
					replayErr = fmt.Errorf("replay %s seq %d: enqueue failed: %w", book.marketID, seqID, err)
					return
				}
				if seqID > maxSeq {
					maxSeq = seqID
				}
			})
			if replayErr == nil && readErr != nil {
				replayErr = readErr
			}
			if replayErr != nil {
				return false
			}
			// 屏障：等该 book 处理完所有已入队的重放命令，
			// 保证 RestoreFromSnapshot 返回时状态已完全重建。
			if err := book.barrier(); err != nil {
				replayErr = fmt.Errorf("replay %s: %w", book.marketID, err)
				return false
			}
			// 完整性断言：重放后 lastCmdSeqID 必须等于 WAL 中实际读到的最大
			// seq——不等说明有命令被跳过（如 seq 空洞导致暂停丢弃），拒绝启动。
			if maxSeq > 0 && book.LastCmdSeqID() != maxSeq {
				replayErr = fmt.Errorf("replay %s: lastCmdSeqID %d != max replayed seq %d",
					book.marketID, book.LastCmdSeqID(), maxSeq)
				return false
			}
			// 链头比对：若下游存储实现了 LastEventHash（如 EventStore），
			// 用库存链头校验 replay 滚出的链头——不等即事件流与原始运行不一致。
			if canVerifyChain {
				if canFlush {
					if err := flusher.Flush(); err != nil {
						replayErr = fmt.Errorf("replay %s: flush event store: %w", book.marketID, err)
						return false
					}
				}
				stored, err := verifier.LastEventHash(book.marketID)
				if err != nil {
					replayErr = fmt.Errorf("replay %s: read stored chain head: %w", book.marketID, err)
					return false
				}
				if stored != 0 && stored != book.EventChainHash() {
					replayErr = fmt.Errorf("replay %s: event chain hash mismatch: stored %d, replayed %d",
						book.marketID, stored, book.EventChainHash())
					return false
				}
			}
			return true
		})
		if replayErr != nil {
			return nil, replayErr
		}
	}
	return meta, nil
}

// handleCreateMarket handles the creation of a new market.
func (engine *MatchingEngine) handleCreateMarket(cmd *protocol.Command) error {
	payload := &protocol.CreateMarketCommand{}
	if err := engine.serializer.Unmarshal(cmd.Payload, payload); err != nil {
		common2.Logger.Error("failed to unmarshal CreateMarket command", "error", err)
		return nil // Cannot process invalid payload
	}

	if _, exists := engine.orderbooks.Load(payload.MarketID); exists {
		common2.Logger.Warn("market already exists", "market_id", payload.MarketID)
		return nil // Market already exists
	}

	// Create and Start
	opts := []OrderBookOption{}
	if payload.MinLotSize != "" {
		size, err := udecimal.Parse(payload.MinLotSize)
		if err == nil {
			opts = append(opts, WithLotSize(size))
		}
	}

	newbook := NewOrderBook(payload.MarketID, engine.publishTrader, opts...)

	// 设置 WAL 引擎（如果配置了）
	if engine.walEngine != nil {
		newbook.SetWALEngine(engine.walEngine)
	}

	engine.orderbooks.Store(payload.MarketID, newbook)

	go func() {
		_ = newbook.Start()
	}()

	return nil
}

// handleSuspendMarket routes the suspend command to the order book.
func (engine *MatchingEngine) handleSuspendMarket(cmd *protocol.Command) error {
	orderbook := engine.OrderBook(cmd.MarketID)
	if orderbook == nil {
		return nil
	}
	return orderbook.EnqueueCommand(cmd)
}

// handleResumeMarket routes the resume command to the order book.
func (engine *MatchingEngine) handleResumeMarket(cmd *protocol.Command) error {
	orderbook := engine.OrderBook(cmd.MarketID)
	if orderbook == nil {
		return nil
	}
	return orderbook.EnqueueCommand(cmd)
}

// handleUpdateConfig routes the update config command to the order book.
func (engine *MatchingEngine) handleUpdateConfig(cmd *protocol.Command) error {
	orderbook := engine.OrderBook(cmd.MarketID)
	if orderbook == nil {
		return nil
	}
	return orderbook.EnqueueCommand(cmd)
}

func (engine *MatchingEngine) close() error {
	// 1. 停止接收新订单（关闭 HTTP 监听）
	engine.isShutdown.Store(false)

	// 2. 清空/排空订单簿（防止内存泄漏）
	engine.orderbooks.Range(func(key, value interface{}) bool {
		ob := value.(*OrderBook)
		err := ob.close()
		if err != nil {
			log.Printf("close order book error, key:%s\n", key)
		}
		return err == nil
	})

	// 3. 关闭 WAL 写入（停止刷盘线程）
	if engine.walEngine != nil {
		err := engine.walEngine.Flush() // 强制刷盘最后数据
		if err != nil {
			log.Printf("close wal engine error")
		}
		// 关闭文件句柄（防止新 Master 无法复制）
		engine.walEngine.Close()
	}

	return nil
}
