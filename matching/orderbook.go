package matching

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
	"orderbook-wal-lab/persistence"
)

// orderPool is used to reduce Order allocations in the hot path.
var orderPool = sync.Pool{
	New: func() any {
		return &common.Order{}
	},
}

// Command payload pools to reduce allocations during Unmarshal
var placeOrderCmdPool = sync.Pool{
	New: func() any {
		return &protocol.PlaceOrderCommand{}
	},
}

var cancelOrderCmdPool = sync.Pool{
	New: func() any {
		return &protocol.CancelOrderCommand{}
	},
}

func acquireOrder() *common.Order {
	return orderPool.Get().(*common.Order)
}

func releaseOrder(o *common.Order) {
	*o = common.Order{}
	orderPool.Put(o)
}

// DefaultLotSize is the fallback minimum trade unit (1e-8).
// This prevents infinite loops when quoteSize/price produces very small values.
var DefaultLotSize = udecimal.MustFromInt64(1, 8) // 0.00000001

// OrderBookOption configures an OrderBook.
type OrderBookOption func(*OrderBook)

// WithCommandObserver installs optional synchronous instrumentation. It runs
// after a durable command has finished execution (including business rejects),
// never for dropped commands or failed WAL writes. The callback must be fast,
// must not retain/mutate cmd, and must not call blocking OrderBook APIs.
// Normal service instances leave this nil; benchmarks use it to measure actual
// completion instead of treating successful enqueue as completed matching.
func WithCommandObserver(observer func(*protocol.Command)) OrderBookOption {
	return func(book *OrderBook) { book.commandObserver = observer }
}

// WithLotSize sets the minimum trade unit for the order book.
// When a Market order's calculated match size is less than this value,
// the order will be rejected with remaining funds returned.
// Default: 1e-8 (0.00000001) as a safety fallback.
func WithLotSize(size udecimal.Decimal) OrderBookOption {
	return func(book *OrderBook) {
		book.lotSize = size
	}
}

// OrderBook type
type OrderBook struct {
	marketID         string
	baseAsset        string           // 如 "BTC"
	quoteAsset       string           // 如 "USDT"
	lotSize          udecimal.Decimal // Minimum trade unit for Market orders
	seqID            atomic.Uint64    // Globally increasing sequence ID
	lastCmdSeqID     atomic.Uint64    // Last sequence ID of the command
	tradeID          atomic.Uint64    // Sequential trade ID counter
	isShutdown       atomic.Bool
	bidQueue         *queue
	askQueue         *queue
	cmdBuffer        *RingBuffer[common.InputEvent]
	done             chan struct{}
	shutdownComplete chan struct{}
	publishTrader    orderlog.PublishLog
	serializer       protocol.Serializer
	state            protocol.OrderBookState

	// WAL 持久化（单线程顺序处理）
	walEngine *persistence.WALEngine // WAL 引擎

	// 事件哈希链头（仅 consumer goroutine 访问）：最近一条已发布事件的 Hash，
	// 0 表示创世起点。快照保存、恢复还原，replay 从该锚点继续滚链。
	lastEventHash uint64

	// consumer 批处理复用缓冲（仅 consumer goroutine 使用）
	pendingCommands []*protocol.Command     // 已校验待撮合的命令
	pendingRecords  []persistence.WALRecord // 与 pendingCommands 一一对应的 WAL 记录

	// SeqID 顺序控制（单线程保证严格递增）
	nextSeqID       uint64 // 下一个分配的 SeqID
	commandObserver func(*protocol.Command)
}

// parseMarketID parses marketID like "BTC-USDT" into base and quote assets
func parseMarketID(marketID string) (base, quote string) {
	parts := strings.Split(marketID, "-")
	if len(parts) != 2 {
		return marketID, ""
	}
	return parts[0], parts[1]
}

// NewOrderBook creates a new order book instance.
func NewOrderBook(marketID string, publishTrader orderlog.PublishLog, opts ...OrderBookOption) *OrderBook {
	base, quote := parseMarketID(marketID)
	book := &OrderBook{
		marketID:         marketID,
		baseAsset:        base,
		quoteAsset:       quote,
		lotSize:          DefaultLotSize,
		bidQueue:         NewBuyerQueue(),
		askQueue:         NewSellerQueue(),
		done:             make(chan struct{}),
		shutdownComplete: make(chan struct{}),
		publishTrader:    publishTrader,
	}

	for _, opt := range opts {
		opt(book)
	}

	if book.serializer == nil {
		book.serializer = &protocol.DefaultJSONSerializer{}
	}

	book.cmdBuffer = NewRingBuffer[common.InputEvent](32768, book)

	// Explicitly set initial state (Review 8.4.3)
	book.state = protocol.OrderBookStateRunning

	// 初始化 SeqID（从 1 开始，单线程严格递增）
	book.nextSeqID = 1

	return book
}

// SetWALEngine 设置 WAL 引擎（必须在 Start 前调用）
func (book *OrderBook) SetWALEngine(wal *persistence.WALEngine) {
	book.walEngine = wal
}

// EnqueueCommand submits a command to the order book's ring buffer.
func (book *OrderBook) EnqueueCommand(cmd *protocol.Command) error {
	if book.isShutdown.Load() {
		return common.ErrShutdown
	}

	seq, ev := book.cmdBuffer.Claim()
	if seq == -1 {
		return common.ErrShutdown
	}

	ev.Cmd = cmd
	ev.Query = nil
	ev.Resp = nil
	ev.Replay = false

	book.cmdBuffer.Commit(seq)
	return nil
}

// ReplayCommand submits a WAL-replayed command to the order book's ring buffer.
// Unlike EnqueueCommand it produces no new WAL record — replay only rebuilds
// state and must not create side effects on the write path.
func (book *OrderBook) ReplayCommand(cmd *protocol.Command) error {
	if book.isShutdown.Load() {
		return common.ErrShutdown
	}

	seq, ev := book.cmdBuffer.Claim()
	if seq == -1 {
		return common.ErrShutdown
	}

	ev.Cmd = cmd
	ev.Query = nil
	ev.Resp = nil
	ev.Replay = true

	book.cmdBuffer.Commit(seq)
	return nil
}

// PlaceOrder submits an order to the order book asynchronously.
func (book *OrderBook) PlaceOrder(ctx context.Context, cmd *protocol.PlaceOrderCommand) error {
	if book.isShutdown.Load() {
		return common.ErrShutdown
	}

	if len(cmd.OrderType) == 0 || len(cmd.OrderID) == 0 {
		return common.ErrInvalidParam
	}

	bytes, err := book.serializer.Marshal(cmd)
	if err != nil {
		return err
	}

	protoCmd := &protocol.Command{
		MarketID: book.marketID,
		Type:     protocol.CmdPlaceOrder,
		Payload:  bytes,
	}
	return book.EnqueueCommand(protoCmd)
}

// AmendOrder submits a request to modify an existing order asynchronously.
func (book *OrderBook) AmendOrder(ctx context.Context, cmd *protocol.AmendOrderCommand) error {
	if len(cmd.OrderID) == 0 {
		return common.ErrInvalidParam
	}

	bytes, err := book.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	protoCmd := &protocol.Command{
		MarketID: book.marketID,
		Type:     protocol.CmdAmendOrder,
		Payload:  bytes,
	}
	return book.EnqueueCommand(protoCmd)
}

// CancelOrder submits a cancellation request for an order asynchronously.
func (book *OrderBook) CancelOrder(ctx context.Context, cmd *protocol.CancelOrderCommand) error {
	if len(cmd.OrderID) == 0 {
		return nil
	}

	bytes, err := book.serializer.Marshal(cmd)
	if err != nil {
		return err
	}
	protoCmd := &protocol.Command{
		MarketID: book.marketID,
		Type:     protocol.CmdCancelOrder,
		Payload:  bytes,
	}
	return book.EnqueueCommand(protoCmd)
}

// Depth returns the current depth of the order book up to the specified limit.
func (book *OrderBook) Depth(limit uint32) (*protocol.GetDepthResponse, error) {
	if limit == 0 {
		return nil, common.ErrInvalidParam
	}

	respChan := make(chan any, 1)
	book.cmdBuffer.Publish(common.InputEvent{
		Query: &protocol.GetDepthRequest{
			MarketID: book.marketID,
			Limit:    limit,
		},
		Resp: respChan,
	})

	select {
	case res := <-respChan:
		if result, ok := res.(*protocol.GetDepthResponse); ok {
			return result, nil
		}
		return nil, errors.New("unexpected response type")
	case <-time.After(time.Second):
		return nil, common.ErrTimeout
	}
}

// GetStats returns usage statistics for the order book.
func (book *OrderBook) GetStats() (*protocol.GetStatsResponse, error) {
	respChan := make(chan any, 1)
	book.cmdBuffer.Publish(common.InputEvent{
		Query: &protocol.GetStatsRequest{
			MarketID: book.marketID,
		},
		Resp: respChan,
	})

	select {
	case res := <-respChan:
		if result, ok := res.(*protocol.GetStatsResponse); ok {
			return result, nil
		}
		return nil, errors.New("unexpected response type")
	case <-time.After(time.Second):
		return nil, common.ErrTimeout
	}
}

// LastCmdSeqID returns the sequence ID of the last processed command.
func (book *OrderBook) LastCmdSeqID() uint64 {
	return book.lastCmdSeqID.Load()
}

// barrier blocks until the book has processed every event enqueued before the
// barrier query. Queries travel on the same ring buffer as commands and are
// answered in order, so a returned barrier implies all prior commands are done.
// Used to give WAL replay a hard completion boundary (no timeout: the book loop
// is running, so the barrier is guaranteed to be answered eventually).
func (book *OrderBook) barrier() error {
	respChan := make(chan any, 1)
	book.cmdBuffer.Publish(common.InputEvent{
		Query: &protocol.GetStatsRequest{
			MarketID: book.marketID,
		},
		Resp: respChan,
	})

	if _, ok := (<-respChan).(*protocol.GetStatsResponse); !ok {
		return errors.New("unexpected barrier response type")
	}
	return nil
}

// Start starts the order book loop.
func (book *OrderBook) Start() error {
	book.cmdBuffer.Start()
	<-book.done
	return nil
}

// OnBatch processes a batch of events drained from the RingBuffer.
// 连续的命令先攒成一批，经 WAL group commit 落盘后才按序撮合；
// query 事件是 barrier：先落盘并执行已攒的命令，再处理查询，保证查询看到最新状态。
func (book *OrderBook) OnBatch(events []*common.InputEvent) {
	book.pendingCommands = book.pendingCommands[:0]
	book.pendingRecords = book.pendingRecords[:0]

	for _, ev := range events {
		if ev.Cmd != nil {
			if ev.Replay {
				book.replayCommand(ev.Cmd)
				continue
			}
			if book.prepareCommand(ev.Cmd) {
				data, _ := book.serializer.Marshal(ev.Cmd)
				book.pendingCommands = append(book.pendingCommands, ev.Cmd)
				book.pendingRecords = append(book.pendingRecords, persistence.WALRecord{
					MarketID: book.marketID,
					SeqID:    ev.Cmd.SeqID,
					Data:     data,
				})
			}
			continue
		}

		if ev.Query != nil {
			book.flushPendingCommands()
			book.processQuery(ev)
		}
	}

	book.flushPendingCommands()
}

// replayCommand executes a WAL-replayed command without re-appending it:
// the record is already durable, and appending again would duplicate it.
// Buffered normal commands are flushed first to preserve ordering.
// prepareCommand 的顺序检查照常生效（重复丢弃、空洞暂停市场）。
func (book *OrderBook) replayCommand(cmd *protocol.Command) {
	book.flushPendingCommands()
	if book.prepareCommand(cmd) {
		book.executeCommand(cmd)
		book.lastCmdSeqID.Store(cmd.SeqID)
		if book.commandObserver != nil {
			book.commandObserver(cmd)
		}
	}
}

// prepareCommand 分配并校验 SeqID。
// 返回 false 表示该命令被丢弃（重复命令）或市场已暂停（SeqID 空洞）。
func (book *OrderBook) prepareCommand(cmd *protocol.Command) bool {
	// 单线程分配 SeqID（严格递增，保证顺序）
	if cmd.SeqID == 0 {
		cmd.SeqID = book.nextSeqID
	}

	// 允许第一个命令的 SeqID 非 1（用于 WAL 恢复场景）
	if book.nextSeqID == 1 && cmd.SeqID > 1 {
		common.Logger.Info("first command with non-initial seqID, adjusting",
			"market", book.marketID,
			"expected", book.nextSeqID,
			"got", cmd.SeqID)
		book.nextSeqID = cmd.SeqID
	}

	// 防御性检查：确保单线程顺序性
	if cmd.SeqID != book.nextSeqID {
		if cmd.SeqID > book.nextSeqID {
			common.Logger.Error("seqID gap detected, suspending market",
				"market", book.marketID,
				"expected", book.nextSeqID,
				"got", cmd.SeqID)
			// 暂停市场，防止数据不一致
			book.state = protocol.OrderBookStateSuspended
			return false
		}
		// 重复命令，丢弃
		common.Logger.Debug("duplicate command dropped",
			"market", book.marketID,
			"seqID", cmd.SeqID)
		return false
	}

	book.nextSeqID = cmd.SeqID + 1
	return true
}

// flushPendingCommands 将已攒的命令经 WAL 落盘后按序撮合。
// WAL-before-matching：整批 durable 之后才开始执行，落盘失败则暂停市场、丢弃这批命令。
func (book *OrderBook) flushPendingCommands() {
	if len(book.pendingCommands) == 0 {
		return
	}

	// 1. 写入 WAL 并等待 group commit 落盘（阻塞到 durable）
	if book.walEngine != nil {
		if err := book.walEngine.AppendBatch(book.pendingRecords); err != nil {
			common.Logger.Error("WAL append failed, suspending market",
				"market", book.marketID,
				"error", err)
			book.state = protocol.OrderBookStateSuspended
			book.pendingCommands = book.pendingCommands[:0]
			book.pendingRecords = book.pendingRecords[:0]
			return
		}
	}

	// 2. 执行撮合（单线程，顺序保证）
	for _, cmd := range book.pendingCommands {
		book.executeCommand(cmd)
		book.lastCmdSeqID.Store(cmd.SeqID)
		if book.commandObserver != nil {
			book.commandObserver(cmd)
		}
	}

	book.pendingCommands = book.pendingCommands[:0]
	book.pendingRecords = book.pendingRecords[:0]
}

// executeCommand 执行实际的命令逻辑
func (book *OrderBook) executeCommand(cmd *protocol.Command) {
	switch cmd.Type {
	case protocol.CmdSuspendMarket:
		payload := &protocol.SuspendMarketCommand{}
		if err := book.serializer.Unmarshal(cmd.Payload, payload); err != nil {
			book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonInvalidPayload, 0)
			return
		}
		book.handleSuspendMarket(payload)

	case protocol.CmdResumeMarket:
		payload := &protocol.ResumeMarketCommand{}
		if err := book.serializer.Unmarshal(cmd.Payload, payload); err != nil {
			book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonInvalidPayload, 0)
			return
		}
		book.handleResumeMarket(payload)

	case protocol.CmdUpdateConfig:
		payload := &protocol.UpdateConfigCommand{}
		if err := book.serializer.Unmarshal(cmd.Payload, payload); err != nil {
			book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonInvalidPayload, 0)
			return
		}
		book.handleUpdateConfig(payload)

	case protocol.CmdPlaceOrder:
		payload := placeOrderCmdPool.Get().(*protocol.PlaceOrderCommand)
		*payload = protocol.PlaceOrderCommand{} // Reset before use
		if err := book.serializer.Unmarshal(cmd.Payload, payload); err != nil {
			placeOrderCmdPool.Put(payload)
			book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonInvalidPayload, 0)
			return
		}

		if book.state == protocol.OrderBookStateHalted {
			book.rejectInvalidPayload(payload.OrderID, payload.UserID, protocol.RejectReasonMarketHalted, payload.Timestamp)
			placeOrderCmdPool.Put(payload)
			return
		}
		if book.state == protocol.OrderBookStateSuspended {
			book.rejectInvalidPayload(payload.OrderID, payload.UserID, protocol.RejectReasonMarketSuspended, payload.Timestamp)
			placeOrderCmdPool.Put(payload)
			return
		}

		book.handlePlaceOrder(payload)
		placeOrderCmdPool.Put(payload)
	case protocol.CmdCancelOrder:
		payload := cancelOrderCmdPool.Get().(*protocol.CancelOrderCommand)
		*payload = protocol.CancelOrderCommand{} // Reset before use
		if err := book.serializer.Unmarshal(cmd.Payload, payload); err != nil {
			cancelOrderCmdPool.Put(payload)
			book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonInvalidPayload, 0)
			return
		}

		// Cancel is allowed in Suspended state, but not Halted
		if book.state == protocol.OrderBookStateHalted {
			book.rejectInvalidPayload(payload.OrderID, payload.UserID, protocol.RejectReasonMarketHalted, payload.Timestamp)
			cancelOrderCmdPool.Put(payload)
			return
		}

		book.handleCancelOrder(payload)
		cancelOrderCmdPool.Put(payload)
	case protocol.CmdAmendOrder:
		var payload protocol.AmendOrderCommand
		if err := book.serializer.Unmarshal(cmd.Payload, &payload); err != nil {
			book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonInvalidPayload, 0)
			return
		}

		if book.state == protocol.OrderBookStateHalted {
			book.rejectInvalidPayload(payload.OrderID, payload.UserID, protocol.RejectReasonMarketHalted, payload.Timestamp)
			return
		}
		if book.state == protocol.OrderBookStateSuspended {
			book.rejectInvalidPayload(payload.OrderID, payload.UserID, protocol.RejectReasonMarketSuspended, payload.Timestamp)
			return
		}

		book.handleAmendOrder(&payload)
	default:
		// Ignore unknown command types
	}
}

func (book *OrderBook) processQuery(ev *common.InputEvent) {
	switch q := ev.Query.(type) {
	case *protocol.GetDepthRequest:
		result := book.depth(q.Limit)
		if ev.Resp != nil {
			select {
			case ev.Resp <- result:
			default:
			}
		}
	case *protocol.GetStatsRequest:
		stats := &protocol.GetStatsResponse{
			AskDepthCount: book.askQueue.depthCount(),
			AskOrderCount: book.askQueue.orderCount(),
			BidDepthCount: book.bidQueue.depthCount(),
			BidOrderCount: book.bidQueue.orderCount(),
		}
		if ev.Resp != nil {
			select {
			case ev.Resp <- stats:
			default:
			}
		}
	case *OrderBookSnapshot: // Snapshot query
		snap := book.createSnapshot()
		if ev.Resp != nil {
			select {
			case ev.Resp <- snap:
			default:
			}
		}
	}
}

// publish rolls the event hash chain for every log and then publishes them.
// MUST be the single choke point for all event publishing on the consumer
// goroutine — never call book.publishTrader.Publish directly.
func (book *OrderBook) publish(logsPtr *[]*orderlog.OrderBookLog) {
	for _, l := range *logsPtr {
		l.PrevHash = book.lastEventHash
		l.Hash = orderlog.ChainHash(l.PrevHash, l)
		book.lastEventHash = l.Hash
	}
	book.publishTrader.Publish(*logsPtr)
}

// EventChainHash returns the current event hash-chain head. Safe to call after
// a barrier query has drained the book (happens-after via the barrier channel).
func (book *OrderBook) EventChainHash() uint64 {
	return book.lastEventHash
}

func (book *OrderBook) rejectInvalidPayload(orderID string, userID uint64, reason protocol.RejectReason, timestamp int64) {
	logsPtr := orderlog.AcquireLogSlice()
	log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, orderID, userID, reason, timestamp)
	*logsPtr = append(*logsPtr, log)
	book.publish(logsPtr)
	orderlog.ReleaseBookLog(log)
	orderlog.ReleaseLogSlice(logsPtr)
}

// handlePlaceOrder matches protocol Payloads to internal logic.
func (book *OrderBook) handlePlaceOrder(cmd *protocol.PlaceOrderCommand) {
	// Parse strings to decimals
	price, err := udecimal.Parse(cmd.Price)
	if err != nil {
		book.rejectInvalidPayload(cmd.OrderID, cmd.UserID, protocol.RejectReasonInvalidPayload, cmd.Timestamp)
		return
	}
	size, err := udecimal.Parse(cmd.Size)
	if err != nil {
		book.rejectInvalidPayload(cmd.OrderID, cmd.UserID, protocol.RejectReasonInvalidPayload, cmd.Timestamp)
		return
	}

	visibleSize, _ := udecimal.Parse(cmd.VisibleSize)
	quoteSize, _ := udecimal.Parse(cmd.QuoteSize)

	book.placeOrder(cmd.OrderID, cmd.Side, price, size, visibleSize, quoteSize, cmd.OrderType, cmd.UserID, cmd.Timestamp)
}

func (book *OrderBook) handleCancelOrder(cmd *protocol.CancelOrderCommand) {
	book.cancelOrder(cmd.OrderID, cmd.UserID, cmd.Timestamp)
}

func (book *OrderBook) handleAmendOrder(cmd *protocol.AmendOrderCommand) {
	newPrice, _ := udecimal.Parse(cmd.NewPrice)
	newSize, _ := udecimal.Parse(cmd.NewSize)
	book.amendOrder(cmd.OrderID, cmd.UserID, newPrice, newSize, cmd.Timestamp)
}

// Shutdown signals the order book to stop.
func (book *OrderBook) Shutdown(ctx context.Context) error {
	if book.isShutdown.CompareAndSwap(false, true) {
		close(book.done)
	}
	return book.cmdBuffer.Shutdown(ctx)
}

// placeOrder processes the addition of an order.
func (book *OrderBook) placeOrder(orderID string, side common.Side, price, size, visibleSize, quoteSize udecimal.Decimal, orderType common.OrderType, userID uint64, timestamp int64) {
	if book.bidQueue.order(orderID) != nil || book.askQueue.order(orderID) != nil {
		logsPtr := orderlog.AcquireLogSlice()
		log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, orderID, userID, protocol.RejectReasonDuplicateID, timestamp)
		*logsPtr = append(*logsPtr, log)
		book.publish(logsPtr)
		orderlog.ReleaseBookLog(log)
		orderlog.ReleaseLogSlice(logsPtr)
		return
	}

	order := acquireOrder()
	order.ID = orderID
	order.Side = side
	order.Price = price
	order.Size = size
	order.Type = orderType
	order.UserID = userID
	order.Timestamp = timestamp

	// For Iceberg orders, store VisibleLimit but DON'T split Size yet.
	// The split happens when the order enters the book (Maker/Passive phase),
	// not during aggressive matching (Taker phase).
	// This follows spec 3.2.A: "Use full Size for aggressive matching."
	if visibleSize.GreaterThan(udecimal.Zero) && visibleSize.LessThan(size) {
		order.VisibleLimit = visibleSize
		// HiddenSize and Size adjustment will happen in handleLimitOrder when resting
	}

	var logsPtr *[]*orderlog.OrderBookLog
	switch order.Type {
	case common.Limit:
		logsPtr = book.handleLimitOrder(order, timestamp)
	case common.FOK:
		logsPtr = book.handleFOKOrder(order, timestamp)
	case common.IOC:
		logsPtr = book.handleIOCOrder(order, timestamp)
	case common.PostOnly:
		logsPtr = book.handlePostOnlyOrder(order, timestamp)
	case common.Market:
		logsPtr = book.handleMarketOrder(order, quoteSize, timestamp)
	default:
		// Ignore or handle unknown types
	}

	if logsPtr != nil {
		if len(*logsPtr) > 0 {
			book.publish(logsPtr)
			for _, log := range *logsPtr {
				orderlog.ReleaseBookLog(log)
			}
		}
		orderlog.ReleaseLogSlice(logsPtr)
	}
}

// amendOrder processes the modification of an order.
func (book *OrderBook) amendOrder(orderID string, userID uint64, newPrice, newSize udecimal.Decimal, timestamp int64) {
	order, ok := book.findOrder(orderID)
	if !ok || order.UserID != userID {
		logsPtr := orderlog.AcquireLogSlice()
		log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, orderID, userID, protocol.RejectReasonOrderNotFound, timestamp)
		*logsPtr = append(*logsPtr, log)
		book.publish(logsPtr)
		orderlog.ReleaseBookLog(log)
		orderlog.ReleaseLogSlice(logsPtr)
		return
	}

	myQueue := book.bidQueue
	if order.Side == common.Sell {
		myQueue = book.askQueue
	}

	oldPrice := order.Price
	oldTotalSize := order.Size.Add(order.HiddenSize)

	isPriceChange := !oldPrice.Equal(newPrice)
	isSizeIncrease := newSize.GreaterThan(oldTotalSize)

	if isPriceChange || isSizeIncrease {
		// Path 1: Priority Loss (Re-match)
		myQueue.removeOrder(oldPrice, order.ID)
		order.Price = newPrice
		order.Timestamp = timestamp

		// Recalculate Iceberg fields for the new total size
		if order.VisibleLimit.IsZero() {
			order.Size = newSize
			order.HiddenSize = udecimal.Zero
		} else {
			if newSize.GreaterThan(order.VisibleLimit) {
				order.Size = order.VisibleLimit
				order.HiddenSize = newSize.Sub(order.VisibleLimit)
			} else {
				order.Size = newSize
				order.HiddenSize = udecimal.Zero
			}
		}

		log := orderlog.NewAmendLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Price, newSize, oldPrice, oldTotalSize, order.Type, timestamp)
		amendLogsPtr := orderlog.AcquireLogSlice()
		*amendLogsPtr = append(*amendLogsPtr, log)
		book.publish(amendLogsPtr)
		orderlog.ReleaseBookLog(log)
		orderlog.ReleaseLogSlice(amendLogsPtr)

		logsPtr := book.handleLimitOrder(order, timestamp)
		if logsPtr != nil {
			if len(*logsPtr) > 0 {
				book.publish(logsPtr)
				for _, log := range *logsPtr {
					orderlog.ReleaseBookLog(log)
				}
			}
			orderlog.ReleaseLogSlice(logsPtr)
		}
	} else {
		// Path 2: Priority Retention (In-place update)
		if newSize.LessThan(oldTotalSize) {
			delta := oldTotalSize.Sub(newSize)
			// Prioritize deducting from HiddenSize
			if delta.LessThanOrEqual(order.HiddenSize) {
				order.HiddenSize = order.HiddenSize.Sub(delta)
			} else {
				remainingDelta := delta.Sub(order.HiddenSize)
				order.HiddenSize = udecimal.Zero
				newVisibleSize := order.Size.Sub(remainingDelta)
				// Update the queue with the new visible size (this also updates order.Size)
				myQueue.updateOrderSize(order.ID, newVisibleSize)
			}
		}

		log := orderlog.NewAmendLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Price, newSize, oldPrice, oldTotalSize, order.Type, timestamp)
		amendLogsPtr := orderlog.AcquireLogSlice()
		*amendLogsPtr = append(*amendLogsPtr, log)
		book.publish(amendLogsPtr)
		orderlog.ReleaseBookLog(log)
		orderlog.ReleaseLogSlice(amendLogsPtr)
	}
}

// cancelOrder processes an order cancellation.
func (book *OrderBook) cancelOrder(orderID string, userID uint64, timestamp int64) {
	order, ok := book.findOrder(orderID)
	if !ok || order.UserID != userID {
		logsPtr := orderlog.AcquireLogSlice()
		log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, orderID, userID, protocol.RejectReasonOrderNotFound, timestamp)
		*logsPtr = append(*logsPtr, log)
		book.publish(logsPtr)
		orderlog.ReleaseBookLog(log)
		orderlog.ReleaseLogSlice(logsPtr)
		return
	}

	myQueue := book.bidQueue
	if order.Side == common.Sell {
		myQueue = book.askQueue
	}

	myQueue.removeOrder(order.Price, order.ID)
	logsPtr := orderlog.AcquireLogSlice()
	totalSize := order.Size.Add(order.HiddenSize)
	log := orderlog.NewCancelLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Price, totalSize, order.Type, timestamp)
	*logsPtr = append(*logsPtr, log)
	book.publish(logsPtr)

	orderlog.ReleaseBookLog(log)
	orderlog.ReleaseLogSlice(logsPtr)
}

func (book *OrderBook) findOrder(orderID string) (*common.Order, bool) {
	order := book.bidQueue.order(orderID)
	if order != nil {
		return order, true
	}
	order = book.askQueue.order(orderID)
	if order != nil {
		return order, true
	}
	return nil, false
}

// depth returns the snapshot of the order book depth.
func (book *OrderBook) depth(limit uint32) *protocol.GetDepthResponse {
	return &protocol.GetDepthResponse{
		UpdateID: book.seqID.Load(),
		Asks:     book.askQueue.depth(limit),
		Bids:     book.bidQueue.depth(limit),
	}
}

// TakeSnapshot is used by the Engine to request a snapshot.
func (book *OrderBook) TakeSnapshot() (*OrderBookSnapshot, error) {
	respChan := make(chan any, 1)
	book.cmdBuffer.Publish(common.InputEvent{
		Query: &OrderBookSnapshot{}, // Use empty snapshot as query signal
		Resp:  respChan,
	})

	select {
	case res := <-respChan:
		if snap, ok := res.(*OrderBookSnapshot); ok {
			return snap, nil
		}
		return nil, errors.New("unexpected snapshot response")
	case <-time.After(5 * time.Second):
		return nil, common.ErrTimeout
	}
}

// createSnapshot internal logic to build the snapshot.
func (book *OrderBook) createSnapshot() *OrderBookSnapshot {
	return &OrderBookSnapshot{
		MarketID:       book.marketID,
		SeqID:          book.seqID.Load(),
		LastCmdSeqID:   book.lastCmdSeqID.Load(),
		TradeID:        book.tradeID.Load(),
		EventChainHash: book.lastEventHash,
		Bids:           book.bidQueue.toSnapshot(),
		Asks:           book.askQueue.toSnapshot(),
		State:          book.state,
		MinLotSize:     book.lotSize,
	}
}

// Restore restores the order book state from a snapshot.
func (book *OrderBook) Restore(snap *OrderBookSnapshot) {
	book.seqID.Store(snap.SeqID)
	book.lastEventHash = snap.EventChainHash
	// Check for nil decimal (zero value) in case of old snapshot or default
	if snap.MinLotSize.IsZero() {
		book.lotSize = DefaultLotSize
	} else {
		book.lotSize = snap.MinLotSize
	}
	book.state = snap.State
	book.lastCmdSeqID.Store(snap.LastCmdSeqID)
	// 恢复 nextSeqID：下一个分配的 SeqID 是 LastCmdSeqID + 1
	// 如果 LastCmdSeqID 为 0（新市场），则从 1 开始
	if snap.LastCmdSeqID > 0 {
		book.nextSeqID = snap.LastCmdSeqID + 1
	}
	book.tradeID.Store(snap.TradeID)

	for _, o := range snap.Bids {
		newOrder := acquireOrder()
		*newOrder = *o
		book.bidQueue.insertOrder(newOrder, false)
	}
	for _, o := range snap.Asks {
		newOrder := acquireOrder()
		*newOrder = *o
		book.askQueue.insertOrder(newOrder, false)
	}
}

// handleLimitOrder handles Limit orders.
func (book *OrderBook) handleLimitOrder(order *common.Order, timestamp int64) *[]*orderlog.OrderBookLog {
	var myQueue, targetQueue *queue
	if order.Side == common.Buy {
		myQueue = book.bidQueue
		targetQueue = book.askQueue
	} else {
		myQueue = book.askQueue
		targetQueue = book.bidQueue
	}

	logsPtr := orderlog.AcquireLogSlice()

	for {
		tOrd := targetQueue.peekHeadOrder()
		if tOrd == nil {
			book.prepareIcebergForResting(order)
			myQueue.insertOrder(order, false)
			log := orderlog.NewOpenLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Price, order.Size, order.Type, timestamp)
			*logsPtr = append(*logsPtr, log)
			return logsPtr
		}

		if (order.Side == common.Buy && order.Price.LessThan(tOrd.Price)) ||
			(order.Side == common.Sell && order.Price.GreaterThan(tOrd.Price)) {
			book.prepareIcebergForResting(order)
			myQueue.insertOrder(order, false)
			log := orderlog.NewOpenLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Price, order.Size, order.Type, timestamp)
			*logsPtr = append(*logsPtr, log)
			return logsPtr
		}

		tOrd = targetQueue.popHeadOrder()
		if order.Size.GreaterThanOrEqual(tOrd.Size) {
			//交易confirm
			log := orderlog.NewMatchLog(book.seqID.Add(1), book.tradeID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Type, tOrd.ID, tOrd.UserID, tOrd.Price, tOrd.Size, timestamp)
			*logsPtr = append(*logsPtr, log)
			order.Size = order.Size.Sub(tOrd.Size)

			if !book.checkReplenish(tOrd, targetQueue, logsPtr, timestamp) {
				releaseOrder(tOrd)
			}

			if order.Size.Equal(udecimal.Zero) {
				releaseOrder(order)
				break
			}
		} else {
			log := orderlog.NewMatchLog(book.seqID.Add(1), book.tradeID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Type, tOrd.ID, tOrd.UserID, tOrd.Price, order.Size, timestamp)
			*logsPtr = append(*logsPtr, log)
			tOrd.Size = tOrd.Size.Sub(order.Size)
			targetQueue.insertOrder(tOrd, true)
			releaseOrder(order)
			break
		}
	}
	return logsPtr
}

// prepareIcebergForResting splits an Iceberg order's size into visible and hidden parts
// when the order is about to rest in the order book.
func (book *OrderBook) prepareIcebergForResting(order *common.Order) {
	if order.VisibleLimit.GreaterThan(udecimal.Zero) && order.HiddenSize.IsZero() && order.Size.GreaterThan(order.VisibleLimit) {
		order.HiddenSize = order.Size.Sub(order.VisibleLimit)
		order.Size = order.VisibleLimit
	}
}

// handleIOCOrder handles Immediate Or Cancel orders.
func (book *OrderBook) handleIOCOrder(order *common.Order, timestamp int64) *[]*orderlog.OrderBookLog {
	var targetQueue *queue
	if order.Side == common.Buy {
		targetQueue = book.askQueue
	} else {
		targetQueue = book.bidQueue
	}

	logsPtr := orderlog.AcquireLogSlice()
	for {
		tOrd := targetQueue.peekHeadOrder()
		if tOrd == nil {
			log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, protocol.RejectReasonNoLiquidity, timestamp)
			log.Side, log.Price, log.Size, log.OrderType = order.Side, order.Price, order.Size, order.Type
			*logsPtr = append(*logsPtr, log)
			releaseOrder(order)
			return logsPtr
		}

		if (order.Side == common.Buy && order.Price.LessThan(tOrd.Price)) || (order.Side == common.Sell && order.Price.GreaterThan(tOrd.Price)) {
			log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, protocol.RejectReasonPriceMismatch, timestamp)
			log.Side, log.Price, log.Size, log.OrderType = order.Side, order.Price, order.Size, order.Type
			*logsPtr = append(*logsPtr, log)
			releaseOrder(order)
			return logsPtr
		}

		tOrd = targetQueue.popHeadOrder()
		if order.Size.GreaterThanOrEqual(tOrd.Size) {
			log := orderlog.NewMatchLog(book.seqID.Add(1), book.tradeID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Type, tOrd.ID, tOrd.UserID, tOrd.Price, tOrd.Size, timestamp)
			*logsPtr = append(*logsPtr, log)
			order.Size = order.Size.Sub(tOrd.Size)

			if !book.checkReplenish(tOrd, targetQueue, logsPtr, timestamp) {
				releaseOrder(tOrd)
			}

			if order.Size.Equal(udecimal.Zero) {
				releaseOrder(order)
				break
			}
		} else {
			log := orderlog.NewMatchLog(book.seqID.Add(1), book.tradeID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Type, tOrd.ID, tOrd.UserID, tOrd.Price, order.Size, timestamp)
			*logsPtr = append(*logsPtr, log)
			tOrd.Size = tOrd.Size.Sub(order.Size)
			targetQueue.insertOrder(tOrd, true)
			releaseOrder(order)
			break
		}
	}
	return logsPtr
}

// handleFOKOrder handles Fill Or Kill orders.
func (book *OrderBook) handleFOKOrder(order *common.Order, timestamp int64) *[]*orderlog.OrderBookLog {
	var targetQueue *queue
	if order.Side == common.Buy {
		targetQueue = book.askQueue
	} else {
		targetQueue = book.bidQueue
	}

	// Phase 1: Check if can be fully filled
	remainingSize := order.Size
	canFill := false
	hasLiquidityAtPrice := false
	it := targetQueue.priceIterator()
	for it.Valid() {
		price, unit := it.PriceUnit()
		if (order.Side == common.Buy && order.Price.LessThan(price)) || (order.Side == common.Sell && order.Price.GreaterThan(price)) {
			break
		}
		hasLiquidityAtPrice = true
		if remainingSize.GreaterThan(unit.totalSize) {
			remainingSize = remainingSize.Sub(unit.totalSize)
		} else {
			canFill = true
			break
		}
		it.Next()
	}

	if !canFill {
		logsPtr := orderlog.AcquireLogSlice()
		reason := protocol.RejectReasonInsufficientSize
		if !hasLiquidityAtPrice {
			// If we didn't find ANY order matching the price, it might be PriceMismatch or NoLiquidity
			if targetQueue.peekHeadOrder() == nil {
				reason = protocol.RejectReasonNoLiquidity
			} else {
				reason = protocol.RejectReasonPriceMismatch
			}
		}
		log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, reason, timestamp)
		log.Side, log.Price, log.Size, log.OrderType = order.Side, order.Price, order.Size, order.Type
		*logsPtr = append(*logsPtr, log)
		releaseOrder(order)
		return logsPtr
	}

	// Phase 2: Execute match (same as IOC/Limit logic but guaranteed to finish)
	return book.handleIOCOrder(order, timestamp)
}

// handlePostOnlyOrder handles Post-Only orders.
func (book *OrderBook) handlePostOnlyOrder(order *common.Order, timestamp int64) *[]*orderlog.OrderBookLog {
	var targetQueue *queue
	if order.Side == common.Buy {
		targetQueue = book.askQueue
	} else {
		targetQueue = book.bidQueue
	}

	tOrd := targetQueue.peekHeadOrder()
	if tOrd != nil {
		if (order.Side == common.Buy && order.Price.GreaterThanOrEqual(tOrd.Price)) || (order.Side == common.Sell && order.Price.LessThanOrEqual(tOrd.Price)) {
			logsPtr := orderlog.AcquireLogSlice()
			log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, protocol.RejectReasonPostOnlyMatch, timestamp)
			log.Side, log.Price, log.Size, log.OrderType = order.Side, order.Price, order.Size, order.Type
			*logsPtr = append(*logsPtr, log)
			releaseOrder(order)
			return logsPtr
		}
	}

	return book.handleLimitOrder(order, timestamp)
}

// handleMarketOrder handles Market orders.
func (book *OrderBook) handleMarketOrder(order *common.Order, quoteSize udecimal.Decimal, timestamp int64) *[]*orderlog.OrderBookLog {
	var targetQueue *queue
	if order.Side == common.Buy {
		targetQueue = book.askQueue
	} else {
		targetQueue = book.bidQueue
	}

	logsPtr := orderlog.AcquireLogSlice()
	for {
		tOrd := targetQueue.peekHeadOrder()
		if tOrd == nil {
			log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, protocol.RejectReasonNoLiquidity, timestamp)
			log.Side, log.Price, log.OrderType = order.Side, order.Price, order.Type
			if order.Type == common.Market && !quoteSize.IsZero() {
				log.Size = quoteSize
			} else {
				log.Size = order.Size
			}
			*logsPtr = append(*logsPtr, log)
			releaseOrder(order)
			break
		}

		matchSize := order.Size
		useQuote := matchSize.IsZero() && order.Type == common.Market && !quoteSize.IsZero()
		if useQuote {
			maxSize, _ := quoteSize.Div(tOrd.Price)
			matchSize = maxSize
		}

		if matchSize.GreaterThan(tOrd.Size) {
			matchSize = tOrd.Size
		}

		// Check if match size is below minimum trade unit (LotSize)
		// This prevents infinite loops when quoteSize/price produces very small values.
		if matchSize.LessThan(book.lotSize) {
			// Cannot match anymore (remaining quantity below minimum trade unit)
			// Produce Reject Log so OMS can unfreeze the remaining funds.
			log := orderlog.NewRejectLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, protocol.RejectReasonNoLiquidity, timestamp)
			log.Side, log.Price, log.OrderType = order.Side, order.Price, order.Type
			if useQuote {
				log.Size = quoteSize // Remaining quote size that couldn't be matched
			} else {
				log.Size = order.Size
			}
			*logsPtr = append(*logsPtr, log)
			releaseOrder(order)
			break
		}

		log := orderlog.NewMatchLog(book.seqID.Add(1), book.tradeID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Type, tOrd.ID, tOrd.UserID, tOrd.Price, matchSize, timestamp)
		*logsPtr = append(*logsPtr, log)

		if useQuote {
			quoteSize = quoteSize.Sub(matchSize.Mul(tOrd.Price))
		} else {
			order.Size = order.Size.Sub(matchSize)
		}

		tOrd = targetQueue.popHeadOrder()
		if matchSize.Equal(tOrd.Size) {
			if !book.checkReplenish(tOrd, targetQueue, logsPtr, timestamp) {
				releaseOrder(tOrd)
			}
		} else {
			tOrd.Size = tOrd.Size.Sub(matchSize)
			targetQueue.insertOrder(tOrd, true)
		}

		// Termination condition
		if (useQuote && quoteSize.IsZero()) || (!useQuote && order.Size.IsZero()) {
			releaseOrder(order)
			break
		}
	}
	return logsPtr
}

func (book *OrderBook) checkReplenish(order *common.Order, q *queue, logsPtr *[]*orderlog.OrderBookLog, timestamp int64) bool {
	if order.HiddenSize.GreaterThan(udecimal.Zero) {
		reloadQty := order.VisibleLimit
		if order.HiddenSize.LessThan(reloadQty) {
			reloadQty = order.HiddenSize
		}
		order.Size = reloadQty
		order.HiddenSize = order.HiddenSize.Sub(reloadQty)
		order.Timestamp = timestamp
		q.insertOrder(order, false) // Insert at end (Priority Loss)

		log := orderlog.NewOpenLog(book.seqID.Add(1), book.marketID, order.ID, order.UserID, order.Side, order.Price, order.Size, order.Type, timestamp)
		*logsPtr = append(*logsPtr, log)
		return true
	}
	return false
}

// handleSuspendMarket updates the order book state to Suspended.
func (book *OrderBook) handleSuspendMarket(cmd *protocol.SuspendMarketCommand) {
	// If already Halted, cannot Suspend (Halted is terminal state for now)
	if book.state == protocol.OrderBookStateHalted {
		book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonMarketHalted, 0)
		return
	}
	book.state = protocol.OrderBookStateSuspended
	// Note: We don't generate a specific log for state change yet,
	// relying on the upstream Command Log for audit.
}

// handleResumeMarket updates the order book state to Running.
func (book *OrderBook) handleResumeMarket(cmd *protocol.ResumeMarketCommand) {
	if book.state == protocol.OrderBookStateHalted {
		book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonMarketHalted, 0)
		return
	}
	book.state = protocol.OrderBookStateRunning
}

// handleUpdateConfig updates order book configuration.
func (book *OrderBook) handleUpdateConfig(cmd *protocol.UpdateConfigCommand) {
	if cmd.MinLotSize != "" {
		size, err := udecimal.Parse(cmd.MinLotSize)
		if err != nil {
			book.rejectInvalidPayload("unknown", 0, protocol.RejectReasonInvalidPayload, 0)
			return
		}
		book.lotSize = size
	}
}

// 关闭订单薄
func (book *OrderBook) close() error {
	// 1. 等待在途订单完成或取消 - 使用 Shutdown 等待 RingBuffer 中的命令全部处理完成
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := book.Shutdown(ctx); err != nil {
		return fmt.Errorf("orderbook close shutdown failed: %w", err)
	}

	// 2. 清空内存中的订单簿（关键！）- 创建新的队列替换旧的，让 GC 回收旧数据
	book.bidQueue = NewBuyerQueue()
	book.askQueue = NewSellerQueue()

	return nil
}
