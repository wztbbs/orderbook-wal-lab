package store

import (
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/analytics"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
)

// consumerName identifies this service in consumer_offsets.
const consumerName = "analytics"

// snapshotIntervalNS 是同一市场两次快照之间的最小事件时间间隔：快照只为
// 喂给"盘口质量时序"类分析，按秒级节流即可，避免高频市场刷爆快照表。
const snapshotIntervalNS = int64(1_000_000_000)

// bucketOf 把 UnixNano 事件时间截断到分钟桶起点（Unix 秒）。
func bucketOf(ts int64) int64 { return ts / 1_000_000_000 / 60 * 60 }

// Aggregator 消费分析事件流，把订单簿事件投影成影子统计表（分钟桶聚合、
// 活跃用户、盘口快照）。与 Ledger 同样 fail-stop：缺口或断链即 halt，
// 后续批次直接丢弃——分析数据宁可标记不可信也不产出脏数；恢复走 Reset
// 清影子表后从事件日志全量重放。
//
// 影子簿是内存态，与库内投影同属一个 consume 事务的写入路径；批次中途
// 失败时库内改动随事务回滚，但内存影子簿不回滚——此时 Aggregator 已
// halt 不再出数，Reset 会一并清掉内存态，因此无需为影子簿做回滚。
type Aggregator struct {
	db *sql.DB
	mu sync.Mutex // 序列化 Apply/Reset；单写者纪律

	halted  bool
	haltErr error

	shadowBooks  map[string]*shadowBook
	lastSnapshot map[string]int64 // market -> 上次落快照的事件时间
}

// NewAggregator opens (or creates) the analytics database at path.
func NewAggregator(path string) (*Aggregator, error) {
	db, err := openDB(path)
	if err != nil {
		return nil, err
	}
	return &Aggregator{
		db:           db,
		shadowBooks:  make(map[string]*shadowBook),
		lastSnapshot: make(map[string]int64),
	}, nil
}

// Close closes the underlying database.
func (a *Aggregator) Close() error {
	return a.db.Close()
}

// Halted reports whether consumption has fail-stopped.
func (a *Aggregator) Halted() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.halted
}

// HaltError returns the error that halted the aggregator, if any.
func (a *Aggregator) HaltError() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.haltErr
}

// halt must be called with a.mu held.
func (a *Aggregator) halt(err error) {
	if !a.halted {
		a.halted = true
		a.haltErr = err
	}
	common.Logger.Error("analytics aggregator halted", "err", err)
}

// Run consumes the analytics event stream until Close, draining any batches
// already in flight before returning.
func (a *Aggregator) Run(stream *analytics.Stream) {
	for {
		select {
		case evs := <-stream.C():
			a.Apply(evs)
		case <-stream.Done():
			// 排尽已投递的尾部批次再退出
			for {
				select {
				case evs := <-stream.C():
					a.Apply(evs)
				default:
					return
				}
			}
		}
	}
}

// Apply consumes a batch of analytics events synchronously.
// Replay duplicates are skipped via consumer_offsets; gaps and
// hash-chain breaks halt the aggregator (fail-stop).
func (a *Aggregator) Apply(evs []analytics.Event) {
	if len(evs) == 0 {
		return
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.halted {
		common.Logger.Error("analytics aggregator halted, dropping events", "count", len(evs))
		return
	}

	tx, err := a.db.Begin()
	if err != nil {
		a.halt(err)
		return
	}

	touched := make(map[string]int64) // market -> 批内最大事件时间
	for i := range evs {
		ev := &evs[i]
		if err := a.consume(tx, ev); err != nil {
			tx.Rollback()
			a.halt(fmt.Errorf("consume %s seq %d: %w", ev.MarketID, ev.SeqID, err))
			return
		}
		if ev.Timestamp > touched[ev.MarketID] {
			touched[ev.MarketID] = ev.Timestamp
		}
	}

	// 批次内事件全部落账后按市场采样快照，与统计写入同属一个事务。
	for marketID, ts := range touched {
		book := a.shadowBooks[marketID]
		if book == nil {
			continue
		}
		snap, ok := book.snapshot()
		if !ok {
			continue // 空簿/单边簿不落空行
		}
		if last := a.lastSnapshot[marketID]; last != 0 && ts-last < snapshotIntervalNS {
			continue
		}
		if _, err := tx.Exec(
			`INSERT INTO book_snapshots
			 (market_id, ts, best_bid, best_ask, spread_bps,
			  bid_depth_10bps, ask_depth_10bps, bid_depth_100bps, ask_depth_100bps)
			 VALUES (?,?,?,?,?,?,?,?,?)`,
			marketID, ts, decStr(snap.bestBid), decStr(snap.bestAsk), decStr(snap.spreadBps),
			decStr(snap.bidDepth10), decStr(snap.askDepth10),
			decStr(snap.bidDepth100), decStr(snap.askDepth100),
		); err != nil {
			tx.Rollback()
			a.halt(err)
			return
		}
		a.lastSnapshot[marketID] = ts
	}

	if err := tx.Commit(); err != nil {
		a.halt(err)
	}
}

// consume applies one event with idempotency, ordering, and chain checks.
func (a *Aggregator) consume(tx *sql.Tx, ev *analytics.Event) error {
	lastSeq, lastHash, err := a.offset(tx, ev.MarketID)
	if err != nil {
		return err
	}

	// Replay duplicate: already applied — skip.
	if ev.SeqID <= lastSeq {
		return nil
	}
	// Gap: lastSeq==0 means this consumer has never seen the market (fresh
	// consumer joining mid-stream is allowed); afterwards seq must be +1.
	if lastSeq != 0 && ev.SeqID != lastSeq+1 {
		return fmt.Errorf("event gap: expected seq %d, got %d", lastSeq+1, ev.SeqID)
	}
	// Hash chain: the event must continue the chain we last stored.
	if lastHash != 0 && ev.PrevHash != lastHash {
		return fmt.Errorf("hash chain broken at seq %d", ev.SeqID)
	}

	bucket := bucketOf(ev.Timestamp)
	switch ev.Type {
	case protocol.LogTypeOpen:
		if err := a.mutateMarket(tx, ev, bucket, func(ms *marketStats) { ms.openCount++ }); err != nil {
			return err
		}
		if err := a.markActive(tx, ev, bucket, "placer", ev.UserID); err != nil {
			return err
		}
		if err := a.mutateUser(tx, ev, bucket, ev.UserID, func(us *userStats) { us.placed++ }); err != nil {
			return err
		}
		a.book(ev.MarketID).onOpen(*ev)
	case protocol.LogTypeMatch:
		if err := a.mutateMarket(tx, ev, bucket, func(ms *marketStats) {
			ms.tradeCount++
			ms.volumeBase = ms.volumeBase.Add(ev.Size)
			ms.volumeQuote = ms.volumeQuote.Add(ev.Amount)
			// taker 方向决定主动买卖额：taker 买则计入主动买入额
			if ev.Side == common.Buy {
				ms.takerBuyQuote = ms.takerBuyQuote.Add(ev.Amount)
			} else {
				ms.takerSellQuote = ms.takerSellQuote.Add(ev.Amount)
			}
		}); err != nil {
			return err
		}
		if err := a.markActive(tx, ev, bucket, "taker", ev.UserID); err != nil {
			return err
		}
		if err := a.markActive(tx, ev, bucket, "maker", ev.MakerUserID); err != nil {
			return err
		}
		self := ev.UserID == ev.MakerUserID
		if err := a.mutateUser(tx, ev, bucket, ev.UserID, func(us *userStats) {
			us.takerFills++
			us.takerVolume = us.takerVolume.Add(ev.Size)
			if self {
				us.selfTradeCount++
				us.selfTradeVolume = us.selfTradeVolume.Add(ev.Size)
			}
		}); err != nil {
			return err
		}
		if err := a.mutateUser(tx, ev, bucket, ev.MakerUserID, func(us *userStats) {
			us.makerFills++
			us.makerVolume = us.makerVolume.Add(ev.Size)
		}); err != nil {
			return err
		}
		a.book(ev.MarketID).onMatch(*ev)
	case protocol.LogTypeCancel:
		if err := a.mutateMarket(tx, ev, bucket, func(ms *marketStats) { ms.cancelCount++ }); err != nil {
			return err
		}
		if err := a.mutateUser(tx, ev, bucket, ev.UserID, func(us *userStats) {
			us.cancels++
			// cancel 事件的 Size 是撤单时的剩余量，累加为撤单量供行为分析
			us.cancelVolume = us.cancelVolume.Add(ev.Size)
		}); err != nil {
			return err
		}
		a.book(ev.MarketID).onCancel(*ev)
	case protocol.LogTypeAmend:
		if err := a.mutateMarket(tx, ev, bucket, func(ms *marketStats) { ms.amendCount++ }); err != nil {
			return err
		}
		if err := a.mutateUser(tx, ev, bucket, ev.UserID, func(us *userStats) { us.amends++ }); err != nil {
			return err
		}
		a.book(ev.MarketID).onAmend(*ev)
	case protocol.LogTypeReject:
		if err := a.mutateMarket(tx, ev, bucket, func(ms *marketStats) { ms.rejectCount++ }); err != nil {
			return err
		}
		if err := a.mutateUser(tx, ev, bucket, ev.UserID, func(us *userStats) { us.rejects++ }); err != nil {
			return err
		}
	}

	return a.setOffset(tx, ev.MarketID, ev.SeqID, ev.Hash)
}

// book returns the market's shadow book, creating it on first use.
func (a *Aggregator) book(marketID string) *shadowBook {
	b := a.shadowBooks[marketID]
	if b == nil {
		b = newShadowBook()
		a.shadowBooks[marketID] = b
	}
	return b
}

// ---------------------------------------------------------------------------
// Row read-modify-write helpers (decimal math in Go, storage as strings)
// ---------------------------------------------------------------------------

type marketStats struct {
	tradeCount, openCount, cancelCount, amendCount, rejectCount int64
	volumeBase, volumeQuote, takerBuyQuote, takerSellQuote      udecimal.Decimal
}

// mutateMarket read-modify-writes the market_stats row of the event's bucket.
func (a *Aggregator) mutateMarket(tx *sql.Tx, ev *analytics.Event, bucket int64, f func(*marketStats)) error {
	var ms marketStats
	var vb, vq, tbq, tsq string
	err := tx.QueryRow(
		`SELECT trade_count, volume_base, volume_quote, taker_buy_quote, taker_sell_quote,
		        open_count, cancel_count, amend_count, reject_count
		 FROM market_stats WHERE market_id = ? AND bucket_start = ?`,
		ev.MarketID, bucket,
	).Scan(&ms.tradeCount, &vb, &vq, &tbq, &tsq, &ms.openCount, &ms.cancelCount, &ms.amendCount, &ms.rejectCount)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	ms.volumeBase, _ = udecimal.Parse(vb)
	ms.volumeQuote, _ = udecimal.Parse(vq)
	ms.takerBuyQuote, _ = udecimal.Parse(tbq)
	ms.takerSellQuote, _ = udecimal.Parse(tsq)

	f(&ms)

	_, err = tx.Exec(
		`INSERT INTO market_stats
		 (market_id, bucket_start, trade_count, volume_base, volume_quote,
		  taker_buy_quote, taker_sell_quote, open_count, cancel_count, amend_count, reject_count)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?)
		 ON CONFLICT(market_id, bucket_start) DO UPDATE SET
		   trade_count = excluded.trade_count, volume_base = excluded.volume_base,
		   volume_quote = excluded.volume_quote, taker_buy_quote = excluded.taker_buy_quote,
		   taker_sell_quote = excluded.taker_sell_quote, open_count = excluded.open_count,
		   cancel_count = excluded.cancel_count, amend_count = excluded.amend_count,
		   reject_count = excluded.reject_count`,
		ev.MarketID, bucket, ms.tradeCount, decStr(ms.volumeBase), decStr(ms.volumeQuote),
		decStr(ms.takerBuyQuote), decStr(ms.takerSellQuote),
		ms.openCount, ms.cancelCount, ms.amendCount, ms.rejectCount,
	)
	return err
}

// markActive records one (bucket, role, user) active fact; duplicates are
// ignored so the fact table stays idempotent under replay.
func (a *Aggregator) markActive(tx *sql.Tx, ev *analytics.Event, bucket int64, role string, userID uint64) error {
	_, err := tx.Exec(
		`INSERT OR IGNORE INTO market_stats_users (market_id, bucket_start, role, user_id)
		 VALUES (?,?,?,?)`,
		ev.MarketID, bucket, role, int64(userID),
	)
	return err
}

type userStats struct {
	placed, cancels, amends, rejects                        int64
	takerFills, makerFills, selfTradeCount                  int64
	cancelVolume, takerVolume, makerVolume, selfTradeVolume udecimal.Decimal
}

// mutateUser read-modify-writes the user_stats row of (user, bucket).
func (a *Aggregator) mutateUser(tx *sql.Tx, ev *analytics.Event, bucket int64, userID uint64, f func(*userStats)) error {
	var us userStats
	var cv, tv, mv, stv string
	err := tx.QueryRow(
		`SELECT placed, cancels, cancel_volume, amends, rejects, taker_fills, maker_fills,
		        taker_volume, maker_volume, self_trade_count, self_trade_volume
		 FROM user_stats WHERE user_id = ? AND market_id = ? AND bucket_start = ?`,
		int64(userID), ev.MarketID, bucket,
	).Scan(&us.placed, &us.cancels, &cv, &us.amends, &us.rejects, &us.takerFills, &us.makerFills,
		&tv, &mv, &us.selfTradeCount, &stv)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	us.cancelVolume, _ = udecimal.Parse(cv)
	us.takerVolume, _ = udecimal.Parse(tv)
	us.makerVolume, _ = udecimal.Parse(mv)
	us.selfTradeVolume, _ = udecimal.Parse(stv)

	f(&us)

	_, err = tx.Exec(
		`INSERT INTO user_stats
		 (user_id, market_id, bucket_start, placed, cancels, cancel_volume, amends, rejects,
		  taker_fills, maker_fills, taker_volume, maker_volume, self_trade_count, self_trade_volume)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
		 ON CONFLICT(user_id, market_id, bucket_start) DO UPDATE SET
		   placed = excluded.placed, cancels = excluded.cancels,
		   cancel_volume = excluded.cancel_volume, amends = excluded.amends,
		   rejects = excluded.rejects, taker_fills = excluded.taker_fills,
		   maker_fills = excluded.maker_fills, taker_volume = excluded.taker_volume,
		   maker_volume = excluded.maker_volume, self_trade_count = excluded.self_trade_count,
		   self_trade_volume = excluded.self_trade_volume`,
		int64(userID), ev.MarketID, bucket, us.placed, us.cancels, decStr(us.cancelVolume), us.amends, us.rejects,
		us.takerFills, us.makerFills, decStr(us.takerVolume), decStr(us.makerVolume),
		us.selfTradeCount, decStr(us.selfTradeVolume),
	)
	return err
}

// ---------------------------------------------------------------------------
// Consumer offsets
// ---------------------------------------------------------------------------

func (a *Aggregator) offset(tx *sql.Tx, marketID string) (seqID uint64, hash uint64, err error) {
	var s, h int64
	err = tx.QueryRow(
		`SELECT last_seq_id, last_hash FROM consumer_offsets WHERE consumer = ? AND market_id = ?`,
		consumerName, marketID,
	).Scan(&s, &h)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	return uint64(s), uint64(h), nil
}

func (a *Aggregator) setOffset(tx *sql.Tx, marketID string, seqID, hash uint64) error {
	_, err := tx.Exec(
		`INSERT INTO consumer_offsets (consumer, market_id, last_seq_id, last_hash)
		 VALUES (?,?,?,?)
		 ON CONFLICT(consumer, market_id) DO UPDATE SET
		   last_seq_id = excluded.last_seq_id,
		   last_hash = excluded.last_hash`,
		consumerName, marketID, int64(seqID), int64(hash), // int64: sqlite3 driver rejects uint64 with high bit set
	)
	return err
}
