package accounts

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
)

var (
	ErrInsufficientBalance = errors.New("accounts: insufficient available balance")
	ErrDuplicateOrder      = errors.New("accounts: order already frozen")
	ErrLedgerHalted        = errors.New("accounts: ledger halted, consumption stopped")
)

// consumerName identifies this service in consumer_offsets.
const consumerName = "ledger"

// Ledger is a double-entry account ledger. It consumes account-domain events
// (Event) from the event stream: the matching engine's output drives
// settlement (Confirm) and releases (Cancel). All state lives in SQLite —
// there is deliberately no in-memory per-order state, so a restart needs no
// rebuild beyond the offsets table.
//
// Consumption is fail-stop: an event gap or a broken hash chain halts the
// ledger instead of applying out-of-order/diverged events. The halt is not
// persisted; restarting the process is the operator's intervention path.
type Ledger struct {
	db      *sql.DB
	mu      sync.Mutex // serializes Publish/Freeze; single-writer discipline
	halted  atomic.Bool
	haltErr atomic.Value // stores error; written once on first halt
}

// NewLedger opens (or creates) the ledger database at path.
func NewLedger(path string) (*Ledger, error) {
	db, err := openDB(path)
	if err != nil {
		return nil, err
	}
	return &Ledger{db: db}, nil
}

// Close closes the underlying database.
func (l *Ledger) Close() error {
	return l.db.Close()
}

// Halted reports whether consumption has fail-stopped.
func (l *Ledger) Halted() bool { return l.halted.Load() }

// HaltError returns the error that halted the ledger, if any.
func (l *Ledger) HaltError() error {
	if v := l.haltErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}

// halt must not take l.mu — it is called from Apply which already holds it.
func (l *Ledger) halt(err error) {
	if l.halted.CompareAndSwap(false, true) {
		l.haltErr.Store(err)
	}
	common.Logger.Error("ledger halted", "err", err)
}

// parseMarket splits "BTC-USDT" into (base, quote).
func parseMarket(marketID string) (base, quote string) {
	parts := strings.SplitN(marketID, "-", 2)
	if len(parts) != 2 {
		return marketID, ""
	}
	return parts[0], parts[1]
}

// decStr renders a decimal for storage; the zero value is stored as "0".
func decStr(d udecimal.Decimal) string {
	if d.IsZero() {
		return "0"
	}
	return d.String()
}

// ---------------------------------------------------------------------------
// Write helpers (all inside a caller-provided transaction)
// ---------------------------------------------------------------------------

type entry struct {
	userID   uint64
	asset    string
	sub      string
	amount   udecimal.Decimal
	bizType  string
	refID    string
	marketID string
	eventSeq uint64
	price    string
	qty      string
	ts       int64
}

// addEntry appends one ledger leg and folds it into the balance projection.
// Zero-amount legs are skipped so the idempotency index stays clean.
func (l *Ledger) addEntry(tx *sql.Tx, journalID string, e entry) error {
	if e.amount.IsZero() {
		return nil
	}
	if _, err := tx.Exec(
		`INSERT INTO ledger_entries
		 (journal_id, user_id, asset, sub_account, amount, biz_type, ref_id, market_id, event_seq_id, price, qty, created_at)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		journalID, e.userID, e.asset, e.sub, decStr(e.amount), e.bizType, e.refID,
		e.marketID, e.eventSeq, e.price, e.qty, e.ts,
	); err != nil {
		return err
	}
	return l.applyBalanceDelta(tx, e.userID, e.asset, e.sub, e.amount)
}

// applyBalanceDelta read-modify-writes the balance projection inside the tx.
func (l *Ledger) applyBalanceDelta(tx *sql.Tx, userID uint64, asset, sub string, delta udecimal.Decimal) error {
	var availStr, frozenStr string
	var version int64
	err := tx.QueryRow(
		`SELECT available, frozen, version FROM account_balances WHERE user_id = ? AND asset = ?`,
		userID, asset,
	).Scan(&availStr, &frozenStr, &version)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	avail, _ := udecimal.Parse(availStr)
	frozen, _ := udecimal.Parse(frozenStr)
	if sub == SubAvailable {
		avail = avail.Add(delta)
	} else {
		frozen = frozen.Add(delta)
	}

	_, err = tx.Exec(
		`INSERT INTO account_balances (user_id, asset, available, frozen, version)
		 VALUES (?,?,?,?,1)
		 ON CONFLICT(user_id, asset) DO UPDATE SET
		   available = excluded.available,
		   frozen = excluded.frozen,
		   version = account_balances.version + 1`,
		userID, asset, decStr(avail), decStr(frozen),
	)
	return err
}

// balanceOf reads the current projection for (user, asset).
func (l *Ledger) balanceOf(tx *sql.Tx, userID uint64, asset string) (available, frozen udecimal.Decimal, err error) {
	var availStr, frozenStr string
	err = tx.QueryRow(
		`SELECT available, frozen FROM account_balances WHERE user_id = ? AND asset = ?`,
		userID, asset,
	).Scan(&availStr, &frozenStr)
	if errors.Is(err, sql.ErrNoRows) {
		return udecimal.Zero, udecimal.Zero, nil
	}
	if err != nil {
		return udecimal.Zero, udecimal.Zero, err
	}
	available, _ = udecimal.Parse(availStr)
	frozen, _ = udecimal.Parse(frozenStr)
	return available, frozen, nil
}

// frozenRemainder derives an order's remaining frozen funds per asset by
// aggregating its frozen-sub-account entries. This replaces a holds table:
// the freeze/settle/unfreeze history fully determines the remainder.
func (l *Ledger) frozenRemainder(tx *sql.Tx, orderID string) (map[string]udecimal.Decimal, error) {
	rows, err := tx.Query(
		`SELECT asset, amount FROM ledger_entries WHERE ref_id = ? AND sub_account = ?`,
		orderID, SubFrozen,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[string]udecimal.Decimal)
	for rows.Next() {
		var asset, amountStr string
		if err := rows.Scan(&asset, &amountStr); err != nil {
			return nil, err
		}
		amount, _ := udecimal.Parse(amountStr)
		out[asset] = out[asset].Add(amount)
	}
	return out, rows.Err()
}

// orderTerms returns the order's current effective (price, qty, userID) as
// recorded on its latest freeze/amend entry. found=false means the gateway
// never froze this order.
func (l *Ledger) orderTerms(tx *sql.Tx, orderID string) (price, qty udecimal.Decimal, userID uint64, found bool, err error) {
	var priceStr, qtyStr string
	err = tx.QueryRow(
		`SELECT price, qty, user_id FROM ledger_entries
		 WHERE ref_id = ? AND sub_account = ? AND biz_type IN (?, ?)
		 ORDER BY id DESC LIMIT 1`,
		orderID, SubFrozen, BizFreeze, BizAmendAdjust,
	).Scan(&priceStr, &qtyStr, &userID)
	if errors.Is(err, sql.ErrNoRows) {
		return udecimal.Zero, udecimal.Zero, 0, false, nil
	}
	if err != nil {
		return udecimal.Zero, udecimal.Zero, 0, false, err
	}
	price, _ = udecimal.Parse(priceStr)
	qty, _ = udecimal.Parse(qtyStr)
	return price, qty, userID, true, nil
}

// HasFreeze reports whether the gateway already froze funds for orderID.
// Used for pre-freeze duplicate rejection.
func (l *Ledger) HasFreeze(orderID string) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var n int
	err := l.db.QueryRow(
		`SELECT COUNT(1) FROM ledger_entries WHERE ref_id = ? AND biz_type = ?`,
		orderID, BizFreeze,
	).Scan(&n)
	return n > 0, err
}

// GetBalance returns the projected (available, frozen) balance.
func (l *Ledger) GetBalance(userID uint64, asset string) (available, frozen udecimal.Decimal, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.balanceOfTx(userID, asset)
}

func (l *Ledger) balanceOfTx(userID uint64, asset string) (udecimal.Decimal, udecimal.Decimal, error) {
	var availStr, frozenStr string
	err := l.db.QueryRow(
		`SELECT available, frozen FROM account_balances WHERE user_id = ? AND asset = ?`,
		userID, asset,
	).Scan(&availStr, &frozenStr)
	if errors.Is(err, sql.ErrNoRows) {
		return udecimal.Zero, udecimal.Zero, nil
	}
	if err != nil {
		return udecimal.Zero, udecimal.Zero, err
	}
	avail, _ := udecimal.Parse(availStr)
	frozen, _ := udecimal.Parse(frozenStr)
	return avail, frozen, nil
}

// ---------------------------------------------------------------------------
// Try: gateway-side freeze (before the command enters the engine)
// ---------------------------------------------------------------------------

// Freeze locks `amount` of `asset` for an order: available -> frozen.
// price/qty record the order terms on the frozen leg so settlement can price
// fills at order price (immediate price-improvement refund).
func (l *Ledger) Freeze(userID uint64, marketID, orderID, asset string, amount, price, qty udecimal.Decimal, ts int64) error {
	if amount.IsZero() {
		return errors.New("accounts: freeze amount must be positive")
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	tx, err := l.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	available, _, err := l.balanceOf(tx, userID, asset)
	if err != nil {
		return err
	}
	if available.LessThan(amount) {
		return ErrInsufficientBalance
	}

	journal := "freeze:" + orderID
	if err := l.addEntry(tx, journal, entry{
		userID: userID, asset: asset, sub: SubAvailable, amount: udecimal.Zero.Sub(amount),
		bizType: BizFreeze, refID: orderID, marketID: marketID, ts: ts,
	}); err != nil {
		return err
	}
	if err := l.addEntry(tx, journal, entry{
		userID: userID, asset: asset, sub: SubFrozen, amount: amount,
		bizType: BizFreeze, refID: orderID, marketID: marketID, ts: ts,
		price: decStr(price), qty: decStr(qty),
	}); err != nil {
		return err
	}

	return tx.Commit()
}

// SystemUserID is the faucet account: the source of all deposited funds.
// It is allowed to go negative and is exempt from the solvency check.
const SystemUserID = 0

// Deposit mints funds from the system faucet to a user (lab bootstrap path;
// a production system would source this from a hot-wallet account instead).
func (l *Ledger) Deposit(userID uint64, asset string, amount udecimal.Decimal, ts int64) error {
	if amount.IsZero() {
		return errors.New("accounts: deposit amount must be positive")
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	tx, err := l.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	journal := fmt.Sprintf("deposit:%d:%s:%d", userID, asset, ts)
	if err := l.addEntry(tx, journal, entry{
		userID: SystemUserID, asset: asset, sub: SubAvailable, amount: udecimal.Zero.Sub(amount),
		bizType: "deposit", refID: journal, marketID: "", ts: ts,
	}); err != nil {
		return err
	}
	if err := l.addEntry(tx, journal, entry{
		userID: userID, asset: asset, sub: SubAvailable, amount: amount,
		bizType: "deposit", refID: journal, marketID: "", ts: ts,
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// ---------------------------------------------------------------------------
// Confirm / Cancel: event-stream consumption
// ---------------------------------------------------------------------------

// Run consumes the account event stream until Close, draining any batches
// already in flight before returning.
func (l *Ledger) Run(stream *Stream) {
	for {
		select {
		case evs := <-stream.C():
			l.Apply(evs)
		case <-stream.Done():
			// 排尽已投递的尾部批次再退出
			for {
				select {
				case evs := <-stream.C():
					l.Apply(evs)
				default:
					return
				}
			}
		}
	}
}

// Apply consumes a batch of account events synchronously.
// Replay duplicates are skipped via consumer_offsets; gaps and
// hash-chain breaks halt the ledger (fail-stop).
func (l *Ledger) Apply(evs []Event) {
	if len(evs) == 0 {
		return
	}
	if l.halted.Load() {
		common.Logger.Error("ledger halted, dropping events", "count", len(evs))
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	tx, err := l.db.Begin()
	if err != nil {
		l.halt(err)
		return
	}

	for i := range evs {
		ev := &evs[i]
		if err := l.consume(tx, ev); err != nil {
			tx.Rollback()
			l.halt(fmt.Errorf("consume %s seq %d: %w", ev.MarketID, ev.SeqID, err))
			return
		}
	}

	if err := tx.Commit(); err != nil {
		l.halt(err)
	}
}

// consume applies one event with idempotency, ordering, and chain checks.
func (l *Ledger) consume(tx *sql.Tx, ev *Event) error {
	lastSeq, lastHash, err := l.offset(tx, ev.MarketID)
	if err != nil {
		return err
	}

	// Replay duplicate: already applied — skip.
	if ev.SeqID <= lastSeq {
		return nil
	}
	// Gap: lastSeq==0 means this consumer has never seen the market (fresh
	// ledger joining mid-stream is allowed); afterwards seq must be +1.
	if lastSeq != 0 && ev.SeqID != lastSeq+1 {
		return fmt.Errorf("event gap: expected seq %d, got %d", lastSeq+1, ev.SeqID)
	}
	// Hash chain: the event must continue the chain we last stored.
	if lastHash != 0 && ev.PrevHash != lastHash {
		return fmt.Errorf("hash chain broken at seq %d", ev.SeqID)
	}

	switch ev.Kind {
	case KindOrderOpen:
		// Freeze happened at the gateway (Try); nothing to do on open.
	case KindTrade:
		if err := l.settleMatch(tx, ev); err != nil {
			return err
		}
	case KindOrderCancel:
		if err := l.unfreezeRemaining(tx, ev.OrderID, ev); err != nil {
			return err
		}
	case KindOrderAmend:
		if err := l.amendAdjust(tx, ev); err != nil {
			return err
		}
	case KindOrderReject:
		// Only place-path rejects carry order terms (Side != 0). Amend/cancel
		// rejects and duplicate-ID rejects have Side == 0 and must not touch
		// the freeze of a possibly-live order.
		// Known limitation: place rejects generated without terms (e.g. market
		// suspended/halted) leak their freeze until reconciliation flags it.
		if ev.Side != 0 {
			if err := l.unfreezeRemaining(tx, ev.OrderID, ev); err != nil {
				return err
			}
		}
	}

	return l.setOffset(tx, ev.MarketID, ev.SeqID, ev.Hash)
}

// settleMatch settles one fill for both sides (Confirm).
func (l *Ledger) settleMatch(tx *sql.Tx, ev *Event) error {
	base, quote := parseMarket(ev.MarketID)
	journal := fmt.Sprintf("settle:%s:%d", ev.MarketID, ev.SeqID)

	makerSide := common.Sell
	if ev.Side == common.Sell {
		makerSide = common.Buy
	}

	if err := l.settleSide(tx, journal, ev.OrderID, ev.UserID, ev.Side, base, quote, ev, ev.SeqID); err != nil {
		return err
	}
	return l.settleSide(tx, journal, ev.MakerOrderID, ev.MakerUserID, makerSide, base, quote, ev, ev.SeqID)
}

// settleSide settles one participant of a fill:
//   - buy:  frozen quote released at ORDER price, trade amount moves to the
//     maker, price improvement refunded to available immediately; base received
//   - sell: frozen base released, quote received at trade price
func (l *Ledger) settleSide(tx *sql.Tx, journal, orderID string, userID uint64, side common.Side, base, quote string, ev *Event, eventSeq uint64) error {
	orderPrice, _, _, found, err := l.orderTerms(tx, orderID)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("settle without freeze for order %s", orderID)
	}

	tradePrice, tradeSize := ev.Price, ev.Size
	ts := ev.Timestamp

	if side == common.Buy {
		// Limit-priced orders release at order price; market-by-quote orders
		// carry no order price and release at trade price (budget semantics).
		releasePrice := tradePrice
		if !orderPrice.IsZero() {
			releasePrice = orderPrice
		}
		if err := l.addEntry(tx, journal, entry{
			userID: userID, asset: quote, sub: SubFrozen, amount: udecimal.Zero.Sub(releasePrice.Mul(tradeSize)),
			bizType: BizTradeSettle, refID: orderID, marketID: ev.MarketID, eventSeq: eventSeq,
			price: decStr(tradePrice), qty: decStr(tradeSize), ts: ts,
		}); err != nil {
			return err
		}
		// Immediate price-improvement refund back to available.
		if releasePrice.GreaterThan(tradePrice) {
			if err := l.addEntry(tx, journal, entry{
				userID: userID, asset: quote, sub: SubAvailable, amount: releasePrice.Sub(tradePrice).Mul(tradeSize),
				bizType: BizTradeSettle, refID: orderID, marketID: ev.MarketID, eventSeq: eventSeq,
				price: decStr(tradePrice), qty: decStr(tradeSize), ts: ts,
			}); err != nil {
				return err
			}
		}
		return l.addEntry(tx, journal, entry{
			userID: userID, asset: base, sub: SubAvailable, amount: tradeSize,
			bizType: BizTradeSettle, refID: orderID, marketID: ev.MarketID, eventSeq: eventSeq,
			price: decStr(tradePrice), qty: decStr(tradeSize), ts: ts,
		})
	}

	// sell side
	if err := l.addEntry(tx, journal, entry{
		userID: userID, asset: base, sub: SubFrozen, amount: udecimal.Zero.Sub(tradeSize),
		bizType: BizTradeSettle, refID: orderID, marketID: ev.MarketID, eventSeq: eventSeq,
		price: decStr(tradePrice), qty: decStr(tradeSize), ts: ts,
	}); err != nil {
		return err
	}
	return l.addEntry(tx, journal, entry{
		userID: userID, asset: quote, sub: SubAvailable, amount: tradePrice.Mul(tradeSize),
		bizType: BizTradeSettle, refID: orderID, marketID: ev.MarketID, eventSeq: eventSeq,
		price: decStr(tradePrice), qty: decStr(tradeSize), ts: ts,
	})
}

// unfreezeRemaining releases whatever frozen funds remain for an order
// (Cancel). The remainder is derived from the entry history, so cancel-after-
// partial-fills and taker-remainder rejects both land on the exact amount.
func (l *Ledger) unfreezeRemaining(tx *sql.Tx, orderID string, ev *Event) error {
	remainders, err := l.frozenRemainder(tx, orderID)
	if err != nil {
		return err
	}
	_, _, userID, found, err := l.orderTerms(tx, orderID)
	if err != nil {
		return err
	}
	if !found {
		return nil // never frozen via the gateway — nothing to release
	}

	journal := fmt.Sprintf("unfreeze:%s:%d", ev.MarketID, ev.SeqID)
	for asset, rem := range remainders {
		if rem.IsZero() {
			continue
		}
		if err := l.addEntry(tx, journal, entry{
			userID: userID, asset: asset, sub: SubFrozen, amount: udecimal.Zero.Sub(rem),
			bizType: BizUnfreeze, refID: orderID, marketID: ev.MarketID, eventSeq: ev.SeqID, ts: ev.Timestamp,
		}); err != nil {
			return err
		}
		if err := l.addEntry(tx, journal, entry{
			userID: userID, asset: asset, sub: SubAvailable, amount: rem,
			bizType: BizUnfreeze, refID: orderID, marketID: ev.MarketID, eventSeq: ev.SeqID, ts: ev.Timestamp,
		}); err != nil {
			return err
		}
	}
	return nil
}

// amendAdjust re-targets the frozen amount after an amend: the event carries
// the new price and the new REMAINING size, so the frozen target is
// price*size (buy, quote) or size (sell, base); the delta against the derived
// remainder is frozen or released.
func (l *Ledger) amendAdjust(tx *sql.Tx, ev *Event) error {
	_, quote := parseMarket(ev.MarketID)
	base, _ := parseMarket(ev.MarketID)

	var asset string
	var target udecimal.Decimal
	if ev.Side == common.Buy {
		asset = quote
		target = ev.Price.Mul(ev.Size)
	} else {
		asset = base
		target = ev.Size
	}

	remainders, err := l.frozenRemainder(tx, ev.OrderID)
	if err != nil {
		return err
	}
	_, _, userID, found, err := l.orderTerms(tx, ev.OrderID)
	if err != nil {
		return err
	}
	if !found {
		return nil // not frozen via gateway
	}

	current := remainders[asset]
	delta := target.Sub(current)
	if delta.IsZero() {
		return nil
	}

	journal := fmt.Sprintf("amend:%s:%d", ev.MarketID, ev.SeqID)
	if delta.GreaterThan(udecimal.Zero) {
		available, _, err := l.balanceOf(tx, userID, asset)
		if err != nil {
			return err
		}
		if available.LessThan(delta) {
			return ErrInsufficientBalance
		}
		if err := l.addEntry(tx, journal, entry{
			userID: userID, asset: asset, sub: SubAvailable, amount: udecimal.Zero.Sub(delta),
			bizType: BizAmendAdjust, refID: ev.OrderID, marketID: ev.MarketID, eventSeq: ev.SeqID, ts: ev.Timestamp,
		}); err != nil {
			return err
		}
		return l.addEntry(tx, journal, entry{
			userID: userID, asset: asset, sub: SubFrozen, amount: delta,
			bizType: BizAmendAdjust, refID: ev.OrderID, marketID: ev.MarketID, eventSeq: ev.SeqID,
			price: decStr(ev.Price), qty: decStr(ev.Size), ts: ev.Timestamp,
		})
	}

	release := udecimal.Zero.Sub(delta)
	if err := l.addEntry(tx, journal, entry{
		userID: userID, asset: asset, sub: SubFrozen, amount: delta, // delta is negative
		bizType: BizAmendAdjust, refID: ev.OrderID, marketID: ev.MarketID, eventSeq: ev.SeqID,
		price: decStr(ev.Price), qty: decStr(ev.Size), ts: ev.Timestamp,
	}); err != nil {
		return err
	}
	return l.addEntry(tx, journal, entry{
		userID: userID, asset: asset, sub: SubAvailable, amount: release,
		bizType: BizAmendAdjust, refID: ev.OrderID, marketID: ev.MarketID, eventSeq: ev.SeqID, ts: ev.Timestamp,
	})
}

// ---------------------------------------------------------------------------
// Consumer offsets
// ---------------------------------------------------------------------------

func (l *Ledger) offset(tx *sql.Tx, marketID string) (seqID uint64, hash uint64, err error) {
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

func (l *Ledger) setOffset(tx *sql.Tx, marketID string, seqID, hash uint64) error {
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
