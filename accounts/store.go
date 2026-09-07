// Package accounts implements the account/ledger side of the exchange:
// a double-entry ledger fed by the matching engine's event stream.
//
// Architecture (TCC over an ordered event stream):
//
//	Try:     Gateway.Freeze at order-placement time (before the command
//	         enters the engine) moves funds available -> frozen.
//	Confirm: Match events settle fills — the buyer's frozen funds are
//	         released at ORDER price, the trade amount moves to the maker,
//	         any price improvement is refunded immediately.
//	Cancel:  Cancel/Reject events release the remaining frozen funds of
//	         an order (derived by aggregating its ledger entries).
//
// Invariants enforced by Reconcile:
//   - every journal sums to zero per asset (money is never created/destroyed)
//   - account_balances == SUM(ledger_entries) per (user, asset, sub-account)
//   - no negative balances
//
// The truth is always ledger_entries; account_balances is a projection.
package accounts

import (
	"database/sql"

	_ "github.com/mattn/go-sqlite3"
)

// Sub-accounts: freezing is a transfer between sub-accounts of the same
// (user, asset), so every movement is a balanced double-entry.
const (
	SubAvailable = "available"
	SubFrozen    = "frozen"
)

// Business types recorded on entries.
const (
	BizFreeze      = "freeze"       // Try: available -> frozen at order placement
	BizUnfreeze    = "unfreeze"     // Cancel: frozen -> available at cancel/reject
	BizTradeSettle = "trade_settle" // Confirm: fill settlement
	BizAmendAdjust = "amend_adjust" // freeze adjustment after an amend
)

const ledgerSchema = `
CREATE TABLE IF NOT EXISTS ledger_entries (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    journal_id    TEXT NOT NULL,     -- groups all entries of one business action
    user_id       INTEGER NOT NULL,
    asset         TEXT NOT NULL,
    sub_account   TEXT NOT NULL,     -- 'available' | 'frozen'
    amount        TEXT NOT NULL,     -- signed decimal string
    biz_type      TEXT NOT NULL,     -- freeze | unfreeze | trade_settle | amend_adjust
    ref_id        TEXT NOT NULL,     -- order_id (freeze/unfreeze/amend) or trade ref (settle)
    market_id     TEXT NOT NULL,
    event_seq_id  INTEGER NOT NULL DEFAULT 0,  -- 0 for gateway-side freezes
    price         TEXT NOT NULL DEFAULT '',    -- order price (freeze) / fill price (settle)
    qty           TEXT NOT NULL DEFAULT '',    -- order size (freeze) / fill size (settle)
    created_at    INTEGER NOT NULL
);
-- Idempotency backstop for event-driven entries: one leg per
-- (event, user, asset, sub-account, biz). Gateway-side entries
-- (event_seq_id = 0) are excluded — their dedup is order_id-based.
CREATE UNIQUE INDEX IF NOT EXISTS idx_entries_idem
    ON ledger_entries(market_id, event_seq_id, user_id, asset, sub_account, biz_type)
    WHERE event_seq_id > 0;
-- Per-order frozen remainder is derived by aggregating entries on ref_id.
CREATE INDEX IF NOT EXISTS idx_entries_ref ON ledger_entries(ref_id, sub_account);
CREATE INDEX IF NOT EXISTS idx_entries_journal ON ledger_entries(journal_id);

-- Balance projection. NOT the source of truth: rebuildable from ledger_entries.
CREATE TABLE IF NOT EXISTS account_balances (
    user_id   INTEGER NOT NULL,
    asset     TEXT NOT NULL,
    available TEXT NOT NULL DEFAULT '0',
    frozen    TEXT NOT NULL DEFAULT '0',
    version   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id, asset)
);

-- Event-stream consumption checkpoint per (consumer, market): idempotent
-- dedup, gap detection (fail-stop), and hash-chain anchoring.
CREATE TABLE IF NOT EXISTS consumer_offsets (
    consumer    TEXT NOT NULL,
    market_id   TEXT NOT NULL,
    last_seq_id INTEGER NOT NULL DEFAULT 0,
    last_hash   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (consumer, market_id)
);

-- Reconciliation output.
CREATE TABLE IF NOT EXISTS recon_reports (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    scope      TEXT NOT NULL,
    expected   TEXT NOT NULL,
    actual     TEXT NOT NULL,
    diff       TEXT NOT NULL,
    status     TEXT NOT NULL,   -- BALANCED | MISMATCH
    detail     TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL
);
`

func openDB(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		return nil, err
	}
	// SQLite allows only one writer; a single connection avoids SQLITE_BUSY.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(ledgerSchema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
