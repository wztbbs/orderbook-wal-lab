// Package store 是 analytics 的持久层：把订单簿事件投影成影子统计表，
// 全部落在一个独立的 SQLite 库（生产 data/analytics.db）中，单连接。
//
// 表分两类：
//   - 影子表（可由事件流全量重建）：market_stats / market_stats_users /
//     user_stats / book_snapshots / consumer_offsets；断链后 Reset 清表重放。
//   - trace 表（一次性的分析记录，不可重建，Reset 保留）：
//     analysis_run / step_run / answer_feedback。
//
// 十进制金额/价格/数量一律以 udecimal 字符串存 TEXT 列，加减在 Go 侧用
// udecimal 完成后 read-modify-write 回写（单连接无并发读写）。
package store

import (
	"database/sql"

	_ "github.com/mattn/go-sqlite3"
)

// 影子表与 trace 表的 schema。活跃用户数不冗余存储：market_stats_users 一行
// 代表 (市场, 桶, 角色, 用户) 的活跃事实，COUNT(DISTINCT user_id) 现算。
const analyticsSchema = `
-- 市场级分钟桶统计。十进制列存 udecimal 字符串。
CREATE TABLE IF NOT EXISTS market_stats (
    market_id        TEXT NOT NULL,
    bucket_start     INTEGER NOT NULL,  -- Unix 秒，截断到分钟
    trade_count      INTEGER NOT NULL DEFAULT 0,
    volume_base      TEXT NOT NULL DEFAULT '0',
    volume_quote     TEXT NOT NULL DEFAULT '0',
    taker_buy_quote  TEXT NOT NULL DEFAULT '0',
    taker_sell_quote TEXT NOT NULL DEFAULT '0',
    open_count       INTEGER NOT NULL DEFAULT 0,
    cancel_count     INTEGER NOT NULL DEFAULT 0,
    amend_count      INTEGER NOT NULL DEFAULT 0,
    reject_count     INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (market_id, bucket_start)
);

-- 活跃事实：(桶, 角色, 用户) 出现过即插一行，INSERT OR IGNORE 去重。
CREATE TABLE IF NOT EXISTS market_stats_users (
    market_id    TEXT NOT NULL,
    bucket_start INTEGER NOT NULL,
    role         TEXT NOT NULL,  -- 'taker' | 'maker' | 'placer'
    user_id      INTEGER NOT NULL,
    PRIMARY KEY (market_id, bucket_start, role, user_id)
);

-- 用户级分钟桶统计。
CREATE TABLE IF NOT EXISTS user_stats (
    user_id           INTEGER NOT NULL,
    market_id         TEXT NOT NULL,
    bucket_start      INTEGER NOT NULL,
    placed            INTEGER NOT NULL DEFAULT 0,
    cancels           INTEGER NOT NULL DEFAULT 0,
    cancel_volume     TEXT NOT NULL DEFAULT '0',  -- 撤单量（base，撤单时的剩余量）
    amends            INTEGER NOT NULL DEFAULT 0,
    rejects           INTEGER NOT NULL DEFAULT 0,
    taker_fills       INTEGER NOT NULL DEFAULT 0,
    maker_fills       INTEGER NOT NULL DEFAULT 0,
    taker_volume      TEXT NOT NULL DEFAULT '0',  -- taker 成交量（base）
    maker_volume      TEXT NOT NULL DEFAULT '0',  -- maker 成交量（base）
    self_trade_count  INTEGER NOT NULL DEFAULT 0,
    self_trade_volume TEXT NOT NULL DEFAULT '0',  -- 自成交量（base）
    PRIMARY KEY (user_id, market_id, bucket_start)
);

-- 影子订单簿采样快照（按事件时间节流，默认每市场每秒至多一行）。
CREATE TABLE IF NOT EXISTS book_snapshots (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    market_id         TEXT NOT NULL,
    ts                INTEGER NOT NULL,  -- 事件时间，UnixNano
    best_bid          TEXT NOT NULL,
    best_ask          TEXT NOT NULL,
    spread_bps        TEXT NOT NULL,
    bid_depth_10bps   TEXT NOT NULL,     -- mid 价 -10bps 带内买单量（base）
    ask_depth_10bps   TEXT NOT NULL,
    bid_depth_100bps  TEXT NOT NULL,
    ask_depth_100bps  TEXT NOT NULL
);

-- 事件流消费位点（consumer='analytics'，与 ledger 的库物理隔离）。
CREATE TABLE IF NOT EXISTS consumer_offsets (
    consumer    TEXT NOT NULL,
    market_id   TEXT NOT NULL,
    last_seq_id INTEGER NOT NULL DEFAULT 0,
    last_hash   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (consumer, market_id)
);

-- 以下为分析 agent 的 trace 表（后续阶段使用），Reset 不清理。
CREATE TABLE IF NOT EXISTS analysis_run (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    question   TEXT NOT NULL,
    plan_json  TEXT NOT NULL DEFAULT '',
    conclusion TEXT NOT NULL DEFAULT '',
    status     TEXT NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS step_run (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id      INTEGER NOT NULL,
    step_id     TEXT NOT NULL,
    tool        TEXT NOT NULL,
    params_json TEXT NOT NULL DEFAULT '',
    output_json TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL,
    created_at  INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS answer_feedback (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id     INTEGER NOT NULL,
    score      INTEGER NOT NULL,  -- 1 | -1
    reason     TEXT NOT NULL DEFAULT '',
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
	if _, err := db.Exec(analyticsSchema); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
