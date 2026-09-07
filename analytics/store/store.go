package store

import (
	"database/sql"

	"github.com/quagmt/udecimal"
)

// decStr renders a decimal for storage; the zero value is stored as "0".
func decStr(d udecimal.Decimal) string {
	if d.IsZero() {
		return "0"
	}
	return d.String()
}

// OpenDB 以与 Aggregator 相同的 schema 打开 analytics 库（单连接），
// 供只读查询方（tools 层）使用——查询侧与消费侧各自持连接，互不影响位点。
func OpenDB(path string) (*sql.DB, error) {
	return openDB(path)
}

// Reset 清空全部影子表（统计、快照、消费位点）与内存影子簿，解除 halt，
// 供断链后从事件日志全量重放重建。trace 表（analysis_run/step_run/
// answer_feedback）是一次性分析记录，不可由事件流重建，予以保留。
func (a *Aggregator) Reset() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, err := a.db.Exec(`
		DELETE FROM market_stats;
		DELETE FROM market_stats_users;
		DELETE FROM user_stats;
		DELETE FROM book_snapshots;
		DELETE FROM consumer_offsets;
	`); err != nil {
		return err
	}

	a.shadowBooks = make(map[string]*shadowBook)
	a.lastSnapshot = make(map[string]int64)
	a.halted = false
	a.haltErr = nil
	return nil
}
