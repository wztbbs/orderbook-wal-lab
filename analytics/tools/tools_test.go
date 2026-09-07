package tools

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"orderbook-wal-lab/analytics/store"
)

// 测试库与 accounts/store 测试同惯例：落在工程根 data/ 下，用例前整文件
// 删除，跑完保留供 sqlite3 人工检查。
const testToolsDB = "../../data/analytics_tools_test.db"

// base 是分钟对齐的基准时间（Unix 秒）。测试窗口：
// W2（上期）= [base, base+3600)，W1（本期）= [base+3600, base+7200)，
// baseline 当前窗 = [base+7200, base+10800)。
const base = int64(1_700_000_040)

func sec(offset int64) string { return fmt.Sprintf("%d", base+offset) }

// newTestDB 打开灌好种子数据的测试库。种子覆盖：正常环比、除零（空市场）、
// 基线非零桶不足、std 为 0、快照序列与无快照。
func newTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dir := filepath.Dir(testToolsDB)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, p := range []string{testToolsDB, testToolsDB + "-journal", testToolsDB + "-wal", testToolsDB + "-shm"} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			require.NoError(t, err)
		}
	}
	db, err := store.OpenDB(testToolsDB)
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	seed(t, db)
	return db
}

func seed(t *testing.T, db *sql.DB) {
	t.Helper()
	exec := func(q string, args ...any) {
		t.Helper()
		_, err := db.Exec(q, args...)
		require.NoError(t, err)
	}

	// market_stats：上期货 1000/5 笔/10 挂/3 撤，本期货 1500/10 笔/20 挂/6 撤
	exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
	      VALUES ('BTC-USDT', ?, 5, '1000', 10, 3)`, base)
	exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
	      VALUES ('BTC-USDT', ?, 10, '1500', 20, 6)`, base+3600)

	// 活跃事实：上期 2 人，本期 5 人
	exec(`INSERT INTO market_stats_users (market_id, bucket_start, role, user_id) VALUES
	      ('BTC-USDT', ?, 'taker', 1), ('BTC-USDT', ?, 'maker', 2)`, base, base)
	exec(`INSERT INTO market_stats_users (market_id, bucket_start, role, user_id) VALUES
	      ('BTC-USDT', ?, 'taker', 1), ('BTC-USDT', ?, 'maker', 2), ('BTC-USDT', ?, 'placer', 3),
	      ('BTC-USDT', ?, 'placer', 4), ('BTC-USDT', ?, 'placer', 5)`,
		base+3600, base+3600, base+3600, base+3600, base+3600)

	// user_stats：
	// - user1：基线桶 cancels 2/6，当前桶 10（mean=4, std=2, z=3）
	// - user1 本期画像：placed=8 cancels=6 taker_fills=6 maker_fills=2 self=2
	// - user2/3：top 下钻用；user5：cancels 恒 4（std=0）
	us := `INSERT INTO user_stats (user_id, market_id, bucket_start, placed, cancels, cancel_volume,
	       amends, rejects, taker_fills, maker_fills, taker_volume, maker_volume, self_trade_count, self_trade_volume)
	       VALUES (?, 'BTC-USDT', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	exec(us, 1, base, 0, 2, "0", 0, 0, 0, 0, "0", "0", 0, "0")
	exec(us, 1, base+3600, 8, 6, "5", 1, 0, 6, 2, "30", "10", 2, "4")
	exec(us, 1, base+7200, 0, 10, "0", 0, 0, 0, 0, "0", "0", 0, "0")
	exec(us, 2, base+3600, 0, 4, "12", 0, 0, 0, 0, "50", "20", 0, "0")
	exec(us, 3, base+3600, 0, 1, "2", 0, 0, 0, 0, "10", "5", 0, "0")
	exec(us, 5, base, 0, 4, "0", 0, 0, 0, 0, "0", "0", 0, "0")
	exec(us, 5, base+3600, 0, 4, "0", 0, 0, 0, 0, "0", "0", 0, "0")
	exec(us, 5, base+7200, 0, 4, "0", 0, 0, 0, 0, "0", "0", 0, "0")

	// book_snapshots：3 个样本，spread 恶化（10→30）、bid 深度恶化（100→80）、
	// ask 深度基本持平（100→104，+4% < 5% 阈）
	ts0 := (base + 3600) * 1_000_000_000
	snaps := [][3]string{
		{"10", "100", "100"},
		{"20", "90", "102"},
		{"30", "80", "104"},
	}
	for i, s := range snaps {
		exec(`INSERT INTO book_snapshots (market_id, ts, best_bid, best_ask, spread_bps,
		      bid_depth_10bps, ask_depth_10bps, bid_depth_100bps, ask_depth_100bps)
		      VALUES ('BTC-USDT', ?, '99', '101', ?, ?, ?, '0', '0')`,
			ts0+int64(i)*1_000_000_000, s[0], s[1], s[2])
	}
}

func exec1(t *testing.T, db *sql.DB, tool string, args map[string]string) map[string]string {
	t.Helper()
	c := NewCatalog(db)
	def, ok := c.Get(tool)
	require.True(t, ok, "tool %s not registered", tool)
	out, err := def.Exec(context.Background(), args)
	require.NoError(t, err)
	return out
}

// TestConfirmMetricChange：正常环比 + 除零 + 未知指标。
func TestConfirmMetricChange(t *testing.T) {
	db := newTestDB(t)
	args := func(metric string) map[string]string {
		return map[string]string{
			"market": "BTC-USDT", "metric": metric,
			"t1_start": sec(3600), "t1_end": sec(7200),
			"t2_start": sec(0), "t2_end": sec(3600),
		}
	}

	out := exec1(t, db, "confirm_metric_change", args("volume"))
	assert.Equal(t, "1500", out["volume_v1"])
	assert.Equal(t, "1000", out["volume_v2"])
	assert.Equal(t, "500", out["volume_delta"])
	assert.Equal(t, "50", out["volume_pct_change"])

	out = exec1(t, db, "confirm_metric_change", args("trades"))
	assert.Equal(t, "10", out["trades_v1"])
	assert.Equal(t, "5", out["trades_v2"])
	assert.Equal(t, "100", out["trades_pct_change"])

	out = exec1(t, db, "confirm_metric_change", args("active_users"))
	assert.Equal(t, "5", out["active_users_v1"])
	assert.Equal(t, "2", out["active_users_v2"])
	assert.Equal(t, "150", out["active_users_pct_change"])

	out = exec1(t, db, "confirm_metric_change", args("cancels"))
	assert.Equal(t, "6", out["cancels_v1"])
	assert.Equal(t, "100", out["cancels_pct_change"])

	// 除零：空市场两期皆 0 → pct 空串 + delta_only
	empty := args("volume")
	empty["market"] = "ETH-USDT"
	out = exec1(t, db, "confirm_metric_change", empty)
	assert.Equal(t, "0", out["volume_v1"])
	assert.Equal(t, "0", out["volume_v2"])
	assert.Equal(t, "0", out["volume_delta"])
	assert.Equal(t, "", out["volume_pct_change"])
	assert.Equal(t, "true", out["volume_delta_only"])

	// 未知指标报错（给 agent repair 回环吃）
	c := NewCatalog(db)
	def, _ := c.Get("confirm_metric_change")
	bad := args("turnover")
	_, err := def.Exec(context.Background(), bad)
	assert.ErrorContains(t, err, "unknown metric")

	// 坏窗口（end <= start）报错
	badWin := args("volume")
	badWin["t1_end"] = sec(3600)
	_, err = def.Exec(context.Background(), badWin)
	assert.ErrorContains(t, err, "end > start")
}

// TestFactorDecompose：成交额环比的因子分解，含派生因子除零。
func TestFactorDecompose(t *testing.T) {
	db := newTestDB(t)
	args := map[string]string{
		"market":   "BTC-USDT",
		"t1_start": sec(3600), "t1_end": sec(7200),
		"t2_start": sec(0), "t2_end": sec(3600),
	}

	out := exec1(t, db, "factor_decompose", args)
	assert.Equal(t, "1500", out["volume_v1"])
	assert.Equal(t, "50", out["volume_pct_change"])
	assert.Equal(t, "10", out["trades_v1"])
	assert.Equal(t, "100", out["trades_pct_change"])
	assert.Equal(t, "5", out["active_users_v1"])
	assert.Equal(t, "150", out["active_users_pct_change"])
	assert.Equal(t, "20", out["opens_v1"])
	assert.Equal(t, "6", out["cancels_v1"])
	// trades_per_user: 10/5=2 vs 5/2=2.5 → delta -0.5, pct -20
	assert.Equal(t, "2", out["trades_per_user_v1"])
	assert.Equal(t, "2.5", out["trades_per_user_v2"])
	assert.Equal(t, "-0.5", out["trades_per_user_delta"])
	assert.Equal(t, "-20", out["trades_per_user_pct_change"])
	// avg_trade_size: 1500/10=150 vs 1000/5=200 → delta -50, pct -25
	assert.Equal(t, "150", out["avg_trade_size_v1"])
	assert.Equal(t, "200", out["avg_trade_size_v2"])
	assert.Equal(t, "-25", out["avg_trade_size_pct_change"])

	// 空市场：派生因子分母为 0 → unavailable
	args["market"] = "ETH-USDT"
	out = exec1(t, db, "factor_decompose", args)
	assert.Equal(t, "0", out["volume_v1"])
	assert.Equal(t, "true", out["volume_delta_only"])
	assert.Equal(t, "true", out["trades_per_user_unavailable"])
	assert.Equal(t, "true", out["avg_trade_size_unavailable"])
	assert.Equal(t, "", out["trades_per_user_v1"])
}

// TestTopDrilldown：三种指标排序、n 截断与上限、空市场。
func TestTopDrilldown(t *testing.T) {
	db := newTestDB(t)
	args := func(metric, n string) map[string]string {
		return map[string]string{
			"market": "BTC-USDT", "metric": metric, "n": n,
			"t_start": sec(3600), "t_end": sec(7200),
		}
	}

	// cancels：user1(6) > user2(4) = user5(4)（并列 user_id 升序）> user3(1)
	out := exec1(t, db, "top_drilldown", args("cancels", "10"))
	assert.Equal(t, "4", out["count"])
	assert.Equal(t,
		`[{"user_id":1,"value":"6"},{"user_id":2,"value":"4"},{"user_id":5,"value":"4"},{"user_id":3,"value":"1"}]`,
		out["users"])

	// volume = taker + maker：user2(70) > user1(40) > user3(15)
	out = exec1(t, db, "top_drilldown", args("volume", "3"))
	assert.Equal(t,
		`[{"user_id":2,"value":"70"},{"user_id":1,"value":"40"},{"user_id":3,"value":"15"}]`,
		out["users"])

	// cancel_volume：user2(12) > user1(5) > user3(2)
	out = exec1(t, db, "top_drilldown", args("cancel_volume", "3"))
	assert.Equal(t,
		`[{"user_id":2,"value":"12"},{"user_id":1,"value":"5"},{"user_id":3,"value":"2"}]`,
		out["users"])

	// n 截断
	out = exec1(t, db, "top_drilldown", args("cancels", "1"))
	assert.Equal(t, "1", out["count"])
	assert.Equal(t, `[{"user_id":1,"value":"6"}]`, out["users"])

	// 空市场：空数组而非错误
	e := args("cancels", "10")
	e["market"] = "ETH-USDT"
	out = exec1(t, db, "top_drilldown", e)
	assert.Equal(t, "0", out["count"])
	assert.Equal(t, "[]", out["users"])

	c := NewCatalog(db)
	def, _ := c.Get("top_drilldown")
	_, err := def.Exec(context.Background(), args("cancels", "51"))
	assert.ErrorContains(t, err, "n must be in (0, 50]")
	_, err = def.Exec(context.Background(), args("cancels", "0"))
	assert.ErrorContains(t, err, "n must be in (0, 50]")
	_, err = def.Exec(context.Background(), args("pnl", "10"))
	assert.ErrorContains(t, err, "unknown metric")
}

// TestUserBehaviorProfile：画像比率 + 分母为零的不可用标记。
func TestUserBehaviorProfile(t *testing.T) {
	db := newTestDB(t)
	args := func(user string) map[string]string {
		return map[string]string{
			"user_id": user, "market": "BTC-USDT",
			"t_start": sec(3600), "t_end": sec(7200),
		}
	}

	out := exec1(t, db, "user_behavior_profile", args("1"))
	assert.Equal(t, "8", out["placed"])
	assert.Equal(t, "6", out["cancels"])
	assert.Equal(t, "0.75", out["cancel_rate"])      // 6/8
	assert.Equal(t, "0.25", out["self_trade_ratio"]) // 2/(6+2)
	assert.Equal(t, "8", out["orders_per_hour"])     // 窗口恰 1 小时
	assert.Equal(t, "1", out["window_hours"])
	assert.Equal(t, "2", out["self_trade_count"])
	assert.Equal(t, "6", out["taker_fills"])
	assert.Equal(t, "2", out["maker_fills"])

	// 无数据用户：分母为 0 → 比率空串 + unavailable，频率为 0
	out = exec1(t, db, "user_behavior_profile", args("9"))
	assert.Equal(t, "", out["cancel_rate"])
	assert.Equal(t, "true", out["cancel_rate_unavailable"])
	assert.Equal(t, "", out["self_trade_ratio"])
	assert.Equal(t, "true", out["self_trade_ratio_unavailable"])
	assert.Equal(t, "0", out["orders_per_hour"])
	assert.Equal(t, "1", out["window_hours"])
}

// TestCompareBaseline：z-score 正常、基线非零桶不足、std 为 0。
func TestCompareBaseline(t *testing.T) {
	db := newTestDB(t)
	args := func(user, metric, buckets string) map[string]string {
		return map[string]string{
			"user_id": user, "market": "BTC-USDT", "metric": metric,
			"t_start": sec(7200), "t_end": sec(10800),
			"baseline_buckets": buckets,
		}
	}

	// user1 cancels：基线 6、2 → mean 4，std 2，current 10 → z=3
	out := exec1(t, db, "compare_baseline", args("1", "cancels", "2"))
	assert.Equal(t, "10", out["current"])
	assert.Equal(t, "4", out["baseline_mean"])
	assert.Equal(t, "2", out["baseline_std"])
	assert.Equal(t, "3", out["z_score"])
	assert.Equal(t, "2", out["non_zero_buckets"])

	// user3：基线只有一个非零桶（1, 0）→ 样本不足
	out = exec1(t, db, "compare_baseline", args("3", "cancels", "2"))
	assert.Equal(t, "0", out["current"])
	assert.Equal(t, "0.5", out["baseline_mean"])
	assert.Equal(t, "1", out["non_zero_buckets"])
	assert.Equal(t, "", out["z_score"])
	assert.Equal(t, "", out["baseline_std"])
	assert.Equal(t, "true", out["insufficient_baseline"])

	// user5：基线恒 4 → std=0，z 不可定义
	out = exec1(t, db, "compare_baseline", args("5", "cancels", "2"))
	assert.Equal(t, "4", out["current"])
	assert.Equal(t, "4", out["baseline_mean"])
	assert.Equal(t, "0", out["baseline_std"])
	assert.Equal(t, "", out["z_score"])
	assert.Equal(t, "true", out["zero_std"])

	// 十进制列指标（taker_volume）也走同一通路
	out = exec1(t, db, "compare_baseline", args("1", "taker_volume", "2"))
	assert.Equal(t, "0", out["current"])
	assert.Equal(t, "15", out["baseline_mean"]) // (30+0)/2

	c := NewCatalog(db)
	def, _ := c.Get("compare_baseline")
	_, err := def.Exec(context.Background(), args("1", "balance", "2"))
	assert.ErrorContains(t, err, "unknown metric")
	_, err = def.Exec(context.Background(), args("1", "cancels", "31"))
	assert.ErrorContains(t, err, "baseline_buckets")
}

// TestBookQualitySeries：方向判定（worsening/flat）与无快照边界。
func TestBookQualitySeries(t *testing.T) {
	db := newTestDB(t)
	args := func(market string) map[string]string {
		return map[string]string{
			"market": market, "t_start": sec(3600), "t_end": sec(7200),
		}
	}

	out := exec1(t, db, "book_quality_series", args("BTC-USDT"))
	assert.Equal(t, "3", out["sample_count"])
	// spread 10→30（+200%）：worsening
	assert.Equal(t, "10", out["spread_bps_first"])
	assert.Equal(t, "30", out["spread_bps_last"])
	assert.Equal(t, "20", out["spread_bps_mean"])
	assert.Equal(t, "worsening", out["spread_bps_direction"])
	// bid 深度 100→80（-20%）：worsening
	assert.Equal(t, "100", out["bid_depth_10bps_first"])
	assert.Equal(t, "80", out["bid_depth_10bps_last"])
	assert.Equal(t, "90", out["bid_depth_10bps_mean"])
	assert.Equal(t, "worsening", out["bid_depth_10bps_direction"])
	// ask 深度 100→104（+4% < 5% 阈）：flat
	assert.Equal(t, "102", out["ask_depth_10bps_mean"])
	assert.Equal(t, "flat", out["ask_depth_10bps_direction"])

	// 无快照市场：只有 sample_count=0，不出序列字段
	out = exec1(t, db, "book_quality_series", args("ETH-USDT"))
	assert.Equal(t, "0", out["sample_count"])
	_, ok := out["spread_bps_first"]
	assert.False(t, ok)
}
