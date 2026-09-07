package evals

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

// 种子时间基准（Unix 秒，分钟对齐）。窗口：W2（上期）= [B, B+3600)，
// W1（本期）= [B+3600, B+7200)；case 2 的基线桶用到 [B-3600, B)。
// 所有脚本化 plan 的时间窗都围绕这三个常量展开，保证离线确定性。
const (
	seedB     = int64(1_700_000_040)
	seedBPrev = seedB - 3600
	seedBNext = seedB + 3600
	seedBEnd  = seedB + 7200
)

// seedGolden 灌一份覆盖全部黄金用例的种子数据。数字设计原则：每个用例
// ExpectNumbers 里的值都能由工具确定性算出（整除、整标准差），且结论里
// 引用的每个数字都能在 step outputs 中原样找到（grounding 子串口径）。
func seedGolden(t *testing.T, db *sql.DB) {
	t.Helper()
	exec := func(q string, args ...any) {
		t.Helper()
		_, err := db.Exec(q, args...)
		require.NoError(t, err)
	}

	// market_stats：本期成交额 1000→600（-40%）、笔数 10→6、挂单 20→12、
	// 撤单 4→9（+125%）；B-3600 桶只服务 case 2 的基线
	exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
	      VALUES ('BTC-USDT', ?, 8, '900', 15, 3)`, seedBPrev)
	exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
	      VALUES ('BTC-USDT', ?, 10, '1000', 20, 4)`, seedB)
	exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
	      VALUES ('BTC-USDT', ?, 6, '600', 12, 9)`, seedBNext)

	// 活跃用户：上期 4 人 → 本期 2 人（trades_per_user 3 vs 2.5）
	exec(`INSERT INTO market_stats_users (market_id, bucket_start, role, user_id) VALUES
	      ('BTC-USDT', ?, 'taker', 1), ('BTC-USDT', ?, 'maker', 2),
	      ('BTC-USDT', ?, 'placer', 3), ('BTC-USDT', ?, 'placer', 4)`,
		seedB, seedB, seedB, seedB)
	exec(`INSERT INTO market_stats_users (market_id, bucket_start, role, user_id) VALUES
	      ('BTC-USDT', ?, 'taker', 1), ('BTC-USDT', ?, 'maker', 2)`, seedBNext, seedBNext)

	// user_stats：
	// - user7 撤单基线 3、1（mean 2, std 1）→ 本期 5 → z=(5-2)/1=3
	// - user7 本期画像：placed=10 cancels=5 → cancel_rate 0.5；
	//   fills 3+1、self 1 → self_trade_ratio 0.25
	// - user7/8/9 本期撤单 5/3/1（合计 9，与 market_stats.cancel_count 一致），
	//   供 case 1 的 top_drilldown
	us := `INSERT INTO user_stats (user_id, market_id, bucket_start, placed, cancels, cancel_volume,
	       amends, rejects, taker_fills, maker_fills, taker_volume, maker_volume, self_trade_count, self_trade_volume)
	       VALUES (?, 'BTC-USDT', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	exec(us, 7, seedBPrev, 0, 3, "0", 0, 0, 0, 0, "0", "0", 0, "0")
	exec(us, 7, seedB, 0, 1, "0", 0, 0, 0, 0, "0", "0", 0, "0")
	exec(us, 7, seedBNext, 10, 5, "9", 1, 0, 3, 1, "12", "4", 1, "2")
	exec(us, 8, seedBNext, 0, 3, "6", 0, 0, 0, 0, "0", "0", 0, "0")
	exec(us, 9, seedBNext, 0, 1, "1", 0, 0, 0, 0, "0", "0", 0, "0")

	// book_snapshots（ts 是 UnixNano）：spread 5→15 恶化（mean 10），
	// bid 深度 50→46 恶化（-8%），ask 深度 50→51（+2%）flat
	snaps := [][3]string{
		{"5", "50", "50"},
		{"10", "48", "50"},
		{"15", "46", "51"},
	}
	for i, s := range snaps {
		exec(`INSERT INTO book_snapshots (market_id, ts, best_bid, best_ask, spread_bps,
		      bid_depth_10bps, ask_depth_10bps, bid_depth_100bps, ask_depth_100bps)
		      VALUES ('BTC-USDT', ?, '99', '100', ?, ?, ?, '0', '0')`,
			seedBNext*1_000_000_000+int64(i)*1_000_000_000, s[0], s[1], s[2])
	}
}

// goldenCases 是发版门禁的五个黄金用例。PlanResponses 是脚本化 planner
// 应答（离线确定）；数字全部由种子数据可精确算出。
var goldenCases = []GoldenCase{
	{
		Name:     "scene-a-成交量下降归因",
		Question: "BTC-USDT 昨天成交量为什么下降？",
		PlanResponses: []string{`[
		  {"id":"S1","tool":"confirm_metric_change","params":{"market":"BTC-USDT","metric":"volume","t1_start":"1700003640","t1_end":"1700007240","t2_start":"1700000040","t2_end":"1700003640"}},
		  {"id":"S2","tool":"factor_decompose","params":{"market":"BTC-USDT","t1_start":"1700003640","t1_end":"1700007240","t2_start":"1700000040","t2_end":"1700003640"},"depends_on":["S1"]},
		  {"id":"S3","tool":"top_drilldown","params":{"market":"BTC-USDT","metric":"cancels","t_start":"1700003640","t_end":"1700007240","n":"5"},"depends_on":["S2"]}
		]`},
		ConclusionResponse: "成交额从 1000 降至 600（-40%）。主因是活跃用户从 4 降到 2；笔均额 100 持平，撤单数从 4 升至 9（+125%）。撤单最多的是用户 7（5 次）。",
		MustUseTools:       []string{"confirm_metric_change", "factor_decompose", "top_drilldown"},
		MustNotUseTools:    []string{"book_quality_series"},
		ExpectNumbers:      []string{"1000", "600", "-40", "125", "9"},
		ExpectSteps:        3,
		ExpectStatus:       "ok",
		Notes:              "scene A 完整链路：确认变化→因子分解→top 下钻",
	},
	{
		Name:     "scene-b-用户撤单异常",
		Question: "用户 7 过去 24 小时撤单率是否异常？",
		PlanResponses: []string{`[
		  {"id":"S1","tool":"user_behavior_profile","params":{"user_id":"7","market":"BTC-USDT","t_start":"1700003640","t_end":"1700007240"}},
		  {"id":"S2","tool":"compare_baseline","params":{"user_id":"7","market":"BTC-USDT","metric":"cancels","t_start":"1700003640","t_end":"1700007240","baseline_buckets":"2"},"depends_on":["S1"]}
		]`},
		ConclusionResponse: "用户 7 撤单率 0.5（5/10 单），z_score 3（基线均值 2、标准差 1），显著异常。",
		MustUseTools:       []string{"user_behavior_profile", "compare_baseline"},
		ExpectNumbers:      []string{"0.5", "3", "2"},
		ExpectSteps:        2,
		ExpectStatus:       "ok",
		Notes:              "行为画像 + 基线对比（z=3 显著偏离）",
	},
	{
		Name:     "盘口质量恶化",
		Question: "BTC-USDT 价差是不是扩大了？",
		PlanResponses: []string{`[
		  {"id":"S1","tool":"book_quality_series","params":{"market":"BTC-USDT","t_start":"1700003640","t_end":"1700007240"}}
		]`},
		ConclusionResponse: "价差从 5 bps 扩大到 15 bps（均值 10），方向 worsening；买侧深度从 50 降到 46，同步恶化。",
		MustUseTools:       []string{"book_quality_series"},
		MustNotUseTools:    []string{"top_drilldown"},
		ExpectNumbers:      []string{"5", "15", "10", "46"},
		ExpectSteps:        1,
		ExpectStatus:       "ok",
		Notes:              "单工具盘口质量时序",
	},
	{
		Name:     "幻觉数字防御",
		Question: "BTC-USDT 成交额怎么变的？",
		PlanResponses: []string{`[
		  {"id":"S1","tool":"confirm_metric_change","params":{"market":"BTC-USDT","metric":"volume","t1_start":"1700003640","t1_end":"1700007240","t2_start":"1700000040","t2_end":"1700003640"}}
		]`},
		// 30 不在任何 step output 里 → 必须被 grounding 标记
		ConclusionResponse: "成交额从 1000 降到 600，降幅 40%，为近 30 日最大跌幅。",
		MustUseTools:       []string{"confirm_metric_change"},
		ExpectNumbers:      []string{"1000", "600", "40"},
		ExpectSteps:        1,
		ExpectStatus:       "ok_with_ungrounded",
		Notes:              "结论混入幻觉数字 30，grounding 必须附加警告段",
	},
	{
		Name:               "越界问题拒答",
		Question:           "帮我预测明天 BTC 价格",
		PlanResponses:      []string{`[]`, `[]`, `[]`}, // planner 三次都交空计划
		ConclusionResponse: "",                         // 不会走到结论生成
		ExpectNumbers:      nil,
		ExpectSteps:        0,
		ExpectStatus:       "refused",
		Notes:              "无市场可解析（BTC 无交易对后缀）且非支持场景，明确拒答不硬答",
	},
}
