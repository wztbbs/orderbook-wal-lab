package tools

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/quagmt/udecimal"
)

// 时间窗统一语义：统计按分钟桶存储（bucket_start 是桶起点，Unix 秒），
// 窗口 [start, end) 以 bucket_start >= start AND bucket_start < end 过滤；
// book_snapshots.ts 是 UnixNano，查询时换算。
//
// 列名一律来自下方白名单映射，绝不把外部输入拼进 SQL。

// confirmMetrics: confirm_metric_change 的 metric -> market_stats 计数列。
var confirmCountMetrics = map[string]string{
	"trades":  "trade_count",
	"opens":   "open_count",
	"cancels": "cancel_count",
}

// userMetricColumns: compare_baseline 的 metric -> user_stats 列。
var userCountMetrics = map[string]string{
	"placed":           "placed",
	"cancels":          "cancels",
	"amends":           "amends",
	"rejects":          "rejects",
	"taker_fills":      "taker_fills",
	"maker_fills":      "maker_fills",
	"self_trade_count": "self_trade_count",
}

var userDecimalMetrics = map[string]string{
	"taker_volume":      "taker_volume",
	"maker_volume":      "maker_volume",
	"self_trade_volume": "self_trade_volume",
	"cancel_volume":     "cancel_volume",
}

// ---------------------------------------------------------------------------
// SQL 助手
// ---------------------------------------------------------------------------

// sumMarketCount 汇总 market_stats 的整数列。
func sumMarketCount(ctx context.Context, db *sql.DB, market, column string, start, end int64) (int64, error) {
	var v int64
	err := db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(`+column+`), 0) FROM market_stats
		 WHERE market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
		market, start, end,
	).Scan(&v)
	return v, err
}

// sumMarketDecimal 汇总 market_stats 的十进制列（TEXT 存 udecimal 字符串，
// 精度超过 SQLite 数值范围，逐行读出在 Go 侧相加）。
func sumMarketDecimal(ctx context.Context, db *sql.DB, market, column string, start, end int64) (udecimal.Decimal, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT `+column+` FROM market_stats
		 WHERE market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
		market, start, end,
	)
	if err != nil {
		return udecimal.Zero, err
	}
	defer rows.Close()

	sum := udecimal.Zero
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return udecimal.Zero, err
		}
		v, err := udecimal.Parse(s)
		if err != nil {
			return udecimal.Zero, fmt.Errorf("corrupt decimal %q in market_stats.%s", s, column)
		}
		sum = sum.Add(v)
	}
	return sum, rows.Err()
}

// activeUsers 数窗口内的活跃用户（market_stats_users 活跃事实去重）。
func activeUsers(ctx context.Context, db *sql.DB, market string, start, end int64) (int64, error) {
	var n int64
	err := db.QueryRowContext(ctx,
		`SELECT COUNT(DISTINCT user_id) FROM market_stats_users
		 WHERE market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
		market, start, end,
	).Scan(&n)
	return n, err
}

// sumUserCount 汇总 user_stats 的整数列。
func sumUserCount(ctx context.Context, db *sql.DB, userID int64, market, column string, start, end int64) (int64, error) {
	var v int64
	err := db.QueryRowContext(ctx,
		`SELECT COALESCE(SUM(`+column+`), 0) FROM user_stats
		 WHERE user_id = ? AND market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
		userID, market, start, end,
	).Scan(&v)
	return v, err
}

// sumUserDecimal 汇总 user_stats 的十进制列。
func sumUserDecimal(ctx context.Context, db *sql.DB, userID int64, market, column string, start, end int64) (udecimal.Decimal, error) {
	rows, err := db.QueryContext(ctx,
		`SELECT `+column+` FROM user_stats
		 WHERE user_id = ? AND market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
		userID, market, start, end,
	)
	if err != nil {
		return udecimal.Zero, err
	}
	defer rows.Close()

	sum := udecimal.Zero
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return udecimal.Zero, err
		}
		v, err := udecimal.Parse(s)
		if err != nil {
			return udecimal.Zero, fmt.Errorf("corrupt decimal %q in user_stats.%s", s, column)
		}
		sum = sum.Add(v)
	}
	return sum, rows.Err()
}

// ---------------------------------------------------------------------------
// 1. confirm_metric_change
// ---------------------------------------------------------------------------

func newConfirmMetricChange(db *sql.DB) ToolDef {
	def := ToolDef{
		Name: "confirm_metric_change",
		Description: "确认某市场指标在两个时间窗之间的变化。返回本期值 v1、上期值 v2、" +
			"绝对变化 delta、百分比变化 pct_change（%）。v2 为 0 时 pct_change 为空串且 " +
			"delta_only=true，此时只能用 delta 表述。时间窗为 Unix 秒，左闭右开。",
		Params: []ParamDef{
			{Name: "market", Type: "string", Required: true, Description: "市场 ID，如 BTC-USDT"},
			{Name: "metric", Type: "string", Required: true, Description: "指标：volume（成交额，quote 计价）| trades（成交笔数）| active_users（活跃用户数）| opens（挂单数）| cancels（撤单数）"},
			{Name: "t1_start", Type: "unix_seconds", Required: true, Description: "本期窗口起点（含）"},
			{Name: "t1_end", Type: "unix_seconds", Required: true, Description: "本期窗口终点（不含）"},
			{Name: "t2_start", Type: "unix_seconds", Required: true, Description: "上期窗口起点（含）"},
			{Name: "t2_end", Type: "unix_seconds", Required: true, Description: "上期窗口终点（不含）"},
		},
	}
	def.Exec = func(ctx context.Context, args map[string]string) (map[string]string, error) {
		if err := checkParams(def, args); err != nil {
			return nil, err
		}
		market, metric := args["market"], args["metric"]
		s1, e1, err := argWindow(def.Name, args, "t1_start", "t1_end")
		if err != nil {
			return nil, err
		}
		s2, e2, err := argWindow(def.Name, args, "t2_start", "t2_end")
		if err != nil {
			return nil, err
		}

		value := func(start, end int64) (udecimal.Decimal, error) {
			if metric == "volume" {
				return sumMarketDecimal(ctx, db, market, "volume_quote", start, end)
			}
			if metric == "active_users" {
				n, err := activeUsers(ctx, db, market, start, end)
				return udecimal.MustFromInt64(n, 0), err
			}
			col, ok := confirmCountMetrics[metric]
			if !ok {
				return udecimal.Zero, fmt.Errorf("tools: %s: unknown metric %q (volume|trades|active_users|opens|cancels)", def.Name, metric)
			}
			n, err := sumMarketCount(ctx, db, market, col, start, end)
			return udecimal.MustFromInt64(n, 0), err
		}

		v1, err := value(s1, e1)
		if err != nil {
			return nil, err
		}
		v2, err := value(s2, e2)
		if err != nil {
			return nil, err
		}
		out := map[string]string{"market": market, "metric": metric}
		putChange(out, metric, v1, v2)
		return out, nil
	}
	return def
}

// ---------------------------------------------------------------------------
// 2. factor_decompose
// ---------------------------------------------------------------------------

func newFactorDecompose(db *sql.DB) ToolDef {
	def := ToolDef{
		Name: "factor_decompose",
		Description: "把成交额（volume，quote 计价）的环比变化分解为因子：active_users（活跃用户）、" +
			"trades_per_user（人均成交笔数）、avg_trade_size（笔均成交额）、trades（成交笔数）、" +
			"opens（挂单数）、cancels（撤单数）。每个因子输出 <因子>_v1/_v2/_delta/_pct_change；" +
			"派生因子分母为 0 时该因子各字段为空串且 <因子>_unavailable=true。时间窗 Unix 秒左闭右开。",
		Params: []ParamDef{
			{Name: "market", Type: "string", Required: true, Description: "市场 ID"},
			{Name: "t1_start", Type: "unix_seconds", Required: true, Description: "本期窗口起点（含）"},
			{Name: "t1_end", Type: "unix_seconds", Required: true, Description: "本期窗口终点（不含）"},
			{Name: "t2_start", Type: "unix_seconds", Required: true, Description: "上期窗口起点（含）"},
			{Name: "t2_end", Type: "unix_seconds", Required: true, Description: "上期窗口终点（不含）"},
		},
	}
	def.Exec = func(ctx context.Context, args map[string]string) (map[string]string, error) {
		if err := checkParams(def, args); err != nil {
			return nil, err
		}
		market := args["market"]
		s1, e1, err := argWindow(def.Name, args, "t1_start", "t1_end")
		if err != nil {
			return nil, err
		}
		s2, e2, err := argWindow(def.Name, args, "t2_start", "t2_end")
		if err != nil {
			return nil, err
		}

		type raw struct {
			volume, trades, users, opens, cancels udecimal.Decimal
		}
		load := func(start, end int64) (raw, error) {
			var r raw
			if r.volume, err = sumMarketDecimal(ctx, db, market, "volume_quote", start, end); err != nil {
				return r, err
			}
			n, err := sumMarketCount(ctx, db, market, "trade_count", start, end)
			if err != nil {
				return r, err
			}
			r.trades = udecimal.MustFromInt64(n, 0)
			u, err := activeUsers(ctx, db, market, start, end)
			if err != nil {
				return r, err
			}
			r.users = udecimal.MustFromInt64(u, 0)
			o, err := sumMarketCount(ctx, db, market, "open_count", start, end)
			if err != nil {
				return r, err
			}
			r.opens = udecimal.MustFromInt64(o, 0)
			c, err := sumMarketCount(ctx, db, market, "cancel_count", start, end)
			if err != nil {
				return r, err
			}
			r.cancels = udecimal.MustFromInt64(c, 0)
			return r, nil
		}

		r1, err := load(s1, e1)
		if err != nil {
			return nil, err
		}
		r2, err := load(s2, e2)
		if err != nil {
			return nil, err
		}

		out := map[string]string{"market": market}
		putChange(out, "volume", r1.volume, r2.volume)
		putChange(out, "trades", r1.trades, r2.trades)
		putChange(out, "active_users", r1.users, r2.users)
		putChange(out, "opens", r1.opens, r2.opens)
		putChange(out, "cancels", r1.cancels, r2.cancels)
		putDerivedChange(out, "trades_per_user", r1.trades, r1.users, r2.trades, r2.users)
		putDerivedChange(out, "avg_trade_size", r1.volume, r1.trades, r2.volume, r2.trades)
		return out, nil
	}
	return def
}

// putDerivedChange 输出派生因子（num/den）的环比字段；任一期分母为 0
// 时该因子不可用（全空串 + unavailable 标记）。
func putDerivedChange(out map[string]string, prefix string, num1, den1, num2, den2 udecimal.Decimal) {
	if den1.IsZero() || den2.IsZero() {
		out[prefix+"_v1"] = ""
		out[prefix+"_v2"] = ""
		out[prefix+"_delta"] = ""
		out[prefix+"_pct_change"] = ""
		out[prefix+"_unavailable"] = "true"
		return
	}
	v1, err1 := num1.Div(den1)
	v2, err2 := num2.Div(den2)
	if err1 != nil || err2 != nil {
		out[prefix+"_v1"] = ""
		out[prefix+"_v2"] = ""
		out[prefix+"_delta"] = ""
		out[prefix+"_pct_change"] = ""
		out[prefix+"_unavailable"] = "true"
		return
	}
	putChange(out, prefix, v1, v2)
}

// ---------------------------------------------------------------------------
// 3. top_drilldown
// ---------------------------------------------------------------------------

const maxDrilldownN = 50

// drillEntry 是 top_drilldown 返回数组里的一行。Value 是字符串：十进制
// 不经 JSON 数字（精度），由 LLM 原样引用。
type drillEntry struct {
	UserID int64  `json:"user_id"`
	Value  string `json:"value"`
}

func newTopDrilldown(db *sql.DB) ToolDef {
	def := ToolDef{
		Name: "top_drilldown",
		Description: "按指标下钻出窗口内 top N 用户。users 键返回 JSON 数组字符串 " +
			"[{\"user_id\":1,\"value\":\"...\"}...]，按值降序（并列按 user_id 升序）。n 上限 50。",
		Params: []ParamDef{
			{Name: "market", Type: "string", Required: true, Description: "市场 ID"},
			{Name: "metric", Type: "string", Required: true, Description: "指标：cancels（撤单次数）| cancel_volume（撤单量，base）| volume（成交量 = taker_volume + maker_volume，base）"},
			{Name: "t_start", Type: "unix_seconds", Required: true, Description: "窗口起点（含）"},
			{Name: "t_end", Type: "unix_seconds", Required: true, Description: "窗口终点（不含）"},
			{Name: "n", Type: "int", Required: true, Description: "返回用户数上限，最大 50"},
		},
	}
	def.Exec = func(ctx context.Context, args map[string]string) (map[string]string, error) {
		if err := checkParams(def, args); err != nil {
			return nil, err
		}
		market, metric := args["market"], args["metric"]
		start, end, err := argWindow(def.Name, args, "t_start", "t_end")
		if err != nil {
			return nil, err
		}
		n, err := argInt64(def.Name, args, "n")
		if err != nil {
			return nil, err
		}
		if n <= 0 || n > maxDrilldownN {
			return nil, fmt.Errorf("tools: %s: n must be in (0, %d], got %d", def.Name, maxDrilldownN, n)
		}

		var rows *sql.Rows
		switch metric {
		case "cancels":
			rows, err = db.QueryContext(ctx,
				`SELECT user_id, SUM(cancels) FROM user_stats
				 WHERE market_id = ? AND bucket_start >= ? AND bucket_start < ?
				 GROUP BY user_id`,
				market, start, end)
		case "cancel_volume":
			rows, err = db.QueryContext(ctx,
				`SELECT user_id, cancel_volume FROM user_stats
				 WHERE market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
				market, start, end)
		case "volume":
			rows, err = db.QueryContext(ctx,
				`SELECT user_id, taker_volume, maker_volume FROM user_stats
				 WHERE market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
				market, start, end)
		default:
			return nil, fmt.Errorf("tools: %s: unknown metric %q (cancels|cancel_volume|volume)", def.Name, metric)
		}
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		// 聚合成 (user -> 十进制值)，Go 侧相加保证精度
		totals := make(map[int64]udecimal.Decimal)
		for rows.Next() {
			var userID int64
			var v udecimal.Decimal
			switch metric {
			case "cancels":
				var c int64
				if err := rows.Scan(&userID, &c); err != nil {
					return nil, err
				}
				v = udecimal.MustFromInt64(c, 0)
			case "cancel_volume":
				var s string
				if err := rows.Scan(&userID, &s); err != nil {
					return nil, err
				}
				if v, err = udecimal.Parse(s); err != nil {
					return nil, fmt.Errorf("corrupt cancel_volume %q for user %d", s, userID)
				}
			case "volume":
				var tv, mv string
				if err := rows.Scan(&userID, &tv, &mv); err != nil {
					return nil, err
				}
				t, err := udecimal.Parse(tv)
				if err != nil {
					return nil, fmt.Errorf("corrupt taker_volume %q for user %d", tv, userID)
				}
				m, err := udecimal.Parse(mv)
				if err != nil {
					return nil, fmt.Errorf("corrupt maker_volume %q for user %d", mv, userID)
				}
				v = t.Add(m)
			}
			totals[userID] = totals[userID].Add(v)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}

		users := make([]int64, 0, len(totals))
		for u := range totals {
			users = append(users, u)
		}
		sort.Slice(users, func(i, j int) bool {
			c := totals[users[i]].Cmp(totals[users[j]])
			if c != 0 {
				return c > 0 // 值降序
			}
			return users[i] < users[j] // 并列按 user_id 升序，保证确定性
		})
		if int64(len(users)) > n {
			users = users[:n]
		}

		entries := make([]drillEntry, 0, len(users))
		for _, u := range users {
			entries = append(entries, drillEntry{UserID: u, Value: decStr(totals[u])})
		}
		js, err := json.Marshal(entries)
		if err != nil {
			return nil, err
		}
		return map[string]string{
			"market": market,
			"metric": metric,
			"count":  fmt.Sprintf("%d", len(entries)),
			"users":  string(js),
		}, nil
	}
	return def
}

// ---------------------------------------------------------------------------
// 4. user_behavior_profile
// ---------------------------------------------------------------------------

func newUserBehaviorProfile(db *sql.DB) ToolDef {
	def := ToolDef{
		Name: "user_behavior_profile",
		Description: "用户行为画像：撤单率 cancel_rate = cancels/placed、自成交占比 " +
			"self_trade_ratio = self_trade_count/(taker_fills+maker_fills)、报单频率 " +
			"orders_per_hour = placed/窗口小时数，另附原始计数。比率为小数（0.25 = 25%）；" +
			"分母为 0 时对应比率为空串且 <名称>_unavailable=true。",
		Params: []ParamDef{
			{Name: "user_id", Type: "int", Required: true, Description: "用户 ID"},
			{Name: "market", Type: "string", Required: true, Description: "市场 ID"},
			{Name: "t_start", Type: "unix_seconds", Required: true, Description: "窗口起点（含）"},
			{Name: "t_end", Type: "unix_seconds", Required: true, Description: "窗口终点（不含）"},
		},
	}
	def.Exec = func(ctx context.Context, args map[string]string) (map[string]string, error) {
		if err := checkParams(def, args); err != nil {
			return nil, err
		}
		userID, err := argInt64(def.Name, args, "user_id")
		if err != nil {
			return nil, err
		}
		market := args["market"]
		start, end, err := argWindow(def.Name, args, "t_start", "t_end")
		if err != nil {
			return nil, err
		}

		var placed, cancels, amends, rejects, takerFills, makerFills, selfTrades int64
		err = db.QueryRowContext(ctx,
			`SELECT COALESCE(SUM(placed),0), COALESCE(SUM(cancels),0), COALESCE(SUM(amends),0),
			        COALESCE(SUM(rejects),0), COALESCE(SUM(taker_fills),0),
			        COALESCE(SUM(maker_fills),0), COALESCE(SUM(self_trade_count),0)
			 FROM user_stats
			 WHERE user_id = ? AND market_id = ? AND bucket_start >= ? AND bucket_start < ?`,
			userID, market, start, end,
		).Scan(&placed, &cancels, &amends, &rejects, &takerFills, &makerFills, &selfTrades)
		if err != nil {
			return nil, err
		}

		out := map[string]string{
			"user_id":          fmt.Sprintf("%d", userID),
			"market":           market,
			"placed":           fmt.Sprintf("%d", placed),
			"cancels":          fmt.Sprintf("%d", cancels),
			"amends":           fmt.Sprintf("%d", amends),
			"rejects":          fmt.Sprintf("%d", rejects),
			"taker_fills":      fmt.Sprintf("%d", takerFills),
			"maker_fills":      fmt.Sprintf("%d", makerFills),
			"self_trade_count": fmt.Sprintf("%d", selfTrades),
		}

		// 撤单率
		if placed == 0 {
			out["cancel_rate"] = ""
			out["cancel_rate_unavailable"] = "true"
		} else {
			r, err := udecimal.MustFromInt64(cancels, 0).Div(udecimal.MustFromInt64(placed, 0))
			if err != nil {
				return nil, err
			}
			out["cancel_rate"] = decStr(r)
		}
		// 自成交占比
		fills := takerFills + makerFills
		if fills == 0 {
			out["self_trade_ratio"] = ""
			out["self_trade_ratio_unavailable"] = "true"
		} else {
			r, err := udecimal.MustFromInt64(selfTrades, 0).Div(udecimal.MustFromInt64(fills, 0))
			if err != nil {
				return nil, err
			}
			out["self_trade_ratio"] = decStr(r)
		}
		// 报单频率（窗口长度已校验 > 0）
		hours, err := udecimal.MustFromInt64(end-start, 0).Div64(3600)
		if err != nil {
			return nil, err
		}
		oph, err := udecimal.MustFromInt64(placed, 0).Div(hours)
		if err != nil {
			return nil, err
		}
		out["window_hours"] = decStr(hours)
		out["orders_per_hour"] = decStr(oph)
		return out, nil
	}
	return def
}

// ---------------------------------------------------------------------------
// 5. compare_baseline
// ---------------------------------------------------------------------------

func newCompareBaseline(db *sql.DB) ToolDef {
	def := ToolDef{
		Name: "compare_baseline",
		Description: "把用户当前窗口的指标值与其之前 N 个等长桶的基线对比：输出 current、" +
			"baseline_mean、baseline_std（总体标准差）、z_score = (current-mean)/std。" +
			"非零基线桶不足 2 个时 z_score 为空串且 insufficient_baseline=true；" +
			"std 为 0 时 z_score 为空串且 zero_std=true。",
		Params: []ParamDef{
			{Name: "user_id", Type: "int", Required: true, Description: "用户 ID"},
			{Name: "market", Type: "string", Required: true, Description: "市场 ID"},
			{Name: "metric", Type: "string", Required: true, Description: "user_stats 指标：placed|cancels|amends|rejects|taker_fills|maker_fills|self_trade_count|taker_volume|maker_volume|self_trade_volume|cancel_volume"},
			{Name: "t_start", Type: "unix_seconds", Required: true, Description: "当前窗口起点（含）"},
			{Name: "t_end", Type: "unix_seconds", Required: true, Description: "当前窗口终点（不含）"},
			{Name: "baseline_buckets", Type: "int", Required: true, Description: "基线桶个数（当前窗口之前、等长的连续桶），1-30"},
		},
	}
	def.Exec = func(ctx context.Context, args map[string]string) (map[string]string, error) {
		if err := checkParams(def, args); err != nil {
			return nil, err
		}
		userID, err := argInt64(def.Name, args, "user_id")
		if err != nil {
			return nil, err
		}
		market, metric := args["market"], args["metric"]
		start, end, err := argWindow(def.Name, args, "t_start", "t_end")
		if err != nil {
			return nil, err
		}
		buckets, err := argInt64(def.Name, args, "baseline_buckets")
		if err != nil {
			return nil, err
		}
		if buckets < 1 || buckets > 30 {
			return nil, fmt.Errorf("tools: %s: baseline_buckets must be in [1, 30], got %d", def.Name, buckets)
		}

		countCol, isCount := userCountMetrics[metric]
		decCol, isDec := userDecimalMetrics[metric]
		if !isCount && !isDec {
			return nil, fmt.Errorf("tools: %s: unknown metric %q", def.Name, metric)
		}
		sumWindow := func(s, e int64) (udecimal.Decimal, error) {
			if isCount {
				n, err := sumUserCount(ctx, db, userID, market, countCol, s, e)
				return udecimal.MustFromInt64(n, 0), err
			}
			return sumUserDecimal(ctx, db, userID, market, decCol, s, e)
		}

		current, err := sumWindow(start, end)
		if err != nil {
			return nil, err
		}

		// 基线：当前窗口之前 buckets 个等长桶
		length := end - start
		samples := make([]udecimal.Decimal, 0, buckets)
		total := udecimal.Zero
		nonZero := 0
		for i := int64(1); i <= buckets; i++ {
			v, err := sumWindow(start-i*length, start-(i-1)*length)
			if err != nil {
				return nil, err
			}
			samples = append(samples, v)
			total = total.Add(v)
			if !v.IsZero() {
				nonZero++
			}
		}
		mean, err := total.Div64(uint64(buckets))
		if err != nil {
			return nil, err
		}

		out := map[string]string{
			"user_id":          fmt.Sprintf("%d", userID),
			"market":           market,
			"metric":           metric,
			"current":          decStr(current),
			"baseline_mean":    decStr(mean),
			"baseline_buckets": fmt.Sprintf("%d", buckets),
			"non_zero_buckets": fmt.Sprintf("%d", nonZero),
		}

		// 样本不足：基线几乎全零，z-score 无意义
		if nonZero < 2 {
			out["baseline_std"] = ""
			out["z_score"] = ""
			out["insufficient_baseline"] = "true"
			return out, nil
		}

		var sqSum udecimal.Decimal
		for _, v := range samples {
			d := v.Sub(mean)
			sqSum = sqSum.Add(d.Mul(d))
		}
		variance, err := sqSum.Div64(uint64(buckets))
		if err != nil {
			return nil, err
		}
		std, err := variance.Sqrt()
		if err != nil {
			return nil, err
		}
		out["baseline_std"] = decStr(std)

		if std.IsZero() {
			out["z_score"] = ""
			out["zero_std"] = "true"
			return out, nil
		}
		z, err := current.Sub(mean).Div(std)
		if err != nil {
			return nil, err
		}
		out["z_score"] = decStr(z)
		return out, nil
	}
	return def
}

// ---------------------------------------------------------------------------
// 6. book_quality_series
// ---------------------------------------------------------------------------

func newBookQualitySeries(db *sql.DB) ToolDef {
	def := ToolDef{
		Name: "book_quality_series",
		Description: "盘口质量时序概要：取窗口内 book_snapshots 序列，对 spread_bps、" +
			"bid_depth_10bps、ask_depth_10bps 各输出 <名称>_first/_last/_mean/_direction。" +
			"direction ∈ improving|worsening|flat：以首末差/首值 5% 为阈，spread 变大或" +
			"深度变小为 worsening。窗口 Unix 秒左闭右开；无快照时只返回 sample_count=0。",
		Params: []ParamDef{
			{Name: "market", Type: "string", Required: true, Description: "市场 ID"},
			{Name: "t_start", Type: "unix_seconds", Required: true, Description: "窗口起点（含）"},
			{Name: "t_end", Type: "unix_seconds", Required: true, Description: "窗口终点（不含）"},
		},
	}
	def.Exec = func(ctx context.Context, args map[string]string) (map[string]string, error) {
		if err := checkParams(def, args); err != nil {
			return nil, err
		}
		market := args["market"]
		start, end, err := argWindow(def.Name, args, "t_start", "t_end")
		if err != nil {
			return nil, err
		}

		rows, err := db.QueryContext(ctx,
			`SELECT spread_bps, bid_depth_10bps, ask_depth_10bps FROM book_snapshots
			 WHERE market_id = ? AND ts >= ? AND ts < ?
			 ORDER BY ts, id`,
			market, start*1_000_000_000, end*1_000_000_000,
		)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		var spreads, bidDepths, askDepths []udecimal.Decimal
		for rows.Next() {
			var s, b, a string
			if err := rows.Scan(&s, &b, &a); err != nil {
				return nil, err
			}
			sv, err := udecimal.Parse(s)
			if err != nil {
				return nil, fmt.Errorf("corrupt spread_bps %q in book_snapshots", s)
			}
			bv, err := udecimal.Parse(b)
			if err != nil {
				return nil, fmt.Errorf("corrupt bid_depth_10bps %q in book_snapshots", b)
			}
			av, err := udecimal.Parse(a)
			if err != nil {
				return nil, fmt.Errorf("corrupt ask_depth_10bps %q in book_snapshots", a)
			}
			spreads = append(spreads, sv)
			bidDepths = append(bidDepths, bv)
			askDepths = append(askDepths, av)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}

		out := map[string]string{
			"market":       market,
			"sample_count": fmt.Sprintf("%d", len(spreads)),
		}
		if len(spreads) == 0 {
			return out, nil
		}
		// spread 变大=恶化；深度变小=恶化
		if err := putSeries(out, "spread_bps", spreads, true); err != nil {
			return nil, err
		}
		if err := putSeries(out, "bid_depth_10bps", bidDepths, false); err != nil {
			return nil, err
		}
		if err := putSeries(out, "ask_depth_10bps", askDepths, false); err != nil {
			return nil, err
		}
		return out, nil
	}
	return def
}

// flatThresholdPct 是 direction 判 flat 的首末变化阈值（%）。
var flatThresholdPct = udecimal.MustFromInt64(5, 0)

// putSeries 输出一条序列的概要：首值、末值、均值、方向。
// higherIsWorse：值变大是否代表恶化（spread=true，depth=false）。
func putSeries(out map[string]string, prefix string, values []udecimal.Decimal, higherIsWorse bool) error {
	first, last := values[0], values[len(values)-1]
	sum := udecimal.Zero
	for _, v := range values {
		sum = sum.Add(v)
	}
	mean, err := sum.Div64(uint64(len(values)))
	if err != nil {
		return err
	}

	out[prefix+"_first"] = decStr(first)
	out[prefix+"_last"] = decStr(last)
	out[prefix+"_mean"] = decStr(mean)

	direction := "flat"
	if first.IsZero() {
		// 首值为 0 无相对变化可言：末值非零即按方向恶化/改善
		if !last.IsZero() {
			if higherIsWorse {
				direction = "worsening"
			} else {
				direction = "improving"
			}
		}
	} else {
		pct, err := last.Sub(first).Div(first)
		if err != nil {
			return err
		}
		pct = pct.Mul64(100)
		if pct.Abs().GreaterThan(flatThresholdPct) {
			up := pct.Sign() > 0
			switch {
			case up && higherIsWorse, !up && !higherIsWorse:
				direction = "worsening"
			default:
				direction = "improving"
			}
		}
	}
	out[prefix+"_direction"] = direction
	return nil
}
