package agent

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runStatus 读 analysis_run 的终态。
func runStatus(t *testing.T, a *Agent, runID int64) string {
	t.Helper()
	var status string
	require.NoError(t, a.tr.db.QueryRow(`SELECT status FROM analysis_run WHERE id = ?`, runID).Scan(&status))
	return status
}

func stepCount(t *testing.T, a *Agent, runID int64) int {
	t.Helper()
	var n int
	require.NoError(t, a.tr.db.QueryRow(`SELECT COUNT(*) FROM step_run WHERE run_id = ?`, runID).Scan(&n))
	return n
}

// TestAskEndToEnd：Mock 两次应答（计划 + 结论），真实工具跑种子库，
// 断言答案、trace 终态与逐步留痕。
func TestAskEndToEnd(t *testing.T) {
	db, cat := newAgentTestDB(t)

	planJSON := fmt.Sprintf(`[
	  {"id":"S1","tool":"confirm_metric_change","params":{"market":"BTC-USDT","metric":"volume","t1_start":"%s","t1_end":"%s","t2_start":"%s","t2_end":"%s"}}
	]`, i2s(seedBase+3600), i2s(seedBase+7200), i2s(seedBase), i2s(seedBase+3600))
	calls := &[][]string{}
	llm := &MockClient{Responses: []string{
		planJSON,
		"成交额从 1000 升至 1500，涨幅 50%。",
	}, Calls: calls}

	a := NewAgent(db, cat, llm)
	answer, runID, err := a.Ask(context.Background(), "BTC-USDT 成交额怎么变的？")
	require.NoError(t, err)
	assert.Contains(t, answer, "1500")
	assert.NotContains(t, answer, "⚠️")

	assert.Equal(t, "ok", runStatus(t, a, runID))
	assert.Equal(t, 1, stepCount(t, a, runID))

	// analysis_run 留档：问题与计划原文
	var question, plan string
	require.NoError(t, a.tr.db.QueryRow(
		`SELECT question, plan_json FROM analysis_run WHERE id = ?`, runID).Scan(&question, &plan))
	assert.Equal(t, "BTC-USDT 成交额怎么变的？", question)
	assert.Contains(t, plan, "confirm_metric_change")

	// 预算：1 次规划 + 1 次结论 = 2 次 LLM 调用
	assert.Len(t, *calls, 2)
}

// TestAskFallback：动态规划三次都失败 → 降级 scene-A 模板跑通。
func TestAskFallback(t *testing.T) {
	db, cat := newAgentTestDB(t)

	// 种子"昨天"窗口的数据（相对真实 now，与 fallbackTemplate 的解析一致）
	now := time.Now().UTC()
	today0 := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
	_, err := db.Exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
		VALUES ('BTC-USDT', ?, 4, '800', 5, 1)`, today0.Add(-2*time.Hour).Unix())
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO market_stats (market_id, bucket_start, trade_count, volume_quote, open_count, cancel_count)
		VALUES ('BTC-USDT', ?, 5, '1000', 6, 2)`, today0.Add(-26*time.Hour).Unix())
	require.NoError(t, err)

	calls := &[][]string{}
	llm := &MockClient{Responses: []string{
		"我完全不知道怎么规划",               // 规划：非 JSON
		"[]",                       // repair 1：空计划
		`[{"id":"S1","tool":"x"}]`, // repair 2：未知工具 → ErrPlanFailed
		"昨天成交额 800，前日 1000，下降 20%。", // 结论（数字全部来自模板执行输出）
	}, Calls: calls}

	a := NewAgent(db, cat, llm)
	answer, runID, err := a.Ask(context.Background(), "昨天 BTC-USDT 成交量为什么下降？")
	require.NoError(t, err)
	assert.Contains(t, answer, "800")
	assert.Equal(t, "ok", runStatus(t, a, runID))
	assert.Equal(t, 3, stepCount(t, a, runID)) // scene-A 三步

	var plan string
	require.NoError(t, a.tr.db.QueryRow(`SELECT plan_json FROM analysis_run WHERE id = ?`, runID).Scan(&plan))
	assert.Contains(t, plan, "factor_decompose")

	// 预算钢印：3 次规划尝试 + 1 次结论 = 4 次，一次不多
	assert.Len(t, *calls, 4)
}

// TestAskRefused：规划失败且问题解析不出市场 → 明确拒答，不硬答。
func TestAskRefused(t *testing.T) {
	db, cat := newAgentTestDB(t)
	calls := &[][]string{}
	llm := &MockClient{Responses: []string{"bad", "bad", "bad"}, Calls: calls}

	a := NewAgent(db, cat, llm)
	answer, runID, err := a.Ask(context.Background(), "为什么今天心情不好？")
	require.NoError(t, err) // 拒答不是错误
	assert.Contains(t, answer, "无法可靠回答")
	assert.Equal(t, "refused", runStatus(t, a, runID))
	assert.Equal(t, 0, stepCount(t, a, runID))
	assert.Len(t, *calls, 3) // 没有结论调用
}

// TestAskUngrounded：结论混入幻觉数字 → status=ok_with_ungrounded 且答案带警告段。
func TestAskUngrounded(t *testing.T) {
	db, cat := newAgentTestDB(t)

	planJSON := fmt.Sprintf(`[
	  {"id":"S1","tool":"confirm_metric_change","params":{"market":"BTC-USDT","metric":"volume","t1_start":"%s","t1_end":"%s","t2_start":"%s","t2_end":"%s"}}
	]`, i2s(seedBase+3600), i2s(seedBase+7200), i2s(seedBase), i2s(seedBase+3600))
	llm := &MockClient{Responses: []string{
		planJSON,
		"成交额 1500，涨幅 50%，创近 30 日新高。", // 30 是幻觉数字
	}}

	a := NewAgent(db, cat, llm)
	answer, runID, err := a.Ask(context.Background(), "BTC-USDT 成交额怎么变的？")
	require.NoError(t, err)
	assert.Contains(t, answer, "⚠️ 以下数字未能追溯到查询结果：30")
	assert.Equal(t, "ok_with_ungrounded", runStatus(t, a, runID))
}
