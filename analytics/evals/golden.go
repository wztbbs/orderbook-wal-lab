// Package evals 是 analytics 的质量保障层，包含两个互补的机制：
//
//   - golden 黄金问题集：发版门禁。每个用例用脚本化 MockClient 驱动完整
//     Ask 链路（规划→校验→执行→结论→grounding→留痕），离线、确定、CI
//     必跑；任何一层（规划校验、工具、grounding）的行为回退都会在这里挂掉。
//   - feedback 反馈：运行时质量飞轮。bad case 按 reason 标签归因到该修的
//     层（intent_wrong→prompt、capability_missing→tools、plan_wrong→校验/
//     模板、data_wrong→store、conclusion_overreach→grounding）；修好的
//     bad case 毕业进 golden 集，防止复发。
//
// 与整个 analytics 模块的总纲一致：LLM 只有提案权，代码拥有执行权——
// golden 集门禁的是代码侧行为，反馈回路定位的是该修哪一层。
package evals

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"orderbook-wal-lab/analytics/agent"
	"orderbook-wal-lab/analytics/tools"
)

// GoldenCase 是一个黄金用例：固定的问题 + 脚本化 planner 应答（离线确定），
// 断言整条 Ask 链路的行为不变量。
type GoldenCase struct {
	Name               string
	Question           string
	PlanResponses      []string // 脚本化 planner 应答（按序喂给 MockClient，含 repair 轮）
	ConclusionResponse string   // 脚本化结论应答
	MustUseTools       []string // plan 必须用到的工具
	MustNotUseTools    []string
	ExpectNumbers      []string // 结论文本必须包含、且能在 step outputs 中找到的数字
	ExpectSteps        int      // step_run 应有行数
	ExpectStatus       string   // ok / ok_with_ungrounded / refused
	Notes              string
}

// RunGolden 逐用例跑完整 Ask 链路并断言：终态、工具使用（白名单/黑名单）、
// 关键数字（答案包含且可追溯到 step outputs）、trace 行数、grounding 警告段
// 是否符合预期。newDB 是每个用例的独立种子库工厂（库内已灌好种子数据），
// 用例间互不污染。
func RunGolden(t *testing.T, cases []GoldenCase, newDB func(t *testing.T) *sql.DB) {
	t.Helper()
	for _, gc := range cases {
		gc := gc
		t.Run(gc.Name, func(t *testing.T) { runOneGolden(t, gc, newDB(t)) })
	}
}

func runOneGolden(t *testing.T, gc GoldenCase, db *sql.DB) {
	t.Helper()

	responses := append(append([]string{}, gc.PlanResponses...), gc.ConclusionResponse)
	llm := &agent.MockClient{Responses: responses}
	a := agent.NewAgent(db, tools.NewCatalog(db), llm)

	answer, runID, err := a.Ask(context.Background(), gc.Question)
	require.NoError(t, err)
	require.NotZero(t, runID)

	// 终态
	var status string
	require.NoError(t, db.QueryRow(`SELECT status FROM analysis_run WHERE id = ?`, runID).Scan(&status))
	assert.Equal(t, gc.ExpectStatus, status, "case %s status", gc.Name)

	// 工具使用（以 step_run 留痕为准，即真实执行过的工具）
	usedTools := make(map[string]bool)
	rows, err := db.Query(`SELECT DISTINCT tool FROM step_run WHERE run_id = ?`, runID)
	require.NoError(t, err)
	for rows.Next() {
		var tool string
		require.NoError(t, rows.Scan(&tool))
		usedTools[tool] = true
	}
	require.NoError(t, rows.Err())
	rows.Close()
	for _, tool := range gc.MustUseTools {
		assert.True(t, usedTools[tool], "case %s must use tool %s", gc.Name, tool)
	}
	for _, tool := range gc.MustNotUseTools {
		assert.False(t, usedTools[tool], "case %s must not use tool %s", gc.Name, tool)
	}

	// trace 行数：恰好一个 run，step 数符合预期
	var runCount int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM analysis_run`).Scan(&runCount))
	assert.Equal(t, 1, runCount)
	var stepCount int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM step_run WHERE run_id = ?`, runID).Scan(&stepCount))
	assert.Equal(t, gc.ExpectSteps, stepCount, "case %s step_run rows", gc.Name)

	// 关键数字：答案必须包含，且能在 step outputs 中找到（grounding 的实质）
	stepOutputs := loadStepOutputs(t, db, runID)
	for _, n := range gc.ExpectNumbers {
		assert.Contains(t, answer, n, "case %s answer must contain %s", gc.Name, n)
		assert.True(t, groundedIn(n, stepOutputs),
			"case %s number %s must be traceable to step outputs", gc.Name, n)
	}

	// grounding 警告段与终态一致
	if gc.ExpectStatus == "ok_with_ungrounded" {
		assert.Contains(t, answer, "⚠️")
	} else {
		assert.NotContains(t, answer, "⚠️")
	}
}

// loadStepOutputs 读出本 run 全部成功步骤的 output_json，展平成值列表。
func loadStepOutputs(t *testing.T, db *sql.DB, runID int64) []string {
	t.Helper()
	rows, err := db.Query(`SELECT output_json FROM step_run WHERE run_id = ? AND status = 'ok'`, runID)
	require.NoError(t, err)
	defer rows.Close()

	var values []string
	for rows.Next() {
		var oj string
		require.NoError(t, rows.Scan(&oj))
		var out map[string]string
		require.NoError(t, json.Unmarshal([]byte(oj), &out))
		for _, v := range out {
			values = append(values, v)
		}
	}
	require.NoError(t, rows.Err())
	return values
}

// groundedIn 与 agent 的 grounding 同口径：数字原样出现在某个输出值里
// （种子数据不带千分位逗号，无需归一）。
func groundedIn(num string, outputValues []string) bool {
	for _, v := range outputValues {
		if strings.Contains(v, num) {
			return true
		}
	}
	return false
}
