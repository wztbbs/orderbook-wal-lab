package agent

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"orderbook-wal-lab/analytics/tools"
)

// testCatalog 只用于 Validate/Planner 测试：工具构造期不触库，nil db 安全。
func testCatalog() *tools.Catalog { return tools.NewCatalog(nil) }

func qualityStep(id string) PlanStep {
	return PlanStep{
		ID:   id,
		Tool: "book_quality_series",
		Params: map[string]string{
			"market": "BTC-USDT", "t_start": "1700000040", "t_end": "1700003640",
		},
	}
}

// TestValidateMatrix：校验矩阵——环、未知工具、缺必填、坏引用、引用非依赖
// 步骤、超节点数、ID 格式与重复。
func TestValidateMatrix(t *testing.T) {
	cat := testCatalog()

	t.Run("合法计划通过", func(t *testing.T) {
		s1 := qualityStep("S1")
		s2 := qualityStep("S2")
		s2.DependsOn = []string{"S1"}
		require.NoError(t, Validate(cat, []PlanStep{s1, s2}))
	})

	t.Run("空计划", func(t *testing.T) {
		assert.ErrorContains(t, Validate(cat, nil), "empty")
	})

	t.Run("依赖成环", func(t *testing.T) {
		s1, s2 := qualityStep("S1"), qualityStep("S2")
		s1.DependsOn = []string{"S2"}
		s2.DependsOn = []string{"S1"}
		assert.ErrorContains(t, Validate(cat, []PlanStep{s1, s2}), "cycle")
	})

	t.Run("未知工具", func(t *testing.T) {
		s := qualityStep("S1")
		s.Tool = "delete_everything"
		assert.ErrorContains(t, Validate(cat, []PlanStep{s}), "unknown tool")
	})

	t.Run("缺必填参数", func(t *testing.T) {
		s := qualityStep("S1")
		delete(s.Params, "t_start")
		assert.ErrorContains(t, Validate(cat, []PlanStep{s}), "missing required param")
	})

	t.Run("ID 格式", func(t *testing.T) {
		s := qualityStep("step1")
		assert.ErrorContains(t, Validate(cat, []PlanStep{s}), "S<number>")
	})

	t.Run("ID 重复", func(t *testing.T) {
		assert.ErrorContains(t, Validate(cat, []PlanStep{qualityStep("S1"), qualityStep("S1")}), "duplicate")
	})

	t.Run("依赖不存在", func(t *testing.T) {
		s := qualityStep("S1")
		s.DependsOn = []string{"S9"}
		assert.ErrorContains(t, Validate(cat, []PlanStep{s}), "unknown dependency")
	})

	t.Run("引用未声明依赖的步骤", func(t *testing.T) {
		s1, s2 := qualityStep("S1"), qualityStep("S2")
		s2.Params["market"] = "{{S1.market}}" // 引用了但没声明 depends_on
		assert.ErrorContains(t, Validate(cat, []PlanStep{s1, s2}), "not a (transitive) dependency")
	})

	t.Run("引用经传递依赖可达则通过", func(t *testing.T) {
		s1, s2, s3 := qualityStep("S1"), qualityStep("S2"), qualityStep("S3")
		s2.DependsOn = []string{"S1"}
		s3.DependsOn = []string{"S2"}
		s3.Params["market"] = "{{S1.market}}" // S1 在 S3 的传递闭包内
		require.NoError(t, Validate(cat, []PlanStep{s1, s2, s3}))
	})

	t.Run("超节点预算", func(t *testing.T) {
		plan := make([]PlanStep, MaxPlanNodes+1)
		for i := range plan {
			plan[i] = qualityStep(fmt.Sprintf("S%d", i+1))
		}
		assert.ErrorContains(t, Validate(cat, plan), "budget")
	})
}

// 合法的 confirm_metric_change 计划 JSON（窗口值无实际意义，不执行）。
const validPlanJSON = `[
  {"id":"S1","tool":"confirm_metric_change","params":{"market":"BTC-USDT","metric":"volume","t1_start":"1","t1_end":"2","t2_start":"0","t2_end":"1"}},
  {"id":"S2","tool":"factor_decompose","params":{"market":"BTC-USDT","t1_start":"1","t1_end":"2","t2_start":"0","t2_end":"1"},"depends_on":["S1"]}
]`

// TestPlannerHappyPath：Mock 一次应答即产出合法计划。
func TestPlannerHappyPath(t *testing.T) {
	calls := &[][]string{}
	llm := &MockClient{Responses: []string{validPlanJSON}, Calls: calls}
	p := NewPlanner(testCatalog(), llm)

	plan, err := p.Plan(context.Background(), "成交量为什么变？")
	require.NoError(t, err)
	require.Len(t, plan, 2)
	assert.Equal(t, "confirm_metric_change", plan[0].Tool)
	assert.Equal(t, []string{"S1"}, plan[1].DependsOn)
	require.Len(t, *calls, 1)
	assert.Contains(t, (*calls)[0][0], "工具目录") // system prompt 携带目录
	assert.Equal(t, "成交量为什么变？", (*calls)[0][1])
}

// TestPlannerRepair：第一次给出坏计划（未知工具），repair 后第二次合法。
func TestPlannerRepair(t *testing.T) {
	calls := &[][]string{}
	llm := &MockClient{Responses: []string{
		`[{"id":"S1","tool":"hack_db","params":{}}]`,
		"```json\n" + validPlanJSON + "\n```", // 围栏也容忍
	}, Calls: calls}
	p := NewPlanner(testCatalog(), llm)

	plan, err := p.Plan(context.Background(), "q")
	require.NoError(t, err)
	require.Len(t, plan, 2)
	require.Len(t, *calls, 2)
	// repair 请求带上了校验错误明细
	assert.Contains(t, (*calls)[1][1], "unknown tool")
}

// TestPlannerRepairExhausted：三次都坏 → ErrPlanFailed（1 规划 + 2 repair 的
// 预算耗尽）。
func TestPlannerRepairExhausted(t *testing.T) {
	calls := &[][]string{}
	llm := &MockClient{Responses: []string{"not json", "[]", `[{"id":"S1","tool":"nope","params":{}}]`}, Calls: calls}
	p := NewPlanner(testCatalog(), llm)

	_, err := p.Plan(context.Background(), "q")
	assert.ErrorIs(t, err, ErrPlanFailed)
	assert.Len(t, *calls, 3)
}

// TestFallbackTemplate：问题可解析出市场与时间窗时生成 scene-A 三步模板。
func TestFallbackTemplate(t *testing.T) {
	now := time.Date(2026, 9, 3, 15, 30, 0, 0, time.UTC)

	plan, ok := fallbackTemplate("昨天 BTC-USDT 成交量为什么下降？", now)
	require.True(t, ok)
	require.Len(t, plan, 3)
	assert.Equal(t, "confirm_metric_change", plan[0].Tool)
	assert.Equal(t, "factor_decompose", plan[1].Tool)
	assert.Equal(t, "top_drilldown", plan[2].Tool)
	assert.Equal(t, "BTC-USDT", plan[0].Params["market"])
	assert.Equal(t, "volume", plan[0].Params["metric"])

	// 昨天 = 前一自然日 UTC [09-02 00:00, 09-03 00:00)，上期再往前推一天
	today0 := time.Date(2026, 9, 3, 0, 0, 0, 0, time.UTC)
	assert.Equal(t, fmt.Sprintf("%d", today0.Add(-24*time.Hour).Unix()), plan[0].Params["t1_start"])
	assert.Equal(t, fmt.Sprintf("%d", today0.Unix()), plan[0].Params["t1_end"])
	assert.Equal(t, fmt.Sprintf("%d", today0.Add(-48*time.Hour).Unix()), plan[0].Params["t2_start"])

	// 模板必须过自己人的 Validate
	require.NoError(t, Validate(testCatalog(), plan))

	// 撤单问题 → cancels 维度贯穿 confirm 与 drilldown
	plan, ok = fallbackTemplate("过去24小时 ETH-USDT 撤单为什么这么高？", now)
	require.True(t, ok)
	assert.Equal(t, "ETH-USDT", plan[0].Params["market"])
	assert.Equal(t, "cancels", plan[0].Params["metric"])
	assert.Equal(t, "cancels", plan[2].Params["metric"])
	assert.Equal(t, fmt.Sprintf("%d", now.Unix()), plan[0].Params["t1_end"])

	// 无市场 / 无时间窗 → 不适用
	_, ok = fallbackTemplate("今天大盘怎么样？", now)
	assert.False(t, ok)
	_, ok = fallbackTemplate("BTC-USDT 怎么样？", now)
	assert.False(t, ok)
}
