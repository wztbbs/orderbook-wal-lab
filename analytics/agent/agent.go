package agent

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"orderbook-wal-lab/analytics/tools"
)

// askTimeout 是单次提问的总预算：LLM 调用（规划 ≤3 次 + 结论 1 次）与
// 工具执行共享这 60s，超时被 ctx 统一截断。
const askTimeout = 60 * time.Second

// Agent 串联完整问答链路：规划（含 repair）→ 降级模板 → 执行 → 结论 →
// grounding → 留痕。
type Agent struct {
	cat     *tools.Catalog
	llm     ChatClient
	tr      *tracer
	planner *Planner
	exec    *Executor
}

// NewAgent 构造 agent。db 是 analytics.db 的连接（trace 落库用），cat 是
// 工具目录，llm 是规划与结论模型（测试用 MockClient）。
func NewAgent(db *sql.DB, cat *tools.Catalog, llm ChatClient) *Agent {
	tr := &tracer{db: db}
	return &Agent{
		cat:     cat,
		llm:     llm,
		tr:      tr,
		planner: NewPlanner(cat, llm),
		exec:    NewExecutor(cat, tr),
	}
}

// Ask 回答一个自然语言分析问题，返回答案与 analysis_run 的 ID。
// 拒答不是错误：返回 (拒答文案, runID, nil)，trace 记 status='refused'。
func (a *Agent) Ask(ctx context.Context, question string) (answer string, runID int64, err error) {
	ctx, cancel := context.WithTimeout(ctx, askTimeout)
	defer cancel()

	runID, err = a.tr.startRun(question)
	if err != nil {
		return "", 0, fmt.Errorf("agent: trace start: %w", err)
	}

	// 1. 动态规划 → 2. 降级模板 → 3. 拒答
	plan, perr := a.planner.Plan(ctx, question)
	if perr != nil {
		fb, ok := fallbackTemplate(question, time.Now().UTC())
		if !ok {
			answer := "这个问题我暂时无法可靠回答。目前我支持针对具体市场的指标变化分析，" +
				"例如「昨天 BTC-USDT 成交量为什么下降」「过去24小时 ETH-USDT 撤单是不是异常」。" +
				"请带上市场与时间范围再试。"
			// 留痕失败不遮蔽主流程结论
			_ = a.tr.finishRun(runID, "", "refused", answer)
			return answer, runID, nil
		}
		plan = fb
	}
	planJSON, _ := json.Marshal(plan)

	// 执行（逐步留痕 step_run）
	outputs, err := a.exec.Execute(ctx, runID, plan)
	if err != nil {
		_ = a.tr.finishRun(runID, string(planJSON), "exec_failed", err.Error())
		return "", runID, err
	}

	// 结论生成（预算内的最后一次 LLM 调用）：prompt 只带查询结果，
	// 规则上禁止 LLM 引入任何新数字
	conclusion, err := a.llm.Chat(ctx, conclusionSystemPrompt, conclusionUserPrompt(question, outputs))
	if err != nil {
		_ = a.tr.finishRun(runID, string(planJSON), "llm_failed", err.Error())
		return "", runID, fmt.Errorf("agent: conclusion: %w", err)
	}

	answer, ungrounded := Ground(conclusion, outputs)
	status := "ok"
	if len(ungrounded) > 0 {
		status = "ok_with_ungrounded"
	}
	_ = a.tr.finishRun(runID, string(planJSON), status, answer)
	return answer, runID, nil
}

// conclusionSystemPrompt 约束结论撰写：只许引用给定数据里的数字。
const conclusionSystemPrompt = `你是交易数据分析师。根据用户的问题和各步骤的查询结果撰写结论。

纪律（违反即视为错误结论）：
- 只允许引用给定查询结果中出现过的数字，原样照抄；禁止自行计算、换算、估算或引入任何新数字
- 先直接回答问题，再列支撑数据并注明来自哪个步骤（如 S1）
- pct_change 字段已是百分数；比率为空串表示分母为 0、指标不可用，如实说明
- 数据不足以回答时，明确说明缺什么数据，不要硬答`

// conclusionUserPrompt 把问题与全部步骤输出带给结论模型。
func conclusionUserPrompt(question string, outputs map[string]map[string]string) string {
	var b strings.Builder
	b.WriteString("问题：")
	b.WriteString(question)
	b.WriteString("\n\n各步骤查询结果（JSON）：\n")
	// 键序固定，保证 prompt 可复现
	keys := make([]string, 0, len(outputs))
	for k := range outputs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v, _ := json.Marshal(outputs[k])
		fmt.Fprintf(&b, "%s: %s\n", k, v)
	}
	return b.String()
}
