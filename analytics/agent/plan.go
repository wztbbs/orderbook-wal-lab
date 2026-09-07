package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"orderbook-wal-lab/analytics/tools"
)

// 预算钢印（结构性保证，不靠 LLM 自觉）：
// MaxPlanNodes 限制单计划节点数；LLM 调用上限 4 由流程结构保证
// （Planner 1 次规划 + 最多 2 次 repair，Ask 1 次结论）。
const MaxPlanNodes = 12

// ErrPlanFailed 表示规划（含 repair）最终失败，调用方应走降级链。
var ErrPlanFailed = errors.New("agent: plan generation failed")

// PlanStep 是执行计划的一个节点。Params 的值里可以用 {{S<id>.<field>}}
// 引用先序依赖步骤的输出字段——数字以引用传递，LLM 不抄数字。
type PlanStep struct {
	ID        string            `json:"id"`
	Tool      string            `json:"tool"`
	Params    map[string]string `json:"params"`
	DependsOn []string          `json:"depends_on,omitempty"`
}

var (
	stepIDRe = regexp.MustCompile(`^S[1-9][0-9]*$`)
	// refRe 匹配参数值中的输出引用 {{S1.field}}。
	refRe = regexp.MustCompile(`\{\{(S\d+)\.([A-Za-z0-9_]+)\}\}`)
)

// Validate 对 LLM 产出的计划做确定性校验——这是"LLM 只有提案权"的落实点：
// 计划再漂亮，过不了校验就不执行。校验项：ID 形如 S<number> 且唯一、
// 工具在目录白名单内、必填参数齐全、依赖存在且无环（Kahn）、输出引用
// 必须指向本步骤的（传递）依赖、节点数不超过预算。
func Validate(cat *tools.Catalog, p []PlanStep) error {
	if len(p) == 0 {
		return errors.New("agent: plan is empty")
	}
	if len(p) > MaxPlanNodes {
		return fmt.Errorf("agent: plan has %d nodes, budget is %d", len(p), MaxPlanNodes)
	}

	idx := make(map[string]int, len(p))
	for i, s := range p {
		if !stepIDRe.MatchString(s.ID) {
			return fmt.Errorf("agent: step id %q must match S<number>", s.ID)
		}
		if _, dup := idx[s.ID]; dup {
			return fmt.Errorf("agent: duplicate step id %q", s.ID)
		}
		idx[s.ID] = i
	}

	for _, s := range p {
		tool, ok := cat.Get(s.Tool)
		if !ok {
			return fmt.Errorf("agent: step %s: unknown tool %q", s.ID, s.Tool)
		}
		for _, pd := range tool.Params {
			if pd.Required {
				if _, ok := s.Params[pd.Name]; !ok {
					return fmt.Errorf("agent: step %s: missing required param %q", s.ID, pd.Name)
				}
			}
		}
		for _, d := range s.DependsOn {
			if _, ok := idx[d]; !ok {
				return fmt.Errorf("agent: step %s: unknown dependency %q", s.ID, d)
			}
		}
	}

	if _, err := topoLayers(p); err != nil {
		return err
	}

	// 引用合法性：{{Sx.field}} 的 Sx 必须在本步骤的传递依赖闭包内。
	// 这样执行期按拓扑序走到本步骤时，被引用的输出一定已经算出来。
	for i, s := range p {
		closure := depClosure(p, idx, i)
		for name, v := range s.Params {
			for _, m := range refRe.FindAllStringSubmatch(v, -1) {
				if !closure[m[1]] {
					return fmt.Errorf("agent: step %s param %q references %s, which is not a (transitive) dependency", s.ID, name, m[0])
				}
			}
		}
	}
	return nil
}

// depClosure 返回第 start 步的传递依赖集合。
func depClosure(p []PlanStep, idx map[string]int, start int) map[string]bool {
	out := make(map[string]bool)
	var walk func(i int)
	walk = func(i int) {
		for _, d := range p[i].DependsOn {
			if !out[d] {
				out[d] = true
				walk(idx[d])
			}
		}
	}
	walk(start)
	return out
}

// ---------------------------------------------------------------------------
// Planner：LLM 提案 + 代码校验 + repair 回环
// ---------------------------------------------------------------------------

// Planner 用 LLM 生成执行计划：system prompt 携带工具目录（agent 规划的
// 唯一能力供给）与输出契约，LLM 只许输出 JSON 数组；产物过 Validate，
// 不过则把错误明细连同原计划喂回 repair，最多 2 次。
type Planner struct {
	cat *tools.Catalog
	llm ChatClient
}

// NewPlanner 构造规划器。
func NewPlanner(cat *tools.Catalog, llm ChatClient) *Planner {
	return &Planner{cat: cat, llm: llm}
}

// Plan 生成并校验执行计划。repair 耗尽后返回 ErrPlanFailed（包装最后一次
// 校验/解析错误），由调用方决定降级。
func (p *Planner) Plan(ctx context.Context, question string) ([]PlanStep, error) {
	system := buildPlanSystemPrompt(p.cat)

	resp, err := p.llm.Chat(ctx, system, question)
	if err != nil {
		return nil, fmt.Errorf("%w: llm: %v", ErrPlanFailed, err)
	}
	plan, verr := p.parseAndValidate(resp)

	// repair 回环：把校验错误明细喂回去，让 LLM 修正而非重来
	for attempt := 0; verr != nil && attempt < 2; attempt++ {
		repairUser := fmt.Sprintf("问题：%s\n\n你上次给出的计划：\n%s\n\n校验未通过：%s\n\n请修正后重新输出，只输出 JSON 数组。",
			question, resp, verr)
		resp, err = p.llm.Chat(ctx, system, repairUser)
		if err != nil {
			return nil, fmt.Errorf("%w: llm repair: %v", ErrPlanFailed, err)
		}
		plan, verr = p.parseAndValidate(resp)
	}
	if verr != nil {
		return nil, fmt.Errorf("%w: %v", ErrPlanFailed, verr)
	}
	return plan, nil
}

func (p *Planner) parseAndValidate(resp string) ([]PlanStep, error) {
	plan, err := parsePlanJSON(resp)
	if err != nil {
		return nil, err
	}
	if err := Validate(p.cat, plan); err != nil {
		return nil, err
	}
	return plan, nil
}

// parsePlanJSON 从 LLM 应答中解析计划：容忍 ```json 围栏与围栏外的废话，
// 取第一个 [ 到最后一个 ] 之间的内容。
func parsePlanJSON(resp string) ([]PlanStep, error) {
	i := strings.Index(resp, "[")
	j := strings.LastIndex(resp, "]")
	if i < 0 || j < i {
		return nil, fmt.Errorf("agent: plan response is not a JSON array: %q", truncate(resp, 120))
	}
	var plan []PlanStep
	if err := json.Unmarshal([]byte(resp[i:j+1]), &plan); err != nil {
		return nil, fmt.Errorf("agent: plan JSON decode: %w", err)
	}
	return plan, nil
}

// buildPlanSystemPrompt 拼规划 system prompt：工具目录（名称/描述/参数/必填）
// + 输出契约。目录由代码生成，LLM 只能见到这份白名单。
func buildPlanSystemPrompt(cat *tools.Catalog) string {
	var b strings.Builder
	b.WriteString("你是交易数据分析 agent 的规划器。你的唯一职责：根据用户问题，从下面的工具目录中选择工具并编排成执行计划。\n\n")
	b.WriteString("## 工具目录（白名单，禁止使用目录外的任何工具或编造数据）\n\n")
	for _, t := range cat.List() {
		fmt.Fprintf(&b, "### %s\n%s\n参数：\n", t.Name, t.Description)
		for _, p := range t.Params {
			req := "可选"
			if p.Required {
				req = "必填"
			}
			fmt.Fprintf(&b, "- %s（%s，%s）：%s\n", p.Name, p.Type, req, p.Description)
		}
		b.WriteString("\n")
	}
	b.WriteString(`## 输出契约
- 只输出一个 JSON 数组，不要输出任何解释文字，不要使用 markdown 代码围栏
- 数组元素形如 {"id":"S1","tool":"工具名","params":{"参数名":"参数值"},"depends_on":["S0"]}
- id 依次为 S1、S2、S3...；depends_on 列出本步骤依赖的先序步骤 id（无依赖可省略）
- 需要把某步骤的输出作为后续步骤参数时，参数值写 {{S<id>.<输出字段名>}}，并在 depends_on 中声明该步骤；禁止把数字直接抄进参数
- 步骤总数不超过 12
- 所有时间窗参数一律用 Unix 秒，左闭右开 [start, end)
- 如果目录中的工具无法回答该问题，输出空数组 []`)
	return b.String()
}

// ---------------------------------------------------------------------------
// 降级模板：scene-A（指标变化归因）
// ---------------------------------------------------------------------------

// marketRe 从问题中提取市场 ID（如 BTC-USDT）。
var marketRe = regexp.MustCompile(`\b[A-Z0-9]{2,10}-[A-Z0-9]{2,10}\b`)

// fallbackTemplate 是动态规划失败后的降级路径：仅当问题能解析出市场与
// 时间窗（"昨天"=前一自然日 UTC，"过去24小时"/"近24小时"=now-24h 起）时，
// 生成固定的 scene-A 三步模板（确认变化 → 因子分解 → top 下钻）。
// 解析不了就返回 false，再往下是明确拒答——模板也不能硬答。
func fallbackTemplate(question string, now time.Time) ([]PlanStep, bool) {
	market := marketRe.FindString(question)
	if market == "" {
		return nil, false
	}

	var t1Start, t1End int64
	switch {
	case strings.Contains(question, "昨天"):
		today0 := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
		t1Start = today0.Add(-24 * time.Hour).Unix()
		t1End = today0.Unix()
	case strings.Contains(question, "过去24小时"), strings.Contains(question, "过去 24 小时"),
		strings.Contains(question, "近24小时"), strings.Contains(question, "近 24 小时"):
		t1End = now.Unix()
		t1Start = t1End - 24*3600
	default:
		return nil, false
	}
	// 上期：与本等等长的前一个窗口
	length := t1End - t1Start
	t2Start, t2End := t1Start-length, t1Start

	// 指标粗解析：决定 confirm 与 drilldown 的维度
	metric := "volume"
	drill := "volume"
	switch {
	case strings.Contains(question, "撤单"):
		metric, drill = "cancels", "cancels"
	case strings.Contains(question, "挂单"), strings.Contains(question, "报单"):
		metric = "opens"
	case strings.Contains(question, "活跃"):
		metric = "active_users"
	case strings.Contains(question, "笔数"):
		metric = "trades"
	}

	i2s := strconv.FormatInt
	return []PlanStep{
		{
			ID:   "S1",
			Tool: "confirm_metric_change",
			Params: map[string]string{
				"market": market, "metric": metric,
				"t1_start": i2s(t1Start, 10), "t1_end": i2s(t1End, 10),
				"t2_start": i2s(t2Start, 10), "t2_end": i2s(t2End, 10),
			},
		},
		{
			ID:   "S2",
			Tool: "factor_decompose",
			Params: map[string]string{
				"market":   market,
				"t1_start": i2s(t1Start, 10), "t1_end": i2s(t1End, 10),
				"t2_start": i2s(t2Start, 10), "t2_end": i2s(t2End, 10),
			},
			DependsOn: []string{"S1"},
		},
		{
			ID:   "S3",
			Tool: "top_drilldown",
			Params: map[string]string{
				"market": market, "metric": drill,
				"t_start": i2s(t1Start, 10), "t_end": i2s(t1End, 10), "n": "5",
			},
			DependsOn: []string{"S2"},
		},
	}, true
}
