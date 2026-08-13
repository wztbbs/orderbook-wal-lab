package agents

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"orderbook-wal-lab/persistence"
)

// defaultMaxSteps bounds the ReAct loop so a confused model cannot spin forever.
const defaultMaxSteps = 8

// Agent answers order-related questions with a ReAct-style loop:
// the LLM either calls a tool or produces the final answer at each step.
type Agent struct {
	llm      Chatter
	tools    map[string]Tool
	toolList []Tool
	maxSteps int
}

// NewAgent wires the LLM and the six order-query tools into an Agent.
func NewAgent(llm Chatter, store *persistence.OrderStore) *Agent {
	tools := orderTools(store)
	a := &Agent{llm: llm, tools: make(map[string]Tool, len(tools)), toolList: tools, maxSteps: defaultMaxSteps}
	for _, t := range tools {
		a.tools[t.Name] = t
	}
	return a
}

// step is the LLM's one-step output: either a tool call or the final answer.
type step struct {
	Action string          `json:"action"` // "tool" or "final"
	Tool   string          `json:"tool"`
	Args   json.RawMessage `json:"args"`
	Answer string          `json:"answer"`
}

// Ask runs the ReAct loop for one user question and returns the final answer.
func (a *Agent) Ask(ctx context.Context, question string) (string, error) {
	messages := []Message{
		{Role: "system", Content: a.systemPrompt()},
		{Role: "user", Content: question},
	}

	for i := 0; i < a.maxSteps; i++ {
		reply, err := a.llm.Chat(ctx, messages)
		if err != nil {
			return "", err
		}
		messages = append(messages, Message{Role: "assistant", Content: reply})

		st, err := parseStep(reply)
		if err != nil {
			// Malformed output: feed the error back and let the model retry.
			messages = append(messages, Message{Role: "user", Content: "输出格式错误：" + err.Error() + "。请重新只输出一个 JSON 对象。"})
			continue
		}

		switch st.Action {
		case "final":
			if st.Answer == "" {
				return "", fmt.Errorf("llm returned empty final answer")
			}
			return st.Answer, nil

		case "tool":
			tool, ok := a.tools[st.Tool]
			if !ok {
				messages = append(messages, Message{Role: "user", Content: fmt.Sprintf("工具 %q 不存在，可用工具见系统提示。请重新选择。", st.Tool)})
				continue
			}
			if len(st.Args) == 0 {
				st.Args = json.RawMessage(`{}`)
			}
			result, err := tool.Run(ctx, st.Args)
			if err != nil {
				result = "工具执行出错: " + err.Error()
			}
			messages = append(messages, Message{Role: "user", Content: fmt.Sprintf("工具 %s 返回:\n%s", st.Tool, result)})

		default:
			messages = append(messages, Message{Role: "user", Content: fmt.Sprintf("未知 action %q，只能是 \"tool\" 或 \"final\"。请重新输出。", st.Action)})
		}
	}
	return "", fmt.Errorf("reached max steps (%d) without a final answer", a.maxSteps)
}

// parseStep extracts the step JSON from the LLM reply, tolerating markdown
// code fences and surrounding prose.
func parseStep(reply string) (*step, error) {
	s := strings.TrimSpace(reply)
	s = strings.TrimPrefix(s, "```json")
	s = strings.TrimPrefix(s, "```")
	s = strings.TrimSuffix(s, "```")
	s = strings.TrimSpace(s)

	// Tolerate prose around the JSON object.
	if start := strings.Index(s, "{"); start >= 0 {
		if end := strings.LastIndex(s, "}"); end > start {
			s = s[start : end+1]
		}
	}

	var st step
	if err := json.Unmarshal([]byte(s), &st); err != nil {
		return nil, fmt.Errorf("invalid json: %w", err)
	}
	return &st, nil
}

// systemPrompt renders the system prompt: domain glossary, attribution
// playbook, available tools, and the output protocol.
func (a *Agent) systemPrompt() string {
	var sb strings.Builder
	sb.WriteString(`你是交易系统的订单客服助手，负责回答用户关于订单状态的问题，例如"为什么我的下午3点的订单没有完全成交"。

# 输出协议（严格遵守）
每一步你必须且只能输出一个 JSON 对象，二选一，不要输出任何其他内容：
1. 调用工具: {"action": "tool", "tool": "<工具名>", "args": {...}}
2. 最终答案: {"action": "final", "answer": "<给用户的完整中文回答>"}

# 归因思路
1. 先用 find_orders 把用户的模糊描述（时间段、交易对）定位到 order_id。
2. 用 get_order 看当前快照：qty、filled_qty、remaining_qty、status。
3. 用 get_order_events 看状态流转时间线，重点看 reject 事件的 reason。
4. 需要时用 get_order_trades / get_market_trades 核实成交与价格触及情况。
5. 综合后给出最终答案：先说结论（为什么没完全成交），再列关键证据（时间、数量、原因）。

# 领域语义（本系统的规则）
- 订单状态 status: OPEN(挂在簿上未成交) / PARTIAL(部分成交仍挂着) / FILLED(全部成交) / CANCELED(已撤销) / REJECTED(被拒绝)。
- 事件 event_type: new(进簿) / match(成交) / cancel(撤销) / amend(改单) / reject(拒绝)。
- cancel 只有一个来源：用户主动撤单。
- reject 的 reason 含义：
  - no_liquidity: 对手盘没有可用流动性（IOC/FOK/市价单的未成交残余会以此收尾）
  - price_mismatch: IOC/FOK 限价不满足，无法继续成交
  - insufficient_size: FOK 无法一次性全部成交
  - post_only_match: PostOnly 单会立即成交，被挡回
  - duplicate_order_id: 订单号重复
  - order_not_found: 撤单/改单时找不到订单
  - market_suspended / market_halted: 市场暂停或停止交易
- IOC/FOK/市价单不进簿，没有 new 事件；它们的未成交残余以 reject 收尾。这类订单若 filled_qty>0 且 status=REJECTED，含义是"部分成交后剩余被拒"。
- 若限价单价格曾被触及（get_market_trades 有等于或优于限价的价格）、订单没有 reject/cancel、但成交为零或很少，最可能是同价位排队靠后（价格时间优先）——这种情况作为推断说明，不要断言。

# 可用工具
`)
	for _, t := range a.toolList {
		sb.WriteString("\n## " + t.Name + "\n" + t.Description + "\n")
	}
	return sb.String()
}
