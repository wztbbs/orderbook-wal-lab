// Package agent 是 analytics 的编排层：把自然语言问题变成工具调用计划并执行，
// 最后产出可接地的结论。
//
// 设计纪律：
//   - LLM 只有提案权，代码拥有执行权：plan 由 LLM 产出 JSON，但必须过确定性
//     Validate（工具白名单、DAG 无环、必填参数、引用指向先序依赖、节点数上限），
//     执行由代码按拓扑分层完成；
//   - 数字永不经 LLM 的手：步骤间用 {{S1.field}} 引用传递，结论里的每个数字
//     必须能追溯回某步查询结果（grounding），否则附加警告段；
//   - 预算钢印：计划节点 ≤ 12，LLM 调用 ≤ 4（1 次规划 + ≤2 次修复 + 1 次结论），
//     单次提问总超时 60s——预算是结构性保证，不靠 LLM 自觉；
//   - 降级链：动态规划失败 → 内置 scene-A 模板（问题可解析出市场与时间窗才可用）
//     → 仍不适用则明确拒答，绝不硬答；
//   - 全链路留痕：analysis_run / step_run 记录每次提问与每一步执行。
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

// ChatClient 是 LLM 的最小抽象：system + user 进，文本出。
// 测试用 MockClient，生产用 OpenAIClient，两者可互换。
type ChatClient interface {
	Chat(ctx context.Context, system, user string) (string, error)
}

// ---------------------------------------------------------------------------
// OpenAI 兼容客户端（标准库 net/http 直连，不引第三方 SDK）
// ---------------------------------------------------------------------------

const (
	defaultLLMBaseURL = "https://api.openai.com"
	defaultLLMModel   = "gpt-4o-mini"
	// llmHTTPTimeout 留出 60s 提问预算的余量给编排与落库。
	llmHTTPTimeout = 55 * time.Second
)

// OpenAIClient 直连 OpenAI 兼容协议的 /v1/chat/completions。
// 配置走 env：ANALYTICS_LLM_BASE_URL / ANALYTICS_LLM_API_KEY / ANALYTICS_LLM_MODEL。
type OpenAIClient struct {
	baseURL string
	apiKey  string
	model   string
	http    *http.Client
}

// NewOpenAIClient 从 env 构造客户端。
func NewOpenAIClient() *OpenAIClient {
	base := os.Getenv("ANALYTICS_LLM_BASE_URL")
	if base == "" {
		base = defaultLLMBaseURL
	}
	model := os.Getenv("ANALYTICS_LLM_MODEL")
	if model == "" {
		model = defaultLLMModel
	}
	return &OpenAIClient{
		baseURL: base,
		apiKey:  os.Getenv("ANALYTICS_LLM_API_KEY"),
		model:   model,
		http:    &http.Client{Timeout: llmHTTPTimeout},
	}
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatRequest struct {
	Model       string        `json:"model"`
	Temperature float64       `json:"temperature"` // 0：规划与结论都要确定性，不要采样
	Messages    []chatMessage `json:"messages"`
}

type chatResponse struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

// Chat 发起一次对话补全。API_KEY 未配置时返回明确错误（离线/测试场景应改用
// MockClient），避免把 401 包装成难以理解的上游错误。
func (c *OpenAIClient) Chat(ctx context.Context, system, user string) (string, error) {
	if c.apiKey == "" {
		return "", errors.New("agent: ANALYTICS_LLM_API_KEY 未配置；离线/测试场景请使用 MockClient")
	}

	body, err := json.Marshal(chatRequest{
		Model:       c.model,
		Temperature: 0,
		Messages: []chatMessage{
			{Role: "system", Content: system},
			{Role: "user", Content: user},
		},
	})
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("agent: llm http %d: %s", resp.StatusCode, truncate(string(raw), 200))
	}

	var parsed chatResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", fmt.Errorf("agent: llm response decode: %w", err)
	}
	if parsed.Error != nil {
		return "", fmt.Errorf("agent: llm error: %s", parsed.Error.Message)
	}
	if len(parsed.Choices) == 0 {
		return "", errors.New("agent: llm returned no choices")
	}
	return parsed.Choices[0].Message.Content, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// ---------------------------------------------------------------------------
// Mock 客户端：脚本化应答，测试默认，不触网
// ---------------------------------------------------------------------------

// MockClient 按调用顺序弹出 Responses 中的应答，并把每次调用的
// (system, user) 记录到 Calls 供断言。弹尽返回错误。
type MockClient struct {
	Responses []string
	Calls     *[][]string // 每次调用追加 []string{system, user}
}

// Chat 弹出下一条脚本化应答。
func (m *MockClient) Chat(ctx context.Context, system, user string) (string, error) {
	if m.Calls != nil {
		*m.Calls = append(*m.Calls, []string{system, user})
	}
	if len(m.Responses) == 0 {
		return "", errors.New("agent: mock client: no scripted response left")
	}
	r := m.Responses[0]
	m.Responses = m.Responses[1:]
	return r, nil
}
