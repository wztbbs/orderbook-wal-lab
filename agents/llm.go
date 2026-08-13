// Package agents implements an LLM-based customer-support agent that answers
// questions like "为什么我的下午3点的订单没有完全成交" by reasoning over the
// order store with a ReAct-style tool-use loop.
package agents

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	// defaultBaseURL is Alibaba Bailian's DashScope OpenAI-compatible endpoint.
	defaultBaseURL = "https://dashscope.aliyuncs.com/compatible-mode"
	defaultModel   = "qwen-plus"
)

// Message is one chat message.
type Message struct {
	Role    string `json:"role"` // system / user / assistant
	Content string `json:"content"`
}

// Chatter is the LLM abstraction the agent loop depends on.
type Chatter interface {
	Chat(ctx context.Context, messages []Message) (string, error)
}

// Client is an Alibaba Bailian (Qwen) chat client using the DashScope
// OpenAI-compatible mode.
type Client struct {
	baseURL string
	apiKey  string
	model   string
	http    *http.Client
}

// NewClientFromEnv creates a Client configured via environment variables:
//   - BAILIAN_API_KEY  (required)
//   - BAILIAN_BASE_URL (optional, defaults to DashScope compatible-mode)
//   - BAILIAN_MODEL    (optional, defaults to qwen-plus)
func NewClientFromEnv() (*Client, error) {
	apiKey := os.Getenv("BAILIAN_API_KEY")
	if apiKey == "" {
		return nil, fmt.Errorf("BAILIAN_API_KEY is not set")
	}
	baseURL := os.Getenv("BAILIAN_BASE_URL")
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	model := os.Getenv("BAILIAN_MODEL")
	if model == "" {
		model = defaultModel
	}
	return &Client{
		baseURL: strings.TrimSuffix(baseURL, "/"),
		apiKey:  apiKey,
		model:   model,
		http:    &http.Client{Timeout: 60 * time.Second},
	}, nil
}

type chatRequest struct {
	Model       string    `json:"model"`
	Messages    []Message `json:"messages"`
	Temperature float64   `json:"temperature"`
}

type chatResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

// Chat sends the conversation to the model and returns the assistant's reply.
func (c *Client) Chat(ctx context.Context, messages []Message) (string, error) {
	body, err := json.Marshal(chatRequest{Model: c.model, Messages: messages, Temperature: 0.3})
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("bailian api call failed: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("bailian api error: %s %s", resp.Status, string(respBody))
	}

	var parsed chatResponse
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return "", fmt.Errorf("bailian api returned invalid json: %w", err)
	}
	if len(parsed.Choices) == 0 || parsed.Choices[0].Message.Content == "" {
		return "", fmt.Errorf("bailian api returned no content: %s", string(respBody))
	}
	return strings.TrimSpace(parsed.Choices[0].Message.Content), nil
}
