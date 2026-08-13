package agents

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/quagmt/udecimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/orderlog"
	"orderbook-wal-lab/persistence"
)

// stubLLM returns scripted replies in order, recording the conversations it saw.
type stubLLM struct {
	replies []string
	calls   int
	seen    [][]Message
}

func (s *stubLLM) Chat(ctx context.Context, messages []Message) (string, error) {
	s.seen = append(s.seen, messages)
	if s.calls >= len(s.replies) {
		return `{"action": "final", "answer": "fallback"}`, nil
	}
	reply := s.replies[s.calls]
	s.calls++
	return reply, nil
}

// alwaysToolLLM keeps calling a tool forever, for the max-steps test.
type alwaysToolLLM struct{}

func (alwaysToolLLM) Chat(ctx context.Context, messages []Message) (string, error) {
	return `{"action": "tool", "tool": "get_order", "args": {"order_id": "m1"}}`, nil
}

func newTestStore(t *testing.T) *persistence.OrderStore {
	t.Helper()
	store, err := persistence.NewOrderStore(filepath.Join(t.TempDir(), "orders.db"))
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })

	ts := int64(1_700_000_000_000_000_000)
	store.Publish([]*orderlog.OrderBookLog{
		orderlog.NewOpenLog(1, "BTC-USDT", "m1", 100, common.Sell, udecimal.MustParse("30000"), udecimal.MustParse("10"), common.Limit, ts),
	})
	return store
}

func TestAgentAsk_ToolThenFinal(t *testing.T) {
	store := newTestStore(t)
	llm := &stubLLM{replies: []string{
		// Step 1: call find_orders
		`{"action": "tool", "tool": "find_orders", "args": {"user_id": 100}}`,
		// Step 2: call get_order, wrapped in a code fence to test tolerance
		"```json\n{\"action\": \"tool\", \"tool\": \"get_order\", \"args\": {\"order_id\": \"m1\"}}\n```",
		// Step 3: final answer
		`{"action": "final", "answer": "您的订单剩余10个未成交，仍挂在簿上。"}`,
	}}
	agent := NewAgent(llm, store)

	answer, err := agent.Ask(context.Background(), "我的订单为什么没成交？")
	require.NoError(t, err)
	assert.Equal(t, "您的订单剩余10个未成交，仍挂在簿上。", answer)
	assert.Equal(t, 3, llm.calls)

	// The second call must carry the find_orders result in the conversation.
	var sawToolResult bool
	for _, m := range llm.seen[1] {
		if m.Role == "user" && strings.Contains(m.Content, "find_orders 返回") && strings.Contains(m.Content, `"order_id":"m1"`) {
			sawToolResult = true
		}
	}
	assert.True(t, sawToolResult, "tool result should be fed back into context")
}

func TestAgentAsk_UnknownToolRecovers(t *testing.T) {
	store := newTestStore(t)
	llm := &stubLLM{replies: []string{
		`{"action": "tool", "tool": "no_such_tool", "args": {}}`,
		`not json at all`,
		`{"action": "final", "answer": "恢复成功"}`,
	}}
	agent := NewAgent(llm, store)

	answer, err := agent.Ask(context.Background(), "test")
	require.NoError(t, err)
	assert.Equal(t, "恢复成功", answer)
	assert.Equal(t, 3, llm.calls)
}

func TestAgentAsk_MaxSteps(t *testing.T) {
	store := newTestStore(t)
	agent := NewAgent(alwaysToolLLM{}, store)
	agent.maxSteps = 3

	_, err := agent.Ask(context.Background(), "test")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "max steps")
}

func TestParseStep(t *testing.T) {
	st, err := parseStep("让我想想...\n{\"action\": \"final\", \"answer\": \"ok\"}\n希望有帮助")
	require.NoError(t, err)
	assert.Equal(t, "final", st.Action)
	assert.Equal(t, "ok", st.Answer)

	_, err = parseStep("no json here")
	require.Error(t, err)
}
