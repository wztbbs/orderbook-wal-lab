package store

import (
	"testing"

	"github.com/quagmt/udecimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"orderbook-wal-lab/analytics"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
)

// ev 构造一个最小分析事件（影子簿单测不校验 seq/hash，只需类型与条款字段）。
func ev(t protocol.LogType, marketID, orderID string, side common.Side, price, size udecimal.Decimal) analytics.Event {
	return analytics.Event{
		Type: t, MarketID: marketID, OrderID: orderID, Side: side, Price: price, Size: size,
	}
}

// TestShadowBookPartialMatch：部分成交只减 maker 余量，簿上保留残余。
func TestShadowBookPartialMatch(t *testing.T) {
	b := newShadowBook()
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s1", common.Sell, dec(100), dec(10)))

	m := ev(protocol.LogTypeMatch, "BTC-USDT", "b1", common.Buy, dec(100), dec(4))
	m.MakerOrderID = "s1"
	b.onMatch(m)

	require.Contains(t, b.orders, "s1")
	assert.Equal(t, "6", b.orders["s1"].remaining.String())

	// 吃光后删单
	m2 := ev(protocol.LogTypeMatch, "BTC-USDT", "b2", common.Buy, dec(100), dec(6))
	m2.MakerOrderID = "s1"
	b.onMatch(m2)
	assert.NotContains(t, b.orders, "s1")
}

// TestShadowBookAmend：amend 用新价新剩余量整体覆盖（Size 是新剩余量）。
func TestShadowBookAmend(t *testing.T) {
	b := newShadowBook()
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s1", common.Sell, dec(100), dec(10)))
	b.onAmend(ev(protocol.LogTypeAmend, "BTC-USDT", "s1", common.Sell, dec(101), dec(3)))

	o := b.orders["s1"]
	assert.Equal(t, "101", o.price.String())
	assert.Equal(t, "3", o.remaining.String())
}

// TestShadowBookCancel：cancel 删单；对不存在的单幂等。
func TestShadowBookCancel(t *testing.T) {
	b := newShadowBook()
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s1", common.Sell, dec(100), dec(10)))
	b.onCancel(ev(protocol.LogTypeCancel, "BTC-USDT", "s1", common.Sell, dec(100), dec(10)))
	assert.Empty(t, b.orders)

	b.onCancel(ev(protocol.LogTypeCancel, "BTC-USDT", "ghost", common.Sell, dec(100), dec(1)))
	assert.Empty(t, b.orders)
}

// TestShadowBookSnapshot：空簿/单边簿不出快照；双边簿聚合出 best、spread
// 与深度带。
func TestShadowBookSnapshot(t *testing.T) {
	b := newShadowBook()
	_, ok := b.snapshot()
	assert.False(t, ok, "empty book must not snapshot")

	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "b1", common.Buy, dec(99), dec(1)))
	_, ok = b.snapshot()
	assert.False(t, ok, "one-sided book has no mid, must not snapshot")

	// mid = (99.95+100.05)/2 = 100，spread = 0.1/100*10000 = 10bps
	b = newShadowBook()
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "b1", common.Buy, udecimal.MustFromInt64(9995, 2), dec(1)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "b2", common.Buy, udecimal.MustFromInt64(9992, 2), dec(2)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "b3", common.Buy, udecimal.MustFromInt64(999, 1), dec(3)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "b4", common.Buy, udecimal.MustFromInt64(995, 1), dec(4)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "b5", common.Buy, udecimal.MustFromInt64(989, 1), dec(5)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s1", common.Sell, udecimal.MustFromInt64(10005, 2), dec(3)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s2", common.Sell, udecimal.MustFromInt64(10008, 2), dec(4)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s3", common.Sell, udecimal.MustFromInt64(1001, 1), dec(5)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s4", common.Sell, udecimal.MustFromInt64(1005, 1), dec(6)))
	b.onOpen(ev(protocol.LogTypeOpen, "BTC-USDT", "s5", common.Sell, udecimal.MustFromInt64(1015, 1), dec(7)))

	snap, ok := b.snapshot()
	require.True(t, ok)
	assert.Equal(t, "99.95", snap.bestBid.String())
	assert.Equal(t, "100.05", snap.bestAsk.String())
	assert.Equal(t, "10", snap.spreadBps.String())
	// ±10bps 带 [99.9, 100.1]（含边界），±100bps 带 [99, 101]
	assert.Equal(t, "6", snap.bidDepth10.String())
	assert.Equal(t, "12", snap.askDepth10.String())
	assert.Equal(t, "10", snap.bidDepth100.String())
	assert.Equal(t, "18", snap.askDepth100.String())

	// 撤掉 best ask 后 best ask 变 100.08，mid/spread 跟着变
	b.onCancel(ev(protocol.LogTypeCancel, "BTC-USDT", "s1", common.Sell, udecimal.MustFromInt64(10005, 2), dec(3)))
	snap, ok = b.snapshot()
	require.True(t, ok)
	assert.Equal(t, "100.08", snap.bestAsk.String())
	assert.Equal(t, "9", snap.askDepth10.String()) // 100.08/4 + 100.10/5
}
