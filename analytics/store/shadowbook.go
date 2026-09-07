package store

import (
	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/analytics"
	"orderbook-wal-lab/common"
)

// shadowOrder 是影子订单簿里一张挂单的最小状态。
type shadowOrder struct {
	side      common.Side
	price     udecimal.Decimal
	remaining udecimal.Decimal
}

// shadowBook 按事件流重建的单市场订单簿影子：只用于聚合快照指标
// （价差、深度带），不撮合、不校验，与真实簿的一致性由事件流的
// 完整性保证（断链即 halt，不会带着残缺的簿继续出数）。
type shadowBook struct {
	orders map[string]shadowOrder
}

func newShadowBook() *shadowBook {
	return &shadowBook{orders: make(map[string]shadowOrder)}
}

// onOpen 挂入新单。
func (b *shadowBook) onOpen(ev analytics.Event) {
	b.orders[ev.OrderID] = shadowOrder{side: ev.Side, price: ev.Price, remaining: ev.Size}
}

// onMatch 减 maker 余量，减到 0 删单。match 事件只携带 maker 订单号，
// taker 侧（IOC/市价单的吃单部分）从不挂簿。
func (b *shadowBook) onMatch(ev analytics.Event) {
	o, ok := b.orders[ev.MakerOrderID]
	if !ok {
		return // 影子簿起点晚于该单挂入（中途接入），忽略
	}
	o.remaining = o.remaining.Sub(ev.Size)
	if o.remaining.GreaterThan(udecimal.Zero) {
		b.orders[ev.MakerOrderID] = o
	} else {
		delete(b.orders, ev.MakerOrderID)
	}
}

// onCancel 删单。
func (b *shadowBook) onCancel(ev analytics.Event) {
	delete(b.orders, ev.OrderID)
}

// onAmend 用新价新剩余量覆盖（amend 事件的 Size 是新剩余量，不是增量）。
func (b *shadowBook) onAmend(ev analytics.Event) {
	o, ok := b.orders[ev.OrderID]
	if !ok {
		return
	}
	o.price = ev.Price
	o.remaining = ev.Size
	b.orders[ev.OrderID] = o
}

// bookSnapshot 是影子簿聚合出的一帧快照指标。
type bookSnapshot struct {
	bestBid, bestAsk         udecimal.Decimal
	spreadBps                udecimal.Decimal
	bidDepth10, askDepth10   udecimal.Decimal
	bidDepth100, askDepth100 udecimal.Decimal
}

// snapshot 聚合当前簿状态：best bid/ask、spread_bps = (ask-bid)/mid*10000、
// 以 mid 为基准的 ±10bps/±100bps 深度带（带内各单 remaining 求和）。
// 空簿或单边簿（无 mid）返回 ok=false，调用方据此跳过不落空行。
func (b *shadowBook) snapshot() (bookSnapshot, bool) {
	var snap bookSnapshot
	if len(b.orders) == 0 {
		return snap, false
	}

	var bids, asks []shadowOrder
	for _, o := range b.orders {
		if o.side == common.Buy {
			bids = append(bids, o)
		} else {
			asks = append(asks, o)
		}
	}
	if len(bids) == 0 || len(asks) == 0 {
		return snap, false
	}

	snap.bestBid = bids[0].price
	snap.bestAsk = asks[0].price
	for _, o := range bids[1:] {
		if o.price.GreaterThan(snap.bestBid) {
			snap.bestBid = o.price
		}
	}
	for _, o := range asks[1:] {
		if o.price.LessThan(snap.bestAsk) {
			snap.bestAsk = o.price
		}
	}

	// 用排序只确定 best 即可，深度带按价格区间过滤，与排序无关
	mid, err := snap.bestBid.Add(snap.bestAsk).Div64(2)
	if err != nil || mid.IsZero() {
		return snap, false
	}

	spread, err := snap.bestAsk.Sub(snap.bestBid).Div(mid)
	if err != nil {
		return snap, false
	}
	snap.spreadBps = spread.Mul64(10000)

	// bid 侧带内条件：price >= mid*(1-bps/10000)；ask 侧：price <= mid*(1+bps/10000)
	bidFloor10, askCeil10 := midBand(mid, 10)
	bidFloor100, askCeil100 := midBand(mid, 100)
	for _, o := range bids {
		if !o.price.LessThan(bidFloor100) {
			snap.bidDepth100 = snap.bidDepth100.Add(o.remaining)
			if !o.price.LessThan(bidFloor10) {
				snap.bidDepth10 = snap.bidDepth10.Add(o.remaining)
			}
		}
	}
	for _, o := range asks {
		if !o.price.GreaterThan(askCeil100) {
			snap.askDepth100 = snap.askDepth100.Add(o.remaining)
			if !o.price.GreaterThan(askCeil10) {
				snap.askDepth10 = snap.askDepth10.Add(o.remaining)
			}
		}
	}
	return snap, true
}

// midBand 返回以 mid 为基准 ±bps 的价格带边界（bidFloor, askCeil）。
func midBand(mid udecimal.Decimal, bps int64) (bidFloor, askCeil udecimal.Decimal) {
	tenK := udecimal.MustFromInt64(10000, 0)
	b := udecimal.MustFromInt64(bps, 0)
	down, err1 := tenK.Sub(b).Div(tenK)
	up, err2 := tenK.Add(b).Div(tenK)
	if err1 != nil || err2 != nil {
		return mid, mid
	}
	return mid.Mul(down), mid.Mul(up)
}
