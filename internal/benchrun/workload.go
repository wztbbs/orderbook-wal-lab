package benchrun

import (
	"encoding/json"
	"fmt"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

const market = "BENCH-USDT"

type counter struct{ events Events }

func (c *counter) Publish(logs []*orderlog.OrderBookLog) {
	for _, l := range logs {
		switch l.Type {
		case protocol.LogTypeOpen:
			c.events.Open++
		case protocol.LogTypeMatch:
			c.events.Match++
		case protocol.LogTypeCancel:
			c.events.Cancel++
		case protocol.LogTypeAmend:
			c.events.Amend++
		case protocol.LogTypeReject:
			c.events.Reject++
		}
	}
}
func envelope(seq uint64, typ protocol.CommandType, value any) *protocol.Command {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return &protocol.Command{MarketID: market, SeqID: seq, Type: typ, Payload: data}
}
func place(seq uint64, id string, side protocol.Side, price, size string) *protocol.Command {
	return envelope(seq, protocol.CmdPlaceOrder, &protocol.PlaceOrderCommand{OrderID: id, UserID: 1, Side: side, Price: price, Size: size, OrderType: protocol.OrderTypeLimit, Timestamp: 1_700_000_000_000_000_000 + int64(seq)})
}
func seed(i int) *protocol.Command {
	side := protocol.SideBuy
	price := 100 - (i/2)%50
	if i%2 == 1 {
		side = protocol.SideSell
		price = 300 + (i/2)%50
	}
	return place(uint64(i+1), fmt.Sprintf("seed-%d", i), side, fmt.Sprint(price), "1")
}
func cycle(first uint64, scenario string) []*protocol.Command {
	id := fmt.Sprintf("sell-%d", first)
	qty := "1"
	if scenario == "mixed" {
		qty = "2"
	}
	out := []*protocol.Command{place(first, id, protocol.SideSell, "200", qty), place(first+1, fmt.Sprintf("buy-%d", first+1), protocol.SideBuy, "200", "1")}
	if scenario == "mixed" {
		out = append(out, envelope(first+2, protocol.CmdAmendOrder, &protocol.AmendOrderCommand{OrderID: id, UserID: 1, NewPrice: "201", NewSize: "1", Timestamp: 1_700_000_000_000_000_000 + int64(first+2)}))
		out = append(out, envelope(first+3, protocol.CmdCancelOrder, &protocol.CancelOrderCommand{OrderID: id, UserID: 1, Timestamp: 1_700_000_000_000_000_000 + int64(first+3)}))
	}
	return out
}
func expectedEvents(n int64, scenario string) Events {
	if scenario == "mixed" {
		cycles := n / 4
		return Events{Open: 2 * cycles, Match: cycles, Cancel: cycles, Amend: cycles}
	}
	return Events{Open: n / 2, Match: n / 2}
}
