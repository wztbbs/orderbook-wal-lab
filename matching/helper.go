package matching

import (
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
	"orderbook-wal-lab/orderlog"
)

// CalculateDepthChange calculates the depth change based on the book log.
// It returns a DepthChange struct indicating which side and price level should be updated.
// Note: For LogTypeMatch, the side returned is the Maker's side (opposite of the log's side).
func CalculateDepthChange(log *orderlog.OrderBookLog) common.DepthChange {
	switch log.Type {
	case protocol.LogTypeOpen:
		return common.DepthChange{
			Side:     log.Side,
			Price:    log.Price,
			SizeDiff: log.Size,
		}
	case protocol.LogTypeCancel:
		return common.DepthChange{
			Side:     log.Side,
			Price:    log.Price,
			SizeDiff: log.Size.Neg(),
		}
	case protocol.LogTypeMatch:
		// Match reduces liquidity from the Maker side.
		// The log.Side is the Taker's side, so we update the opposite side.
		makerSide := common.Buy
		if log.Side == common.Buy {
			makerSide = common.Sell
		}
		return common.DepthChange{
			Side:     makerSide,
			Price:    log.Price,
			SizeDiff: log.Size.Neg(),
		}
	case protocol.LogTypeAmend:
		// Scenario 1: Priority Lost (Price changed OR Size increased)
		// Logic: The order is removed from the book. The new order will be handled by a subsequent protocol.LogTypeOpen or protocol.LogTypeMatch.
		// So we only need to remove the OldSize from OldPrice.
		if !log.OldPrice.Equal(log.Price) || log.Size.GreaterThan(log.OldSize) {
			return common.DepthChange{
				Side:     log.Side,
				Price:    log.OldPrice,
				SizeDiff: log.OldSize.Neg(),
			}
		}

		// Scenario 2: Priority Kept (Price same AND Size decreased)
		// Logic: Update in-place. The difference is (NewSize - OldSize).
		return common.DepthChange{
			Side:     log.Side,
			Price:    log.Price,
			SizeDiff: log.Size.Sub(log.OldSize),
		}
	case protocol.LogTypeReject:
		// Rejected orders never entered the book, so no depth change.
		return common.DepthChange{}
	}

	return common.DepthChange{}
}
