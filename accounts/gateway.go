package accounts

import (
	"context"
	"errors"

	"github.com/quagmt/udecimal"
	"orderbook-wal-lab/common"
	"orderbook-wal-lab/matching/protocol"
)

var ErrInvalidOrder = errors.New("accounts: invalid order for funding")

// OrderPlacer is the subset of the matching engine the gateway needs.
type OrderPlacer interface {
	PlaceOrder(ctx context.Context, marketID string, cmd *protocol.PlaceOrderCommand) error
}

// Gateway is the funding gate in front of the matching engine — the Try phase
// of the account TCC: it freezes the required funds BEFORE the command enters
// the engine, then forwards the order. Confirm/Cancel are driven by the event
// stream (Ledger.Apply via Stream), keeping all side effects out of the matching core.
//
// Freeze policy:
//   - sell: freeze `size` of the base asset
//   - buy (limit/ioc/fok/post_only): freeze `price*size` of the quote asset
//   - buy (market): freeze `quote_size` of the quote asset — market buys must
//     carry a quote budget, since no limit price exists to size the freeze
type Gateway struct {
	engine OrderPlacer
	ledger *Ledger
}

func NewGateway(engine OrderPlacer, ledger *Ledger) *Gateway {
	return &Gateway{engine: engine, ledger: ledger}
}

// PlaceOrder freezes funds (Try) and forwards the order to the engine.
// If the engine later rejects the order, the reject event releases the freeze.
func (g *Gateway) PlaceOrder(ctx context.Context, marketID string, cmd *protocol.PlaceOrderCommand) error {
	base, quote := parseMarket(marketID)
	if base == "" || quote == "" {
		return ErrInvalidOrder
	}

	// Pre-freeze duplicate guard: the same orderID must never freeze twice.
	frozen, err := g.ledger.HasFreeze(cmd.OrderID)
	if err != nil {
		return err
	}
	if frozen {
		return ErrDuplicateOrder
	}

	size, err := udecimal.Parse(cmd.Size)
	if err != nil {
		size = udecimal.Zero
	}
	price, err := udecimal.Parse(cmd.Price)
	if err != nil {
		price = udecimal.Zero
	}

	var asset string
	var amount udecimal.Decimal

	if cmd.Side == common.Sell {
		if size.IsZero() {
			return ErrInvalidOrder
		}
		asset, amount = base, size
	} else {
		asset = quote
		if cmd.OrderType == common.Market {
			budget, err := udecimal.Parse(cmd.QuoteSize)
			if err != nil || budget.IsZero() {
				return ErrInvalidOrder // market buy requires a quote budget
			}
			amount = budget
		} else {
			if price.IsZero() || size.IsZero() {
				return ErrInvalidOrder
			}
			amount = price.Mul(size)
		}
	}

	if err := g.ledger.Freeze(cmd.UserID, marketID, cmd.OrderID, asset, amount, price, size, cmd.Timestamp); err != nil {
		return err
	}

	return g.engine.PlaceOrder(ctx, marketID, cmd)
}
