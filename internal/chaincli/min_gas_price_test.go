package chaincli

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	nodev1beta1 "cosmossdk.io/api/cosmos/base/node/v1beta1"
)

type pricedNode struct{ price string }

func (n *pricedNode) Config(context.Context, *connect.Request[nodev1beta1.ConfigRequest]) (*connect.Response[nodev1beta1.ConfigResponse], error) {
	return connect.NewResponse(&nodev1beta1.ConfigResponse{MinimumGasPrice: n.price}), nil
}

// The price is cached, and read again at once after a refusal.
func TestExpiredGasPriceIsReadAgainAtOnce(t *testing.T) {
	node := &pricedNode{price: "0uto1"}
	c := &client{nodeConfig: node}
	read := func() string {
		price, known := c.ChainGasPrice(context.Background(), "uto1")
		if !known {
			t.Fatal("the price is not known")
		}
		return price.RatString()
	}
	if got := read(); got != "0" {
		t.Fatalf("price %s, want 0", got)
	}
	node.price = "5.25uto1"
	if got := read(); got != "0" {
		t.Fatalf("cached price %s, want 0", got)
	}
	c.ExpireGasPrice()
	if got := read(); got != "21/4" {
		t.Fatalf("price %s after a refusal, want 21/4", got)
	}
}
