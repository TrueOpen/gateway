package chaincli

import (
	"context"
	"errors"
	"testing"
	"time"

	cmtv1beta1 "cosmossdk.io/api/cosmos/base/tendermint/v1beta1"
	tmtypes "cosmossdk.io/api/tendermint/types"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestLatestBlockTime(t *testing.T) {
	want := time.Date(2026, 1, 2, 3, 4, 5, 600, time.UTC)
	block := func(at *timestamppb.Timestamp) *recordLatestBlock {
		return &recordLatestBlock{response: &cmtv1beta1.GetLatestBlockResponse{Block: &tmtypes.Block{Header: &tmtypes.Header{Height: 1, Time: at}}}}
	}
	got, err := (&client{latestBlock: block(timestamppb.New(want))}).LatestBlockTime(context.Background())
	if err != nil || !got.Equal(want) {
		t.Fatalf("%s, %v", got, err)
	}
	for name, c := range map[string]*client{
		"no client":    {},
		"node error":   {latestBlock: &recordLatestBlock{err: errors.New("unavailable")}},
		"no block":     {latestBlock: &recordLatestBlock{response: &cmtv1beta1.GetLatestBlockResponse{}}},
		"no time":      {latestBlock: block(nil)},
		"zero go time": {latestBlock: block(timestamppb.New(time.Time{}))},
	} {
		if at, err := c.LatestBlockTime(context.Background()); err == nil {
			t.Errorf("%s: %s", name, at)
		}
	}
}
