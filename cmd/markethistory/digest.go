package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

// The manifest digest compares validated normalized candle values across
// archive and REST, not transport bytes or evidence availability timestamps.
// No normalized rows are retained or written to disk.
const digestVersion = "m02-normalized-1m-v1"

type historyOutput struct {
	market.HistoryReport
	NormalizedSHA256 string `json:"normalized_sha256,omitempty"`
	NormalizedFormat string `json:"normalized_format,omitempty"`
}

type candleDigest struct {
	q       market.HistoryRequest
	h       hash.Hash
	n       uint64
	invalid bool
}

func newCandleDigest(q market.HistoryRequest) *candleDigest {
	d := &candleDigest{q: q, h: sha256.New()}
	return d
}

func (d *candleDigest) consume(ctx context.Context, c market.HistoryChunk) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d.q.Dataset == market.HistoryAggTrades || d.invalid {
		return nil
	}
	// Preserve the reader's original incomplete/missing coverage report.
	// A skipped earlier part or a gap invalidates only the comparison digest.
	if c.PartStatus != "complete" || c.PartGapCount != 0 {
		d.invalid = true
		return nil
	}
	enc := json.NewEncoder(d.h)
	for _, r := range c.Rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		expected := d.q.Start.Add(time.Duration(d.n) * time.Minute)
		switch d.q.Dataset {
		case market.HistoryTradeKlines:
			v := r.TradeCandle
			if v == nil || !v.Closed || !v.OpenTime.Equal(expected) || !v.CloseTime.Equal(expected.Add(time.Minute-time.Millisecond)) {
				d.invalid = true
				return nil
			}
			if err := enc.Encode(struct {
				OpenMS, CloseMS int64
				Data            market.OHLCV
			}{v.OpenTime.UnixMilli(), v.CloseTime.UnixMilli(), v.Data}); err != nil {
				return err
			}
		case market.HistoryMarkKlines, market.HistoryIndexKlines:
			v := r.PriceBar
			if v == nil || !v.OpenTime.Equal(expected) || !v.CloseTime.Equal(expected.Add(time.Minute-time.Millisecond)) {
				d.invalid = true
				return nil
			}
			canonical := *v
			canonical.OpenTime = v.OpenTime.UTC()
			canonical.CloseTime = v.CloseTime.UTC()
			if err := enc.Encode(canonical); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported normalized candle dataset")
		}
		d.n++
	}
	return nil
}

func (d *candleDigest) result(r market.HistoryReport) historyOutput {
	out := historyOutput{HistoryReport: r}
	if !d.invalid && d.q.Dataset != market.HistoryAggTrades && r.Status == "complete" && r.TempClean &&
		d.n > 0 && d.n == r.Rows && d.n == uint64(d.q.End.Sub(d.q.Start)/time.Minute) {
		out.NormalizedSHA256 = hex.EncodeToString(d.h.Sum(nil))
		out.NormalizedFormat = digestVersion
	}
	return out
}
