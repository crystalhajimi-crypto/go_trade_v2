package main

import (
	"context"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

func TestNormalizedCandleDigest(t *testing.T) {
	start := time.Date(2025, 1, 2, 0, 0, 0, 0, time.UTC)
	end := start.Add(2 * time.Minute)
	dec := func(s string) domain.Decimal {
		d, e := domain.ParseDecimal(s)
		if e != nil {
			t.Fatal(e)
		}
		return d
	}
	for _, dataset := range []market.HistoryDataset{market.HistoryTradeKlines, market.HistoryMarkKlines, market.HistoryIndexKlines} {
		t.Run(string(dataset), func(t *testing.T) {
			q := market.HistoryRequest{Dataset: dataset, Symbol: "BTCUSDT", Start: start, End: end}
			report := market.HistoryReport{Status: "complete", TempClean: true, Rows: 2}
			build := func(source market.HistorySource, price string, split bool) *candleDigest {
				q.Source = source
				d := newCandleDigest(q)
				chunk := market.HistoryChunk{PartStatus: "complete"}
				for i := 0; i < 2; i++ {
					at := start.Add(time.Duration(i) * time.Minute)
					row := market.HistoryRow{}
					if dataset == market.HistoryTradeKlines {
						row.TradeCandle = &market.Candle{OpenTime: at, CloseTime: at.Add(time.Minute - time.Millisecond), Closed: true, Source: string(source), Data: market.OHLCV{Open: dec(price), High: dec("2"), Low: dec("1"), Close: dec("1"), BaseVolume: dec("3"), QuoteVolume: dec("4"), Trades: 5, TakerBuyBase: dec("1"), TakerBuyQuote: dec("1")}}
					} else {
						row.PriceBar = &market.HistoryPriceBar{OpenTime: at, CloseTime: at.Add(time.Minute - time.Millisecond), Open: dec(price), High: dec("2"), Low: dec("1"), Close: dec("1")}
					}
					chunk.Rows = append(chunk.Rows, row)
					if split {
						if err := d.consume(context.Background(), chunk); err != nil {
							t.Fatal(err)
						}
						chunk.Rows = nil
					}
				}
				if !split {
					if err := d.consume(context.Background(), chunk); err != nil {
						t.Fatal(err)
					}
				}
				return d
			}
			a := build(market.HistoryArchive, "1.00", true)
			b := build(market.HistoryREST, "1", false)
			c := build(market.HistoryREST, "1.5", false)
			sha := a.result(report).NormalizedSHA256
			if len(sha) != 64 || sha != b.result(report).NormalizedSHA256 || sha == c.result(report).NormalizedSHA256 {
				t.Fatal("digest is not a canonical value comparison")
			}
			for _, status := range []string{"not_run", "failed", "incomplete", "observed"} {
				r := report
				r.Status = status
				if a.result(r).NormalizedSHA256 != "" {
					t.Fatal(status)
				}
			}
			r := report
			r.TempClean = false
			if a.result(r).NormalizedSHA256 != "" {
				t.Fatal("unclean")
			}
			r = report
			r.Rows = 1
			if a.result(r).NormalizedSHA256 != "" {
				t.Fatal("partial")
			}
			if err := a.consume(context.Background(), market.HistoryChunk{PartStatus: "incomplete", PartGapCount: 1, Rows: []market.HistoryRow{{}}}); err != nil || a.result(report).NormalizedSHA256 != "" {
				t.Fatal("incomplete part must preserve the original report but suppress the digest", err)
			}
		})
	}
	missing := newCandleDigest(market.HistoryRequest{Dataset: market.HistoryMarkKlines, Start: start, End: end})
	if err := missing.consume(context.Background(), market.HistoryChunk{PartStatus: "complete", Rows: []market.HistoryRow{{PriceBar: &market.HistoryPriceBar{OpenTime: start.Add(time.Minute), CloseTime: end.Add(-time.Millisecond)}}}}); err != nil || !missing.invalid {
		t.Fatal("missing earlier part must invalidate digest without hiding reader report", err)
	}
	agg := newCandleDigest(market.HistoryRequest{Dataset: market.HistoryAggTrades, Start: start, End: end})
	if agg.result(market.HistoryReport{Status: "observed", TempClean: true, Rows: 100}).NormalizedSHA256 != "" {
		t.Fatal("aggregate observations cannot claim candle coverage")
	}
}
