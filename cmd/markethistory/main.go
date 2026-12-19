// markethistory plans bounded public history jobs; network and orphan
// cleanup require explicit flags. No trading, SQLite or raw row output.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/config"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

func parseTime(s string) (time.Time, error) {
	if t, e := time.Parse("2006-01-02", s); e == nil {
		return t, nil
	}
	t, e := time.Parse(time.RFC3339Nano, s)
	return t.UTC(), e
}
func run(parent context.Context, args []string, out, stderr io.Writer) int {
	fs := flag.NewFlagSet("markethistory", flag.ContinueOnError)
	fs.SetOutput(stderr)
	symbol := fs.String("symbol", "", "exact USD-M source symbol (index dataset: pair)")
	dataset := fs.String("dataset", "trade_klines", "trade_klines, mark_klines, index_klines, agg_trades")
	source := fs.String("source", "archive", "archive or rest (closed 1m candles only)")
	startArg := fs.String("start", "", "inclusive UTC date or RFC3339 minute")
	endArg := fs.String("end", "", "exclusive UTC date or RFC3339 minute")
	asOfArg := fs.String("as-of", "", "optional strict observed availability cutoff RFC3339")
	configPath := fs.String("config", "", "non-sensitive M00 config")
	tempParent := fs.String("temp-parent", "cache", "parent of dedicated history scratch workspace")
	fetch := fs.Bool("fetch", false, "explicit public network access; coordinate shared IP budget")
	cleanup := fs.Bool("cleanup", false, "remove only abandoned scratch under exclusive workspace lock; no network")
	duration := fs.Duration("duration", 5*time.Minute, "maximum requested job runtime (1s–24h)")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || *duration < time.Second || *duration > 24*time.Hour || *fetch && *cleanup || *tempParent == "" {
		fmt.Fprintln(stderr, "invalid history args")
		return 2
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if *cleanup {
		if *symbol != "" || *startArg != "" || *endArg != "" || *asOfArg != "" {
			fmt.Fprintln(stderr, "cleanup must not include a history range")
			return 2
		}
		n, err := market.CleanupHistoryTemp(*tempParent)
		status := "cleaned"
		reason := ""
		code := 0
		if err != nil {
			status = "failed"
			reason = err.Error()
			code = 1
		}
		if e := enc.Encode(struct {
			Status  string `json:"status"`
			Orphans int    `json:"orphans_removed"`
			Reason  string `json:"reason,omitempty"`
		}{status, n, reason}); e != nil {
			fmt.Fprintln(stderr, e)
			return 1
		}
		return code
	}
	cfg, err := config.Load(*configPath, os.LookupEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	start, e1 := parseTime(*startArg)
	end, e2 := parseTime(*endArg)
	if e1 != nil || e2 != nil {
		fmt.Fprintln(stderr, "-start and -end must be UTC dates or RFC3339 times")
		return 2
	}
	q := market.HistoryRequest{Symbol: *symbol, Dataset: market.HistoryDataset(*dataset), Source: market.HistorySource(*source), Start: start, End: end}
	if *asOfArg != "" {
		t, err := time.Parse(time.RFC3339Nano, *asOfArg)
		if err != nil {
			fmt.Fprintln(stderr, "invalid as-of")
			return 2
		}
		q.AsOf = &t
	}
	h, err := market.NewHistoryReader(*tempParent, cfg.HistoryTempMiB, domain.RealClock{})
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	r, err := h.Plan(q)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	code := 0
	digest := newCandleDigest(q)
	if *fetch {
		lease, leaseErr := market.AcquireNetworkLease("cache")
		if leaseErr != nil {
			r.Status, r.Reason, code = "failed", leaseErr.Error(), 1
		} else {
			defer lease.Close()
			ctx, cancel := context.WithTimeout(parent, *duration)
			defer cancel()
			// Hash normalized candle values during streaming; never emit raw rows.
			r, err = h.Read(ctx, q, digest.consume)
			if err != nil {
				code = 1
			}
		}
	}
	report := digest.result(r)
	if *fetch && code == 0 && q.Dataset != market.HistoryAggTrades && r.Status == "complete" && report.NormalizedSHA256 == "" {
		report.Status, report.Reason, code = "failed", "normalized candle coverage mismatch", 1
	}
	if err = enc.Encode(report); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return code
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
