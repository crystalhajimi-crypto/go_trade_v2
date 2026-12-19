// marketprobe is the standalone M02 capability probe, intentionally isolated
// from cmd/gotrade and the M01 collector's database and lifecycle.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("marketprobe", flag.ContinueOnError)
	flags.SetOutput(stderr)
	opts := market.Options{}
	flags.BoolVar(&opts.Live, "live", false, "explicitly perform bounded public network probes; coordinate shared IP budget first")
	flags.StringVar(&opts.Scope, "scope", "all", "all, rest, ws or archive")
	flags.StringVar(&opts.Symbol, "symbol", "BTCUSDT", "exact uppercase USD-M symbol / pair")
	flags.StringVar(&opts.Only, "only", "", "probe a single capability ID")
	flags.StringVar(&opts.ArchiveDate, "archive-date", time.Now().UTC().AddDate(0, 0, -3).Format("2006-01-02"), "UTC daily archive date")
	flags.DurationVar(&opts.Window, "window", 15*time.Second, "WS observation window per route, 1s-30s")
	if err := flags.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected positional arguments")
		return 2
	}
	if opts.Live {
		lease, err := market.AcquireNetworkLease("cache")
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		defer lease.Close()
	}
	opts.Progress = func(msg string) { fmt.Fprintln(stderr, msg) }
	report, err := market.Run(ctx, opts)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err = enc.Encode(report); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if report.StoppedReason != "" {
		fmt.Fprintln(stderr, report.StoppedReason)
		return 1
	}
	if opts.Live {
		// A silent event-driven stream is inconclusive, not a failing endpoint.
		// Report any transport/shape/schema error via nonzero code for automation.
		for _, res := range report.Results {
			if res.Truncated {
				return 1
			}
			switch res.Status {
			case "sample_valid", "checksum_observed", "no_sample", "observed_unclassified", "only_cm_observed":
			default:
				return 1
			}
		}
	}
	return 0
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
