// marketengine is an explicit opt-in bounded L1 observation command.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/config"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

type report struct {
	Live                 bool                `json:"live"`
	Status               string              `json:"status"`
	Routes               []string            `json:"routes"`
	LastObserved         market.EngineStatus `json:"last_observed"`
	Final                market.EngineStatus `json:"final"`
	Error                string              `json:"error,omitempty"`
	PeakSampledHeapBytes uint64              `json:"peak_sampled_heap_bytes"`
	FinalHeapBytes       uint64              `json:"final_heap_bytes"`
}

func run(parent context.Context, args []string, out, stderr io.Writer) int {
	fs := flag.NewFlagSet("marketengine", flag.ContinueOnError)
	fs.SetOutput(stderr)
	live := fs.Bool("live", false, "explicit public market network access; coordinate shared IP budget")
	duration := fs.Duration("duration", 30*time.Second, "maximum total runtime (15s–24h)")
	configPath := fs.String("config", "", "non-sensitive M00 config")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || *duration < 15*time.Second || *duration > 24*time.Hour {
		fmt.Fprintln(stderr, "invalid args or duration")
		return 2
	}
	cfg, err := config.Load(*configPath, os.LookupEnv)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	e, err := market.NewEngine(domain.RealClock{}, cfg.MarketCacheMiB)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	r := report{Live: *live, Status: "not_run", Routes: market.Routes(), LastObserved: e.Status(), Final: e.Status()}
	code := 0
	if *live {
		ctx, cancel := context.WithTimeout(parent, *duration)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- e.RunBinance(ctx) }()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
	observe:
		for {
			select {
			case <-ticker.C:
				s := e.Status()
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				r.PeakSampledHeapBytes = max(r.PeakSampledHeapBytes, mem.HeapAlloc)
				// Preserve the most recent in-flight observation, before shutdown
				// deliberately invalidates all stream data.
				if s.Market.Connected || s.Public.Connected {
					r.LastObserved = s
				}
			case err := <-done:
				r.Final = e.Status()
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				r.FinalHeapBytes = mem.HeapAlloc
				r.PeakSampledHeapBytes = max(r.PeakSampledHeapBytes, mem.HeapAlloc)
				r.Status = "observation_incomplete"
				if r.LastObserved.Fresh[market.Mark] > 0 && r.LastObserved.Fresh[market.Ticker] > 0 && r.LastObserved.Fresh[market.Book] > 0 {
					r.Status = "samples_observed"
				}
				if err != nil {
					r.Error = err.Error()
					r.Status = "failed"
					code = 1
				} else if r.Status != "samples_observed" {
					code = 1
				}
				break observe
			}
		}
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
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
