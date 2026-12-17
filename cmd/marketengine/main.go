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
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/config"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

type report struct {
	RequestedSymbols     []string            `json:"requested_symbols,omitempty"`
	RequestedStatistics  bool                `json:"requested_statistics,omitempty"`
	L2Last               *market.L2Status    `json:"l2_last_observed,omitempty"`
	L2Final              *market.L2Status    `json:"l2_final,omitempty"`
	TargetErrors         map[string]string   `json:"target_errors,omitempty"`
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
	symbolsArg := fs.String("symbols", "", "comma-separated exact active L2 symbols, max 16")
	statistics := fs.Bool("stats", false, "include targeted OI/ratios/basis/settled funding; requires -symbols")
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
	symbols, err := parseSymbols(*symbolsArg)
	if err != nil || *statistics && len(symbols) == 0 {
		fmt.Fprintln(stderr, "invalid -symbols or -stats (requires symbols)")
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
	var l2 *market.L2
	if len(symbols) > 0 {
		l2, err = e.EnableL2(len(symbols))
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	r := report{RequestedSymbols: symbols, RequestedStatistics: *statistics, Live: *live, Status: "not_run", Routes: market.Routes(), LastObserved: e.Status(), Final: e.Status()}
	if l2 != nil {
		s := l2.Status()
		r.L2Last = &s
		r.L2Final = &s
	}
	code := 0
	if *live {
		ctx, cancel := context.WithTimeout(parent, *duration)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- e.RunBinance(ctx) }()
		var subs []*market.L2Subscription
		selected := false
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
	observe:
		for {
			select {
			case <-ticker.C:
				s := e.Status()
				if l2 != nil {
					if s.CatalogReady && !selected {
						selected = true
						r.TargetErrors = map[string]string{}
						bySymbol := map[string]domain.InstrumentKey{}
						for _, k := range e.Instruments() {
							bySymbol[k.Symbol] = k
						}
						for _, symbol := range symbols {
							key, ok := bySymbol[symbol]
							if !ok {
								r.TargetErrors[symbol] = "not_active_in_catalog"
								continue
							}
							datasets := []market.Dataset{market.Candles}
							if *statistics {
								datasets = append(datasets, market.StatisticsDatasets()...)
							}
							for _, d := range datasets {
								h, err := l2.Subscribe(key, d)
								if err != nil {
									r.TargetErrors[symbol+"/"+string(d)] = err.Error()
								} else {
									subs = append(subs, h)
								}
							}
						}
					}
					lst := l2.Status()
					r.L2Last = &lst
				}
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
				if l2 != nil {
					for _, h := range subs {
						h.Close()
					}
					lst := l2.Status()
					r.L2Final = &lst
				}
				var mem runtime.MemStats
				runtime.ReadMemStats(&mem)
				r.FinalHeapBytes = mem.HeapAlloc
				r.PeakSampledHeapBytes = max(r.PeakSampledHeapBytes, mem.HeapAlloc)
				r.Status = "observation_incomplete"
				if r.LastObserved.Fresh[market.Mark] > 0 && r.LastObserved.Fresh[market.Ticker] > 0 && r.LastObserved.Fresh[market.Book] > 0 {
					r.Status = "samples_observed"
				}
				if l2 != nil && !l2Observed(r.L2Last, symbols, *statistics) {
					r.Status = "observation_incomplete"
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
func parseSymbols(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	if len(parts) > 16 {
		return nil, fmt.Errorf("too many symbols")
	}
	seen := map[string]bool{}
	for _, s := range parts {
		if s == "" || len(s) > 128 || seen[s] {
			return nil, fmt.Errorf("invalid or duplicate symbols")
		}
		seen[s] = true
		for _, c := range s {
			if !(c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_') {
				return nil, fmt.Errorf("invalid symbol")
			}
		}
	}
	return parts, nil
}
func l2Observed(s *market.L2Status, symbols []string, stats bool) bool {
	if s == nil || len(s.Targets) != len(symbols) {
		return false
	}
	for _, t := range s.Targets {
		if t.WSRows == 0 || t.BackfillRows == 0 || t.RecentComplete["1m"] == 0 {
			return false
		}
		if stats {
			for _, d := range market.StatisticsDatasets() {
				if t.StatsQuality[d] != domain.QualityKnown {
					return false
				}
			}
		}
	}
	return true
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
