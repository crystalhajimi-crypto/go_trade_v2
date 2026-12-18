// marketengine is an explicit opt-in bounded L1/L2/L3 observation command.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/config"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

type report struct {
	Observation          observationMetrics  `json:"observation"`
	RequestedIntegrated  bool                `json:"requested_integrated,omitempty"`
	RequestedSymbols     []string            `json:"requested_symbols,omitempty"`
	RequestedL3          bool                `json:"requested_l3,omitempty"`
	L3Last               *market.L3Status    `json:"l3_last_observed,omitempty"`
	L3Final              *market.L3Status    `json:"l3_final,omitempty"`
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
	l3Only := fs.Bool("l3", false, "targeted aggregate flow and depth instead of L2 candles; requires -symbols, max 4; -stats not supported together")
	integrated := fs.Bool("integrated", false, "observe L1, L2 candles and L3 flow/depth together; 1–4 exact symbols")
	heartbeat := fs.Duration("heartbeat", time.Minute, "live stderr progress interval (0 disables; 1s–1h)")
	configPath := fs.String("config", "", "non-sensitive M00 config")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || *duration < 15*time.Second || *duration > 24*time.Hour || *heartbeat != 0 && (*heartbeat < time.Second || *heartbeat > time.Hour) {
		fmt.Fprintln(stderr, "invalid args or duration")
		return 2
	}
	symbols, err := parseSymbols(*symbolsArg)
	if err != nil || *statistics && len(symbols) == 0 || *l3Only && (len(symbols) == 0 || len(symbols) > 4 || *statistics || *integrated) || *integrated && (len(symbols) == 0 || len(symbols) > 4) {
		fmt.Fprintln(stderr, "invalid -symbols, -stats, -l3 or -integrated (L3 modes require 1–4 symbols; -l3 alone excludes -stats and -integrated)")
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
	if len(symbols) > 0 && !*l3Only {
		l2, err = e.EnableL2(len(symbols))
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	var l3 *market.L3
	if *l3Only || *integrated {
		l3, err = e.EnableL3(len(symbols))
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 2
		}
	}
	r := report{RequestedIntegrated: *integrated, RequestedL3: *l3Only || *integrated, RequestedSymbols: symbols, RequestedStatistics: *statistics, Live: *live, Status: "not_run", Routes: market.Routes(), LastObserved: e.Status(), Final: e.Status()}
	if l2 != nil {
		s := l2.Status()
		r.L2Last = &s
		r.L2Final = &s
	}
	if l3 != nil {
		s := l3.Status()
		r.L3Last = &s
		r.L3Final = &s
	}
	code := 0
	if *live {
		lease, err := market.AcquireNetworkLease("cache")
		if err != nil {
			r.Status, r.Error, code = "failed", err.Error(), 1
		} else {
			defer lease.Close()
			code = observe(parent, *duration, *heartbeat, e, l2, l3, &r, stderr, e.RunBinance)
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
	if s == nil || !s.Connected || len(s.Targets) != len(symbols) {
		return false
	}
	seen := make(map[string]bool, len(symbols))
	for _, symbol := range symbols {
		seen[symbol] = true
	}
	for _, t := range s.Targets {
		if !seen[t.Symbol] {
			return false
		}
		delete(seen, t.Symbol)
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
func l3Observed(s *market.L3Status, symbols []string) bool {
	if s == nil || !s.Flow.Connected || !s.Depth.Connected || len(s.Targets) != len(symbols) {
		return false
	}
	seen := make(map[string]bool, len(symbols))
	for _, symbol := range symbols {
		seen[symbol] = true
	}
	for _, t := range s.Targets {
		if !seen[t.Key.Symbol] {
			return false
		}
		delete(seen, t.Key.Symbol)
		if t.FlowQuality != domain.QualityKnown || t.DepthQuality != domain.QualityKnown || t.FlowAccepted == 0 || t.DepthAccepted == 0 {
			return false
		}
	}
	return true
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
