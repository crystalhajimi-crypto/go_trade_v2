package main

import (
	"context"
	"fmt"
	"io"
	"runtime"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

// Metrics are sampled diagnostics, not an RSS cap or an uninterrupted
// availability guarantee. Time fields refer to the observing machine.
type observationMetrics struct {
	StartedAt         *time.Time `json:"started_at,omitempty"`
	FinishedAt        *time.Time `json:"finished_at,omitempty"`
	LastSampleAt      *time.Time `json:"last_sample_at,omitempty"`
	ElapsedMS         int64      `json:"elapsed_ms"`
	Samples           uint64     `json:"samples"`
	CompleteSamples   uint64     `json:"complete_samples"`
	LastComplete      bool       `json:"last_complete"`
	PeakReservedBytes int64      `json:"peak_logical_reserved_bytes"`
	PeakHeapSysBytes  uint64     `json:"peak_sampled_heap_sys_bytes"`
	PeakGoroutines    int        `json:"peak_sampled_goroutines"`
	FinalGoroutines   int        `json:"final_goroutines"`
	FinalGCCount      uint32     `json:"final_gc_count"`
	ShutdownClean     bool       `json:"shutdown_clean"`
	Termination       string     `json:"termination,omitempty"`
}

func l1Observed(e *market.Engine, s market.EngineStatus, symbols []string, keys map[string]domain.InstrumentKey, at time.Time) bool {
	if !s.Running || !s.CatalogReady || !s.Market.Connected || !s.Public.Connected ||
		s.Fresh[market.Mark] == 0 || s.Fresh[market.Ticker] == 0 || s.Fresh[market.Book] == 0 || s.ReservedBytes > s.CacheBudgetBytes {
		return false
	}
	for _, symbol := range symbols {
		key, ok := keys[symbol]
		if !ok {
			return false
		}
		for _, d := range []market.Dataset{market.Mark, market.Ticker, market.Book} {
			if e.Read(key, d, at).Quality != domain.QualityKnown {
				return false
			}
		}
	}
	return true
}

func observe(parent context.Context, duration, heartbeat time.Duration, e *market.Engine, l2 *market.L2, l3 *market.L3, r *report, stderr io.Writer, runNetwork func(context.Context) error) int {
	start := time.Now()
	startUTC := start.UTC()
	r.Observation.StartedAt = &startUTC
	ctx, cancel := context.WithTimeout(parent, duration)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runNetwork(ctx) }()
	var subs []*market.L2Subscription
	var l3Subs []*market.L3Subscription
	keys := map[string]domain.InstrumentKey{}
	selected := false
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	lastHeartbeat := start
	fmt.Fprintf(stderr, "marketengine started: duration=%s integrated=%t symbols=%v\n", duration, r.RequestedIntegrated, r.RequestedSymbols)
	for {
		select {
		case <-ticker.C:
			if ctx.Err() != nil {
				continue
			}
			s := e.Status()
			if !s.Running {
				continue
			}
			if s.CatalogReady && !selected {
				selected = true
				r.TargetErrors = map[string]string{}
				for _, k := range e.Instruments() {
					keys[k.Symbol] = k
				}
				for _, symbol := range r.RequestedSymbols {
					key, ok := keys[symbol]
					if !ok {
						r.TargetErrors[symbol] = "not_active_in_catalog"
						continue
					}
					if l2 != nil {
						datasets := []market.Dataset{market.Candles}
						if r.RequestedStatistics {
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
					if l3 != nil {
						for _, d := range []market.Dataset{market.AggregateFlow, market.DepthBook} {
							h, err := l3.Subscribe(key, d)
							if err != nil {
								r.TargetErrors[symbol+"/"+string(d)] = err.Error()
							} else {
								l3Subs = append(l3Subs, h)
							}
						}
					}
				}
			}
			at := time.Now().UTC()
			var l2Sample *market.L2Status
			var l3Sample *market.L3Status
			complete := len(r.TargetErrors) == 0 && l1Observed(e, s, r.RequestedSymbols, keys, at)
			if l2 != nil {
				x := l2.Status()
				l2Sample = &x
				complete = complete && l2Observed(l2Sample, r.RequestedSymbols, r.RequestedStatistics)
			}
			if l3 != nil {
				x := l3.Status()
				l3Sample = &x
				complete = complete && l3Observed(l3Sample, r.RequestedSymbols)
			}
			// Reject a sample spanning shutdown or an L1 generation change.
			after := e.Status()
			if ctx.Err() != nil {
				continue
			}
			r.LastObserved = s
			r.L2Last = l2Sample
			r.L3Last = l3Sample
			r.Observation.LastSampleAt = &at
			r.Observation.Samples++
			complete = complete && after.Running && after.Market.Connected && after.Public.Connected && after.Market.Generation == s.Market.Generation && after.Public.Generation == s.Public.Generation
			r.Observation.LastComplete = complete
			if complete {
				r.Observation.CompleteSamples++
			}
			r.Observation.PeakReservedBytes = max(r.Observation.PeakReservedBytes, s.ReservedBytes, after.ReservedBytes)
			heap := sampleMemory(r, false)
			if heartbeat > 0 && time.Since(lastHeartbeat) >= heartbeat {
				fmt.Fprintf(stderr, "marketengine heartbeat: elapsed=%s samples=%d complete=%d last_complete=%t catalog=%d market=%t public=%t l1_disconnects=%d logical_bytes=%d heap_bytes=%d peak_heap_bytes=%d goroutines=%d", time.Since(start).Round(time.Second), r.Observation.Samples, r.Observation.CompleteSamples, complete, s.Symbols, s.Market.Connected, s.Public.Connected, s.Market.Disconnects+s.Public.Disconnects, s.ReservedBytes, heap, r.PeakSampledHeapBytes, runtime.NumGoroutine())
				if x := r.L2Last; x != nil {
					fmt.Fprintf(stderr, " l2_connected=%t l2_targets=%d l2_disconnects=%d l2_rest_requests=%d l2_rest_failures=%d", x.Connected, x.TargetCount, x.Disconnects, x.RestRequests, x.RestFailures)
				}
				if x := r.L3Last; x != nil {
					fmt.Fprintf(stderr, " flow_connected=%t depth_connected=%t l3_targets=%d l3_disconnects=%d l3_rest_requests=%d l3_rest_failures=%d", x.Flow.Connected, x.Depth.Connected, x.TargetCount, x.Flow.Disconnects+x.Depth.Disconnects, x.RESTRequests, x.RESTFailures)
				}
				fmt.Fprintf(stderr, " clock_delayed=%d clock_excess_lead=%d clock_max_lead_ms=%d clock_queue_overflows=%d clock_wait_failures=%d", s.ClockGate.DelayedBatches, s.ClockGate.ExcessLeadRows, s.ClockGate.MaxLeadMS, s.ClockGate.QueueOverflows, s.ClockGate.WaitFailures)
				fmt.Fprintln(stderr)
				lastHeartbeat = time.Now()
			}
		case err := <-done:
			for _, h := range subs {
				h.Close()
			}
			for _, h := range l3Subs {
				h.Close()
			}
			r.Final = e.Status()
			clean := r.Final.ClockQueueReservedBytes == 0 && !r.Final.Running && !r.Final.Market.Connected && !r.Final.Public.Connected && r.Final.Subscriptions == 0 && r.Final.Fresh[market.Mark] == 0 && r.Final.Fresh[market.Ticker] == 0 && r.Final.Fresh[market.Book] == 0
			if l2 != nil {
				x := l2.Status()
				r.L2Final = &x
				clean = clean && !x.Connected && x.TargetCount == 0 && x.Subscriptions == 0
			}
			if l3 != nil {
				x := l3.Status()
				r.L3Final = &x
				clean = clean && !x.Flow.Connected && !x.Depth.Connected && x.TargetCount == 0 && x.Subscriptions == 0
			}
			finished := time.Now().UTC()
			r.Observation.FinishedAt = &finished
			r.Observation.ElapsedMS = time.Since(start).Milliseconds()
			r.Observation.ShutdownClean = clean
			r.Observation.PeakReservedBytes = max(r.Observation.PeakReservedBytes, r.Final.ReservedBytes)
			sampleMemory(r, true)
			r.Observation.Termination = "returned"
			if parent.Err() != nil {
				r.Observation.Termination = "caller_cancelled"
			} else if ctx.Err() == context.DeadlineExceeded {
				r.Observation.Termination = "duration_elapsed"
			}
			if err != nil {
				r.Status, r.Error = "failed", err.Error()
				r.Observation.Termination = "error"
				return 1
			}
			if !clean {
				r.Status, r.Error = "failed", "unclean_shutdown"
				return 1
			}
			r.Status = "observation_incomplete"
			if r.Observation.LastComplete {
				r.Status = "samples_observed"
				return 0
			}
			return 1
		}
	}
}

func sampleMemory(r *report, final bool) uint64 {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	r.PeakSampledHeapBytes = max(r.PeakSampledHeapBytes, mem.HeapAlloc)
	r.Observation.PeakHeapSysBytes = max(r.Observation.PeakHeapSysBytes, mem.HeapSys)
	n := runtime.NumGoroutine()
	r.Observation.PeakGoroutines = max(r.Observation.PeakGoroutines, n)
	if final {
		r.FinalHeapBytes = mem.HeapAlloc
		r.Observation.FinalGCCount = mem.NumGC
		r.Observation.FinalGoroutines = n
	}
	return mem.HeapAlloc
}
