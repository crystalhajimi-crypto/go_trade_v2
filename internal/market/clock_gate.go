package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

// Permit a bounded lead, not future publication. The raw observation is never
// rewritten. Only the source timestamps used as facts are considered here.
const (
	sourceLeadLimit = 2 * time.Second
	maxFrameAge     = 3 * time.Second
	clockQueueBytes = 8 << 20
	clockQueueCount = 4096
	// Includes a conservative allowance for channel entries and bookkeeping.
	clockRouteReserve = 9 << 20
)

var errClockQueue = errors.New("market clock queue capacity exceeded")

type ClockGateStatus struct {
	LeadLimitMS         int64  `json:"lead_limit_ms"`
	QueueBytesPerRoute  int64  `json:"queue_bytes_per_route"`
	QueueFramesPerRoute int    `json:"queue_frames_per_route"`
	DelayedBatches      uint64 `json:"delayed_batches"`
	ExcessLeadRows      uint64 `json:"excess_lead_rows"`
	MaxLeadMS           int64  `json:"max_source_lead_ms"`
	MaxWaitMS           int64  `json:"max_gate_wait_ms"`
	QueueOverflows      uint64 `json:"queue_overflows"`
	WaitFailures        uint64 `json:"wait_failures"`
	PeakRouteBytes      int64  `json:"peak_route_queue_bytes"`
	PeakRouteFrames     int64  `json:"peak_route_queue_frames"`
}

type clockGate struct {
	delayed, excess, overflows, failures atomic.Uint64
	lead, wait, peakBytes, peakFrames    atomic.Int64
}

func atomicMax(v *atomic.Int64, n int64) {
	for old := v.Load(); n > old; old = v.Load() {
		if v.CompareAndSwap(old, n) {
			break
		}
	}
}

func (g *clockGate) status() ClockGateStatus {
	return ClockGateStatus{
		LeadLimitMS: sourceLeadLimit.Milliseconds(), QueueBytesPerRoute: clockQueueBytes,
		QueueFramesPerRoute: clockQueueCount, DelayedBatches: g.delayed.Load(),
		ExcessLeadRows: g.excess.Load(), MaxLeadMS: g.lead.Load(), MaxWaitMS: g.wait.Load(),
		QueueOverflows: g.overflows.Load(), WaitFailures: g.failures.Load(),
		PeakRouteBytes: g.peakBytes.Load(), PeakRouteFrames: g.peakFrames.Load(),
	}
}

// Checks both the original receipt bound and the actual publication clock.
// Merely waiting longer cannot validate an originally excessive timestamp.
func sourceTimeLimit(observed, now time.Time) time.Time {
	limit := observed.Add(sourceLeadLimit)
	if now.Before(limit) {
		return now
	}
	return limit
}

func (g *clockGate) due(rs []any, paths []string, observed time.Time) time.Time {
	due := observed
	for _, row := range rs {
		// Explicitly excluded COIN-M rows must not hold up USD-M data.
		type1, _ := lookup(row, "st")
		type2, _ := lookup(row, "o.st")
		if type1 == json.Number("2") || type2 == json.Number("2") {
			continue
		}
		latest := observed
		for _, path := range paths {
			if at, ok := atMS(row, path); ok && at.After(latest) {
				latest = at
			}
		}
		lead := latest.Sub(observed)
		atomicMax(&g.lead, lead.Milliseconds())
		if lead > sourceLeadLimit {
			g.excess.Add(1)
			continue // the existing per-row validation rejects it
		}
		if latest.After(due) {
			due = latest
		}
	}
	return due
}

// The required/scheduled distinction is intentional: next funding time and
// the end of an OPEN candle are not facts from the future.
func (g *clockGate) frameDue(raw []byte, observed time.Time) (time.Time, error) {
	v, err := decode(raw)
	if err != nil {
		return observed, err
	}
	for _, path := range []string{"code", "data.code"} {
		if code, ok := lookup(v, path); ok && (code == json.Number("-1003") || code == json.Number("-1008")) {
			return observed, fmt.Errorf("%w: websocket source code", domain.ErrRateLimited)
		}
	}
	stream := textAt(v, "stream")
	d, _, known := streamDataset(stream)
	paths := []string{"E"}
	if known {
		switch d {
		case Book:
			paths = append(paths, "T")
		case Ticker:
			paths = append(paths, "O", "C")
		}
	} else if strings.HasSuffix(stream, "@kline_1m") {
		paths = append(paths, "k.t")
	} else if strings.HasSuffix(stream, "@aggTrade") || strings.HasSuffix(stream, "@depth@100ms") {
		// E is checked by both; aggTrade also requires T <= E.
	} else {
		return observed, nil
	}
	rs, err := rows(v, "data")
	if err != nil || len(rs) > maxRows {
		return observed, nil
	}
	return g.due(rs, paths, observed), nil
}

func (g *clockGate) statisticsDue(d Dataset, raw []byte, observed time.Time) time.Time {
	def, ok := statisticDef(d)
	if !ok {
		return observed
	}
	v, err := decode(raw)
	if err != nil {
		return observed
	}
	rs, err := rows(v, "")
	if err != nil || len(rs) > l2StatCount {
		return observed
	}
	return g.due(rs, []string{def.timeField}, observed)
}

// Wait on a monotonic runtime deadline, but never publish until the actual
// UTC observation clock has reached the due time. Backward jumps, cancellation
// and excessive processing backlog fail closed instead of inventing time.
func (g *clockGate) waitUntil(ctx context.Context, clock domain.Clock, observed, due, deadline time.Time) error {
	start := time.Now()
	waited := false
	defer func() {
		if waited {
			atomicMax(&g.wait, time.Since(start).Milliseconds())
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		now := clock.Now()
		if observed.IsZero() || now.Before(observed) || time.Now().After(deadline) {
			g.failures.Add(1)
			return fmt.Errorf("%w: clock regressed or frame exceeded bounded age", domain.ErrConflict)
		}
		remaining := due.Sub(now)
		if remaining <= 0 {
			return nil
		}
		if !waited {
			waited = true
			g.delayed.Add(1)
		}
		if err := pause(ctx, min(remaining, time.Until(deadline))); err != nil {
			return err
		}
	}
}

type queuedMarketFrame struct {
	raw                     []byte
	observed, due, deadline time.Time
}

// One reader and one ordered consumer per connection. Do not sleep in the
// network reader, create per-frame goroutines, or shift the receipt timestamp.
// A full queue closes the generation; existing reconnect/repair code then
// rebuilds state. The queue contains raw bytes only and is never persisted.
func (g *clockGate) readStream(parent context.Context, clock domain.Clock, c *websocket.Conn, readTimeout time.Duration, ingest func([]byte, time.Time) error) (valid bool, err error) {
	ctx, cancel := context.WithCancel(parent)
	queue := make(chan queuedMarketFrame, clockQueueCount)
	done := make(chan struct{})
	var bytes, count atomic.Int64
	var readerErr error
	go func() {
		defer close(done)
		defer cancel()
		for ctx.Err() == nil {
			if readerErr = c.SetReadDeadline(time.Now().Add(readTimeout)); readerErr != nil {
				return
			}
			kind, raw, readErr := c.ReadMessage()
			observed := clock.Now()
			received := time.Now()
			if readErr != nil {
				var ce *websocket.CloseError
				if errors.As(readErr, &ce) && (ce.Code == websocket.ClosePolicyViolation || ce.Code == websocket.CloseTryAgainLater) {
					readErr = fmt.Errorf("%w: websocket close %d", domain.ErrRateLimited, ce.Code)
				}
				readerErr = readErr
				return
			}
			if kind != websocket.TextMessage {
				readerErr = fmt.Errorf("non-text market frame")
				return
			}
			due, gateErr := g.frameDue(raw, observed)
			if gateErr != nil {
				readerErr = gateErr
				return
			}
			size := int64(cap(raw))
			b, n := bytes.Add(size), count.Add(1)
			if b > clockQueueBytes || n > clockQueueCount {
				g.overflows.Add(1)
				readerErr = errClockQueue
				return
			}
			atomicMax(&g.peakBytes, b)
			atomicMax(&g.peakFrames, n)
			select {
			case queue <- queuedMarketFrame{raw: raw, observed: observed, due: due, deadline: received.Add(maxFrameAge)}:
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() {
		cancel()
		_ = c.Close()
		<-done
		if errors.Is(readerErr, domain.ErrRateLimited) || errors.Is(readerErr, errClockQueue) || (errors.Is(err, context.Canceled) && parent.Err() == nil && readerErr != nil) {
			err = readerErr
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return valid, ctx.Err()
		case f := <-queue:
			if err := g.waitUntil(ctx, clock, f.observed, f.due, f.deadline); err != nil {
				return valid, err
			}
			if err := ingest(f.raw, f.observed); err != nil {
				return valid, err
			}
			bytes.Add(-int64(cap(f.raw)))
			count.Add(-1)
			valid = true
		}
	}
}
