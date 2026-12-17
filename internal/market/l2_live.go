package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

func (l *L2) desiredStreams() []string {
	var streams []string
	for _, t := range l.targets {
		if t.bars != nil {
			streams = append(streams, strings.ToLower(t.key.Symbol)+"@kline_1m")
		}
	}
	sort.Strings(streams)
	return streams
}
func (l *L2) streamLoop(ctx context.Context, s *liveSource) error {
	backoff := s.initialBackoff
	for ctx.Err() == nil {
		l.mu.Lock()
		l.dropInvalid()
		streams := l.desiredStreams()
		if len(streams) == 0 {
			l.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-l.change:
			}
			continue
		}
		// A single combined connection per desired set. Replacing that set
		// closes the old connection and backfills all retained targets.
		epoch := l.streamEpoch
		connCtx, cancel := context.WithCancel(ctx)
		l.streamCancel = cancel
		l.mu.Unlock()
		valid, err := l.klineConnection(connCtx, s, streams, epoch)
		cancel()
		l.mu.Lock()
		changed := epoch != l.streamEpoch
		l.streamCancel = nil
		l.mu.Unlock()
		if errors.Is(err, domain.ErrRateLimited) {
			l.mu.Lock()
			l.protectionStops++
			l.mu.Unlock()
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if changed {
			backoff = s.initialBackoff
			continue
		}
		if valid {
			backoff = s.initialBackoff
		}
		if err := pause(ctx, backoff); err != nil {
			return err
		}
		backoff = min(60*time.Second, backoff*2)
	}
	return ctx.Err()
}
func (l *L2) klineConnection(ctx context.Context, s *liveSource, streams []string, epoch uint64) (bool, error) {
	if err := s.pace(ctx); err != nil {
		return false, err
	}
	c, resp, err := s.dialer.DialContext(ctx, s.l2WSBase+strings.Join(streams, "/"), nil)
	if p := protection(resp); p != nil {
		if c != nil {
			c.Close()
		}
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return false, p
	}
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return false, err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	c.SetReadLimit(maxBody)
	c.SetPingHandler(func(data string) error {
		if err := c.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
			return err
		}
		return c.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(5*time.Second))
	})
	l.mu.Lock()
	if epoch != l.streamEpoch || ctx.Err() != nil {
		l.mu.Unlock()
		return false, context.Canceled
	}
	l.generation++
	generation := l.generation
	l.connected = true
	l.connections++
	for _, t := range l.targets {
		if t.bars != nil {
			t.bars.open = nil
			t.bars.openConflict = false
			l.scheduleRepair(t, "connection_warmup")
			l.notify(t, Candles)
		}
	}
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.connected = false
		l.disconnects++
		for _, t := range l.targets {
			if t.bars != nil {
				t.bars.open = nil
				t.bars.openConflict = false
				l.notify(t, Candles)
			}
		}
	}()
	valid := false
	for {
		if err := c.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
			return valid, err
		}
		kind, raw, err := c.ReadMessage()
		if err != nil {
			var ce *websocket.CloseError
			if errors.As(err, &ce) && (ce.Code == websocket.ClosePolicyViolation || ce.Code == websocket.CloseTryAgainLater) {
				return valid, fmt.Errorf("%w: targeted WS protection %d", domain.ErrRateLimited, ce.Code)
			}
			return valid, err
		}
		if kind != websocket.TextMessage {
			return valid, fmt.Errorf("non-text targeted stream")
		}
		if err := l.ingestKline(raw, epoch, generation, l.engine.clock.Now()); err != nil {
			return valid, err
		}
		valid = true
	}
}
func (l *L2) scheduleRepair(t *l2Target, reason string) {
	j, ok := t.jobs[Candles]
	if !ok {
		return
	}
	now := l.engine.clock.Now()
	j.due = now
	if !j.lastAttempt.IsZero() && j.lastAttempt.Add(time.Minute).After(now) {
		j.due = j.lastAttempt.Add(time.Minute)
	}
	j.reason = reason
	t.jobs[Candles] = j
	l.wakeREST()
}
func (l *L2) ingestKline(raw []byte, epoch, generation uint64, observed time.Time) error {
	if len(raw) > maxBody {
		return fmt.Errorf("targeted frame too large")
	}
	v, err := decode(raw)
	if err != nil {
		return err
	}
	for _, p := range []string{"code", "data.code"} {
		if x, ok := lookup(v, p); ok {
			if n, ok := x.(json.Number); ok && (n == "-1003" || n == "-1008") {
				return fmt.Errorf("%w: targeted websocket source code %s", domain.ErrRateLimited, n)
			}
		}
	}
	row, ok := lookup(v, "data")
	if !ok {
		return fmt.Errorf("missing targeted stream data")
	}
	symbol := symbolAt(row, "s")
	stream := textAt(v, "stream")
	if !validStreamSymbol(symbol) || stream != strings.ToLower(symbol)+"@kline_1m" {
		return fmt.Errorf("targeted stream identity mismatch")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if epoch != l.streamEpoch || generation != l.generation || !l.connected {
		return domain.ErrGap
	}
	t := l.targets[symbol]
	if t == nil || t.bars == nil || !l.targetValid(t, l.engine.clock.Now()) {
		return nil
	}
	valid := textAt(row, "e") == "kline" && textAt(row, "k.s") == symbol
	if typ, exists := lookup(row, "st"); exists && typ != nil {
		n, ok := typ.(json.Number)
		valid = valid && ok && n == "1"
	}
	now := l.engine.clock.Now()
	c, err := parseCandle(row, true, observed, now)
	if !valid || err != nil || observed.After(now) {
		l.rejected++
		t.bars.openConflict = true
		l.scheduleRepair(t, "invalid_ws_sample")
		l.notify(t, Candles)
		return nil
	}
	now = l.engine.clock.Now()
	if now.Before(observed) {
		return domain.ErrConflict
	}
	c.Times.AvailableAt = timestamp(now)
	c.Times.ProcessedAt = timestamp(now)
	if !c.Closed && !t.bars.slot(c.OpenTime).bar.OpenTime.IsZero() {
		return nil
	}
	if c.Closed {
		t.bars.put(c, now)
		t.closedWS++
	} else if old := t.bars.open; old != nil && t.bars.openGeneration == generation {
		older, _ := old.Times.SourceTime.Time()
		newer, _ := c.Times.SourceTime.Time()
		if c.OpenTime.Before(old.OpenTime) || newer.Before(older) {
			return nil
		}
		if c.OpenTime.Equal(old.OpenTime) && newer.Equal(older) {
			if c.Data != old.Data {
				t.bars.openConflict = true
				l.rejected++
				l.notify(t, Candles)
			}
			return nil
		}
		// At a minute boundary, the previously open bar cannot be silently
		// closed. Schedule REST repair if its final update was missed.
		if c.OpenTime.After(old.OpenTime) && t.bars.slot(old.OpenTime).bar.OpenTime.IsZero() {
			l.scheduleRepair(t, "missing_ws_final")
		}
		t.bars.open = &c
		t.bars.openGeneration = generation
		t.bars.openConflict = false
	} else {
		// Do not resurrect an open state after a final publication.
		if !t.bars.slot(c.OpenTime).bar.OpenTime.IsZero() {
			return nil
		}
		t.bars.open = &c
		t.bars.openGeneration = generation
		t.bars.openConflict = false
	}
	l.accepted++
	t.wsRows++
	l.notify(t, Candles)
	return nil
}

type l2Job struct {
	target  *l2Target
	dataset Dataset
	state   jobState
}

func (l *L2) nextJob() (l2Job, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropInvalid()
	now := l.engine.clock.Now()
	var chosen l2Job
	for _, t := range l.targets {
		for d, j := range t.jobs {
			if j.due.After(now) {
				continue
			}
			if d == Candles && j.reason == "sample_observed" {
				// A recent closed minute is expected only after a short grace.
				end := now.Truncate(time.Minute)
				if now.Sub(end) < 10*time.Second {
					end = end.Add(-time.Minute)
				}
				missing := false
				for i := 1; i <= 3; i++ {
					slot := t.bars.slot(end.Add(-time.Duration(i) * time.Minute))
					if slot.bar.OpenTime.IsZero() {
						missing = true
					}
				}
				if !missing {
					j.due = now.Add(time.Minute)
					t.jobs[d] = j
					continue
				}
			}
			if chosen.target == nil || j.due.Before(chosen.state.due) || j.due.Equal(chosen.state.due) && (d == Candles && chosen.dataset != Candles || ((d == Candles) == (chosen.dataset == Candles) && t.key.Symbol+string(d) < chosen.target.key.Symbol+string(chosen.dataset))) {
				chosen = l2Job{target: t, dataset: d, state: j}
			}
		}
	}
	if chosen.target == nil {
		return chosen, false
	}
	return chosen, true
}
func (l *L2) restLoop(ctx context.Context, s *liveSource) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if j, ok := l.nextJob(); ok {
			if err := l.executeJob(ctx, s, j); errors.Is(err, domain.ErrRateLimited) {
				return err
			}
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-l.wake:
		case <-ticker.C:
		}
	}
	return ctx.Err()
}
func (l *L2) executeJob(parent context.Context, s *liveSource, j l2Job) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(j.state.ctx, cancel)
	defer stop()
	if err := s.pace(ctx); err != nil {
		return err
	}
	l.mu.Lock()
	t := j.target
	current, ok := t.jobs[j.dataset]
	if !ok || current.ctx != j.state.ctx || l.targets[t.key.Symbol] != t || !l.targetValid(t, l.engine.clock.Now()) {
		l.mu.Unlock()
		return nil
	}
	now := l.engine.clock.Now()
	current.lastAttempt = now
	t.jobs[j.dataset] = current
	l.restRequests++
	c := t.token.contract
	l.mu.Unlock()
	q := url.Values{"symbol": {t.key.Symbol}}
	var path string
	var start, end time.Time
	if j.dataset == Candles {
		path = "/fapi/v1/klines"
		end = now.Truncate(time.Minute).Add(-time.Millisecond)
		start = end.Add(time.Millisecond).Add(-l2BarCount * time.Minute)
		if onboard, ok := c.Onboard.Time(); ok && onboard.Truncate(time.Minute).After(start) {
			start = onboard.Truncate(time.Minute)
		}
		q.Set("interval", "1m")
		q.Set("limit", strconv.Itoa(l2BarCount))
		q.Set("startTime", strconv.FormatInt(start.UnixMilli(), 10))
		q.Set("endTime", strconv.FormatInt(end.UnixMilli(), 10))
	} else {
		def, _ := statisticDef(j.dataset)
		path = def.path
		if def.periodic {
			q.Set("period", "5m")
			q.Set("limit", "12")
		}
		if j.dataset == SettledFunding {
			q.Set("limit", "12")
		}
		if j.dataset == Basis {
			q.Del("symbol")
			q.Set("pair", c.Pair)
			q.Set("contractType", c.Key.ContractType)
		}
	}
	raw, observed, err := s.l2Get(ctx, path, q, l.engine.clock)
	if errors.Is(err, domain.ErrRateLimited) {
		l.mu.Lock()
		l.protectionStops++
		l.mu.Unlock()
		return err
	}
	var candles []Candle
	var stats []Statistic
	reason := "sample_observed"
	if err != nil {
		reason = "request_failed"
	} else if j.dataset == Candles {
		candles, err = parseBackfill(raw, start, end, observed, observed)
	} else {
		stats, err = parseStats(j.dataset, c, raw, observed, observed)
	}
	if err != nil && reason != "request_failed" {
		reason = "invalid_response"
	} else if err == nil && len(candles) == 0 && len(stats) == 0 {
		reason = "empty_response"
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	current, ok = t.jobs[j.dataset]
	available := l.engine.clock.Now()
	if available.Before(observed) {
		reason = "invalid_response"
		err = domain.ErrConflict
	}
	if !ok || current.ctx != j.state.ctx || l.targets[t.key.Symbol] != t || !l.targetValid(t, available) {
		return nil
	}
	if reason != "sample_observed" {
		l.restFailures++
	} else if j.dataset == Candles {
		for _, b := range candles {
			b.Times.AvailableAt = timestamp(available)
			b.Times.ProcessedAt = timestamp(available)
			t.bars.put(b, available)
		}
		t.backfillRows += uint64(len(candles))
	} else {
		for i := range stats {
			stats[i].Times.AvailableAt = timestamp(available)
			stats[i].Times.ProcessedAt = timestamp(available)
		}
		t.stats[j.dataset] = mergeStats(t.stats[j.dataset], stats)
	}
	current.reason = reason
	// If a gap event requested repair while REST was in flight, preserve a
	// bounded subsequent retry rather than blindly considering it cleared.
	delay := statPeriod(j.dataset)
	if j.dataset == Candles {
		delay = time.Minute
	}
	current.due = available.Add(delay)
	t.jobs[j.dataset] = current
	l.notify(t, j.dataset)
	return err
}
func parseBackfill(raw []byte, start, end, observed, available time.Time) ([]Candle, error) {
	v, err := decode(raw)
	if err != nil {
		return nil, err
	}
	rows, ok := v.([]any)
	if !ok || len(rows) > l2BarCount {
		return nil, fmt.Errorf("invalid kline response size")
	}
	out := make([]Candle, 0, len(rows))
	seen := map[int64]bool{}
	for _, row := range rows {
		c, err := parseCandle(row, false, observed, available)
		if err != nil || c.OpenTime.Before(start) || c.CloseTime.After(end) || seen[c.OpenTime.UnixMilli()] {
			return nil, fmt.Errorf("invalid/duplicate/out-of-range closed kline")
		}
		seen[c.OpenTime.UnixMilli()] = true
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OpenTime.Before(out[j].OpenTime) })
	return out, nil
}
func (s *liveSource) l2Get(ctx context.Context, path string, q url.Values, clock domain.Clock) ([]byte, time.Time, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.l2RESTBase+path+"?"+q.Encode(), nil)
	if err != nil {
		return nil, time.Time{}, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer resp.Body.Close()
	if err := protection(resp); err != nil {
		return nil, time.Time{}, err
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	at := clock.Now()
	if err != nil {
		return nil, at, err
	}
	if len(raw) > maxBody {
		return nil, at, fmt.Errorf("L2 response too large")
	}
	var code struct {
		Code int `json:"code"`
	}
	if json.Unmarshal(raw, &code) == nil && (code.Code == -1003 || code.Code == -1008) {
		return nil, at, fmt.Errorf("%w: L2 source code %d", domain.ErrRateLimited, code.Code)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, at, fmt.Errorf("L2 HTTP %d", resp.StatusCode)
	}
	return raw, at, nil
}
