package market

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

type OHLCV struct {
	Open          domain.Decimal `json:"open"`
	High          domain.Decimal `json:"high"`
	Low           domain.Decimal `json:"low"`
	Close         domain.Decimal `json:"close"`
	BaseVolume    domain.Decimal `json:"base_volume"`
	QuoteVolume   domain.Decimal `json:"quote_volume"`
	Trades        int64          `json:"trades"`
	TakerBuyBase  domain.Decimal `json:"taker_buy_base"`
	TakerBuyQuote domain.Decimal `json:"taker_buy_quote"`
}
type Candle struct {
	OpenTime  time.Time            `json:"open_time"`
	CloseTime time.Time            `json:"close_time"`
	Closed    bool                 `json:"closed"`
	Data      OHLCV                `json:"data"`
	Times     domain.EvidenceTimes `json:"times"`
	Source    string               `json:"source"`
}
type CandlePoint struct {
	OpenTime time.Time      `json:"open_time"`
	Quality  domain.Quality `json:"quality"`
	Reason   string         `json:"reason,omitempty"`
	Candle   *Candle        `json:"candle,omitempty"`
}
type CandleWindow struct {
	Instrument domain.InstrumentKey `json:"instrument"`
	Period     string               `json:"period"`
	AsOf       time.Time            `json:"as_of"`
	Quality    domain.Quality       `json:"quality"`
	Reason     string               `json:"reason,omitempty"`
	Expected   int                  `json:"expected"`
	Available  int                  `json:"available"`
	Points     []CandlePoint        `json:"points,omitempty"`
}
type barSlot struct {
	bar      Candle
	conflict bool
}
type barCache struct {
	slots          []barSlot
	open           *Candle
	openGeneration uint64
	openConflict   bool
}

func newBarCache() *barCache     { return &barCache{slots: make([]barSlot, l2BarCount)} }
func minuteSlot(t time.Time) int { return int(t.Unix() / 60 % l2BarCount) }
func (b *barCache) slot(t time.Time) barSlot {
	s := b.slots[minuteSlot(t)]
	if s.bar.OpenTime.Equal(t) {
		return s
	}
	return barSlot{}
}
func (b *barCache) put(c Candle, now time.Time) {
	if c.OpenTime.Before(now.Truncate(time.Minute).Add(-l2BarCount*time.Minute)) || c.CloseTime.After(now) {
		return
	}
	i := minuteSlot(c.OpenTime)
	old := b.slots[i]
	if old.bar.OpenTime.After(c.OpenTime) {
		return
	}
	if old.bar.OpenTime.Equal(c.OpenTime) {
		if old.bar.Data != c.Data {
			old.conflict = true
			b.slots[i] = old
		}
		// Keep the original observed/available time; never backdate or replace
		// a conflicting finalized bar with whichever source arrived last.
	} else {
		b.slots[i] = barSlot{bar: c}
	}
	if b.open != nil && !b.open.OpenTime.After(c.OpenTime) {
		b.open = nil
		b.openConflict = false
	}
}
func (b *barCache) count(now time.Time) (known, conflicts int) {
	start := now.Truncate(time.Minute).Add(-l2BarCount * time.Minute)
	for _, s := range b.slots {
		if s.bar.OpenTime.IsZero() || s.bar.OpenTime.Before(start) || !s.bar.OpenTime.Before(now.Truncate(time.Minute)) {
			continue
		}
		if s.conflict {
			conflicts++
		} else if s.bar.Times.AvailableBy(now) {
			known++
		}
	}
	return
}
func intAt(row any, path string) (int64, bool) {
	v, ok := lookup(row, path)
	n, ok2 := v.(json.Number)
	if !ok || !ok2 {
		return 0, false
	}
	i, err := n.Int64()
	return i, err == nil
}
func candleData(row any, p []string) (OHLCV, error) {
	d := OHLCV{Open: exact(row, p[0]), High: exact(row, p[1]), Low: exact(row, p[2]), Close: exact(row, p[3]), BaseVolume: exact(row, p[4]), QuoteVolume: exact(row, p[5]), TakerBuyBase: exact(row, p[7]), TakerBuyQuote: exact(row, p[8])}
	n, ok := intAt(row, p[6])
	d.Trades = n
	for _, v := range []domain.Decimal{d.Open, d.High, d.Low, d.Close} {
		if !positive(v) {
			return d, fmt.Errorf("invalid candle price")
		}
	}
	for _, v := range []domain.Decimal{d.BaseVolume, d.QuoteVolume, d.TakerBuyBase, d.TakerBuyQuote} {
		if !nonnegative(v) {
			return d, fmt.Errorf("invalid candle volume")
		}
	}
	for _, pair := range [][2]domain.Decimal{{d.Low, d.Open}, {d.Low, d.Close}, {d.Open, d.High}, {d.Close, d.High}, {d.TakerBuyBase, d.BaseVolume}, {d.TakerBuyQuote, d.QuoteVolume}} {
		if cmp, err := pair[0].Cmp(pair[1]); err != nil || cmp > 0 {
			return d, fmt.Errorf("invalid OHLC/volume relation")
		}
	}
	if !ok || n < 0 {
		return d, fmt.Errorf("invalid trades")
	}
	return d, nil
}
func evidence(event, source, observed, available time.Time) domain.EvidenceTimes {
	return domain.EvidenceTimes{EventTime: timestamp(event), SourceTime: timestamp(source), ObservedAt: timestamp(observed), CollectedAt: timestamp(observed), ProcessedAt: timestamp(available), AvailableAt: timestamp(available)}
}
func parseCandle(row any, ws bool, observed, available time.Time) (Candle, error) {
	c := Candle{}
	var openPath, closePath string
	var fields []string
	if ws {
		openPath = "k.t"
		closePath = "k.T"
		fields = []string{"k.o", "k.h", "k.l", "k.c", "k.v", "k.q", "k.n", "k.V", "k.Q"}
		c.Source = "binance_ws_1m"
	} else {
		openPath = "0"
		closePath = "6"
		fields = []string{"1", "2", "3", "4", "5", "7", "8", "9", "10"}
		c.Source = "binance_rest_1m"
	}
	limit := observed
	if ws {
		limit = sourceTimeLimit(observed, available)
	}
	start, a := atMS(row, openPath)
	end, b := atMS(row, closePath)
	if !a || !b || !start.Equal(start.Truncate(time.Minute)) || !end.Equal(start.Add(time.Minute-time.Millisecond)) || start.After(limit) {
		return c, fmt.Errorf("invalid 1m boundaries")
	}
	c.OpenTime = start
	c.CloseTime = end
	var source time.Time
	if ws {
		event, ok := atMS(row, "E")
		if !ok || event.Before(start) || event.After(limit) {
			return c, fmt.Errorf("invalid candle event time")
		}
		source = event
		x, ok := lookup(row, "k.x")
		closed, ok2 := x.(bool)
		if !ok || !ok2 || textAt(row, "k.i") != "1m" {
			return c, fmt.Errorf("invalid closed flag or interval")
		}
		c.Closed = closed
		if closed && end.After(event) {
			return c, fmt.Errorf("future close")
		}
		// An unclosed update after its minute boundary is not a finalized bar.
		if !closed && event.After(end.Add(time.Second)) {
			return c, fmt.Errorf("stale open update")
		}
	} else {
		// REST has no closed flag or per-row publication timestamp. Only the
		// explicitly bounded pre-current-minute request may supply closed bars.
		if !end.Before(observed.Truncate(time.Minute)) {
			return c, fmt.Errorf("unfinished REST candle")
		}
		c.Closed = true
	}
	data, err := candleData(row, fields)
	if err != nil {
		return c, err
	}
	c.Data = data
	event := source
	if c.Closed {
		event = end
	}
	c.Times = evidence(event, source, observed, available)
	return c, nil
}
func periodName(p time.Duration) string {
	switch p {
	case time.Minute:
		return "1m"
	case 3 * time.Minute:
		return "3m"
	case 5 * time.Minute:
		return "5m"
	case 15 * time.Minute:
		return "15m"
	case 30 * time.Minute:
		return "30m"
	case time.Hour:
		return "1h"
	case 2 * time.Hour:
		return "2h"
	case 4 * time.Hour:
		return "4h"
	default:
		return ""
	}
}
func combine(a, b Candle) (Candle, error) {
	if !a.Closed || !b.Closed || !a.CloseTime.Add(time.Millisecond).Equal(b.OpenTime) {
		return Candle{}, fmt.Errorf("noncontiguous aggregate")
	}
	out := a
	out.CloseTime = b.CloseTime
	out.Data.Close = b.Data.Close
	out.Source = "aggregate_closed_1m"
	if cmp, _ := b.Data.High.Cmp(out.Data.High); cmp > 0 {
		out.Data.High = b.Data.High
	}
	if cmp, _ := b.Data.Low.Cmp(out.Data.Low); cmp < 0 {
		out.Data.Low = b.Data.Low
	}
	for _, v := range []struct {
		dest *domain.Decimal
		add  domain.Decimal
	}{{&out.Data.BaseVolume, b.Data.BaseVolume}, {&out.Data.QuoteVolume, b.Data.QuoteVolume}, {&out.Data.TakerBuyBase, b.Data.TakerBuyBase}, {&out.Data.TakerBuyQuote, b.Data.TakerBuyQuote}} {
		d, err := v.dest.Add(v.add)
		if err != nil {
			return Candle{}, err
		}
		*v.dest = d
	}
	if out.Data.Trades > math.MaxInt64-b.Data.Trades {
		return Candle{}, fmt.Errorf("aggregate trade count overflow")
	}
	out.Data.Trades += b.Data.Trades
	out.Times.EventTime = timestamp(out.CloseTime)
	// The aggregate becomes logically available when every constituent was
	// available; no new source publication or historical processing claim.
	out.Times.SourceTime = domain.Timestamp{}
	out.Times.ProcessedAt = domain.Timestamp{}
	for _, p := range []struct {
		dst *domain.Timestamp
		src domain.Timestamp
	}{{&out.Times.ObservedAt, b.Times.ObservedAt}, {&out.Times.CollectedAt, b.Times.CollectedAt}, {&out.Times.AvailableAt, b.Times.AvailableAt}} {
		x, _ := p.dst.Time()
		y, ok := p.src.Time()
		if ok && y.After(x) {
			*p.dst = p.src
		}
	}
	return out, nil
}
func (l *L2) ReadCandles(key domain.InstrumentKey, period time.Duration, count int, asOf time.Time) CandleWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	t := l.targets[key.Symbol]
	if t == nil || t.key != key || t.bars == nil {
		return CandleWindow{Instrument: key, Period: periodName(period), AsOf: asOf, Quality: domain.QualityUnknown, Reason: "not_subscribed"}
	}
	return l.windowLocked(t, period, count, asOf)
}
func (l *L2) windowLocked(t *l2Target, p time.Duration, count int, asOf time.Time) CandleWindow {
	w := CandleWindow{Instrument: t.key, Period: periodName(p), AsOf: asOf, Quality: domain.QualityUnknown}
	now := l.engine.clock.Now()
	if asOf.IsZero() || asOf.After(now) || !l.targetValid(t, asOf) {
		w.Reason = "catalog_or_as_of_unavailable"
		return w
	}
	if w.Period == "" || count < 1 || count > l2BarCount/int(p/time.Minute) {
		w.Reason = "unsupported_period_or_window"
		return w
	}
	w.Expected = count
	end := asOf.UTC().Truncate(p)
	for i := count; i > 0; i-- {
		start := end.Add(-time.Duration(i) * p)
		pt := CandlePoint{OpenTime: start, Quality: domain.QualityKnown}
		var aggregate Candle
		for j := 0; j < int(p/time.Minute); j++ {
			at := start.Add(time.Duration(j) * time.Minute)
			s := t.bars.slot(at)
			if at.Before(now.Truncate(time.Minute).Add(-l2BarCount*time.Minute)) || s.bar.OpenTime.IsZero() {
				pt.Quality = domain.QualityMissing
				pt.Reason = "missing_constituent"
				break
			}
			if s.conflict {
				pt.Quality = domain.QualityConflict
				pt.Reason = "conflicting_finalized_constituent"
				break
			}
			if !s.bar.Times.AvailableBy(asOf) {
				pt.Quality = domain.QualityUnknown
				pt.Reason = "constituent_not_available_as_of"
				break
			}
			if j == 0 {
				aggregate = s.bar
			} else {
				var err error
				aggregate, err = combine(aggregate, s.bar)
				if err != nil {
					pt.Quality = domain.QualityConflict
					pt.Reason = "aggregate_invalid"
					break
				}
			}
		}
		if pt.Quality == domain.QualityKnown {
			pt.Candle = &aggregate
			w.Available++
		}
		w.Points = append(w.Points, pt)
	}
	if w.Available == count {
		w.Quality = domain.QualityKnown
	} else {
		w.Quality = domain.QualityMissing
		w.Reason = "incomplete_window"
		for _, pt := range w.Points {
			if pt.Quality == domain.QualityConflict {
				w.Quality = domain.QualityConflict
				break
			}
			if pt.Quality == domain.QualityUnknown {
				w.Quality = domain.QualityUnknown
			}
		}
	}
	return w
}
func (l *L2) ReadOpenCandle(key domain.InstrumentKey, asOf time.Time) CandlePoint {
	l.mu.Lock()
	defer l.mu.Unlock()
	t := l.targets[key.Symbol]
	if t == nil || t.key != key || t.bars == nil {
		return CandlePoint{Quality: domain.QualityUnknown, Reason: "not_subscribed"}
	}
	return l.openBarLocked(t, asOf)
}
func (l *L2) openBarLocked(t *l2Target, asOf time.Time) CandlePoint {
	p := CandlePoint{Quality: domain.QualityUnknown, Reason: "not_ready"}
	if asOf.IsZero() || asOf.After(l.engine.clock.Now()) || !l.targetValid(t, asOf) || !l.connected {
		return p
	}
	b := t.bars
	if b.open == nil || b.openGeneration != l.generation {
		return p
	}
	if b.openConflict {
		p.Quality = domain.QualityConflict
		p.Reason = "conflicting_open_update"
		return p
	}
	event, _ := b.open.Times.SourceTime.Time()
	if !b.open.Times.AvailableBy(asOf) || !b.open.OpenTime.Equal(asOf.Truncate(time.Minute)) || asOf.Sub(event) > 5*time.Second {
		return p
	}
	c := *b.open
	p.OpenTime = c.OpenTime
	p.Candle = &c
	p.Quality = domain.QualityKnown
	p.Reason = ""
	return p
}

// Count coverage without allocating or aggregating OHLCV for every status tick.
func (b *barCache) completeCount(p time.Duration, count int, now time.Time) int {
	end := now.Truncate(p)
	complete := 0
	for i := 1; i <= count; i++ {
		start := end.Add(-time.Duration(i) * p)
		ok := true
		for j := 0; j < int(p/time.Minute); j++ {
			at := start.Add(time.Duration(j) * time.Minute)
			s := b.slot(at)
			if at.Before(now.Truncate(time.Minute).Add(-l2BarCount*time.Minute)) || s.bar.OpenTime.IsZero() || s.conflict || !s.bar.Times.AvailableBy(now) {
				ok = false
				break
			}
		}
		if ok {
			complete++
		}
	}
	return complete
}
