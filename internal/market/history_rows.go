package market

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const historyMaxLine = 16 << 10
const historyMaxPartRows = 20_000_000

func historyHeader(d HistoryDataset, row []string) bool {
	if d == HistoryAggTrades {
		if len(row) != 7 {
			return false
		}
		allowed := [][]string{{"aggtradeid", "aggregatetradeid"}, {"price"}, {"quantity", "qty"}, {"firsttradeid"}, {"lasttradeid"}, {"transacttime", "timestamp", "tradetime", "time"}, {"isbuyermaker", "wasthebuyerthemaker"}}
		return matchHistoryHeader(row, allowed)
	}
	allowed := [][]string{{"opentime"}, {"open"}, {"high"}, {"low"}, {"close"}, {"volume"}, {"closetime"}, {"quotevolume", "quoteassetvolume"}, {"count", "numberoftrades", "trades"}, {"takerbuyvolume", "takerbuybasevolume", "takerbuybaseassetvolume"}, {"takerbuyquotevolume", "takerbuyquoteassetvolume"}, {"ignore"}}
	return matchHistoryHeader(row, allowed)
}
func matchHistoryHeader(row []string, allowed [][]string) bool {
	if len(row) != len(allowed) {
		return false
	}
	for i, v := range row {
		v = strings.ToLower(strings.NewReplacer("_", "", " ", "", "-", "").Replace(v))
		found := false
		for _, a := range allowed[i] {
			if v == a {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
func historyMillis(s string) (time.Time, error) {
	i, e := strconv.ParseInt(s, 10, 64)
	if e != nil || i < 946684800000 || i >= 10000000000000 {
		return time.Time{}, fmt.Errorf("invalid USD-M millisecond timestamp")
	}
	return time.UnixMilli(i).UTC(), nil
}
func historyID(s string) (int64, error) {
	i, e := strconv.ParseInt(s, 10, 64)
	if e != nil || i < 0 {
		return 0, fmt.Errorf("invalid aggregate id")
	}
	return i, nil
}
func historyDecimal(s string) (domain.Decimal, error) {
	d, e := domain.ParseDecimal(s)
	if e != nil || !positive(d) {
		return domain.Decimal{}, fmt.Errorf("invalid positive decimal")
	}
	return d, nil
}
func parseHistoryRow(d HistoryDataset, fields []string, observed time.Time, source HistorySource) (HistoryRow, error) {
	var r HistoryRow
	if d == HistoryAggTrades {
		if len(fields) != 7 {
			return r, fmt.Errorf("invalid futures aggTrade field count")
		}
		a, e := historyID(fields[0])
		f, ef := historyID(fields[3])
		l, el := historyID(fields[4])
		p, ep := historyDecimal(fields[1])
		q, eq := historyDecimal(fields[2])
		t, et := historyMillis(fields[5])
		m := strings.ToLower(fields[6])
		if e != nil || ef != nil || el != nil || ep != nil || eq != nil || et != nil || f > l || t.After(observed) || (m != "true" && m != "false") {
			return r, fmt.Errorf("invalid futures aggTrade evidence")
		}
		r.AggregateTrade = &HistoryAggregateTrade{ID: a, FirstID: f, LastID: l, TradeTime: t, Price: p, Quantity: q, BuyerMaker: m == "true"}
		return r, nil
	}
	if len(fields) != 12 {
		return r, fmt.Errorf("invalid USD-M kline field count")
	}
	start, e := historyMillis(fields[0])
	end, ee := historyMillis(fields[6])
	if e != nil || ee != nil || !start.Equal(start.Truncate(time.Minute)) || !end.Equal(start.Add(time.Minute-time.Millisecond)) || !end.Before(observed.Truncate(time.Minute)) {
		return r, fmt.Errorf("invalid or unclosed historical candle")
	}
	if d == HistoryTradeKlines {
		row := make([]any, len(fields))
		for i, s := range fields {
			row[i] = s
		}
		for _, i := range []int{0, 6, 8} {
			row[i] = json.Number(fields[i])
		}
		c, e := parseCandle(row, false, observed, time.Time{})
		if e != nil {
			return r, e
		}
		if source == HistoryArchive {
			c.Source = "binance_archive_1m"
		}
		r.TradeCandle = &c
		return r, nil
	}
	p := HistoryPriceBar{OpenTime: start, CloseTime: end}
	for i, v := range []*domain.Decimal{&p.Open, &p.High, &p.Low, &p.Close} {
		*v, e = historyDecimal(fields[i+1])
		if e != nil {
			return r, e
		}
	}
	for _, pair := range [][2]domain.Decimal{{p.Low, p.Open}, {p.Low, p.Close}, {p.Open, p.High}, {p.Close, p.High}} {
		if cmp, e := pair[0].Cmp(pair[1]); e != nil || cmp > 0 {
			return r, fmt.Errorf("invalid price candle OHLC")
		}
	}
	// Price-only bars contain exchange placeholders (not trading volume).
	r.PriceBar = &p
	return r, nil
}
func (r HistoryRow) rangeTime() time.Time {
	if r.TradeCandle != nil {
		return r.TradeCandle.OpenTime
	}
	if r.PriceBar != nil {
		return r.PriceBar.OpenTime
	}
	return r.AggregateTrade.TradeTime
}
func (r HistoryRow) eventTime() time.Time {
	if r.TradeCandle != nil {
		return r.TradeCandle.CloseTime
	}
	if r.PriceBar != nil {
		return r.PriceBar.CloseTime
	}
	return r.AggregateTrade.TradeTime
}
func (r *HistoryRow) stamp(observed, available time.Time) {
	r.Times = evidence(r.eventTime(), time.Time{}, observed, available)
	if r.TradeCandle != nil {
		r.TradeCandle.Times = r.Times
	}
}
func (p *HistoryPartResult) gap(g HistoryGap) {
	p.Gaps++
	if len(p.GapSamples) < historyGapSamples {
		p.GapSamples = append(p.GapSamples, g)
	}
}

type historyValidator struct {
	q                    HistoryRequest
	p                    *HistoryPartResult
	scopeStart, scopeEnd time.Time
	prevSourceTime       time.Time
	prevSourceID         *int64
	prevSelectedID       *int64
	prevSelectedTime     time.Time
	nextCandle           time.Time
}

func newHistoryValidator(q HistoryRequest, p *HistoryPartResult, prevID *int64, prevTime time.Time) *historyValidator {
	start, end := p.Part.Start, p.Part.End
	if q.Source == HistoryArchive {
		start = historyDay(start)
		end = start.Add(24 * time.Hour)
	}
	return &historyValidator{q: q, p: p, scopeStart: start, scopeEnd: end, prevSelectedID: prevID, prevSelectedTime: prevTime, nextCandle: p.Part.Start}
}
func (v *historyValidator) accept(r HistoryRow) error {
	p := v.p
	t := r.rangeTime()
	if p.SourceRows >= historyMaxPartRows {
		return fmt.Errorf("historical part row cap exceeded")
	}
	if t.Before(v.scopeStart) || !t.Before(v.scopeEnd) {
		return fmt.Errorf("%w: source row outside declared UTC scope", domain.ErrConflict)
	}
	if r.AggregateTrade != nil {
		id := r.AggregateTrade.ID
		if v.prevSourceID != nil && (id <= *v.prevSourceID || t.Before(v.prevSourceTime)) {
			return fmt.Errorf("%w: duplicate or unordered aggregate trade", domain.ErrConflict)
		}
		v.prevSourceID = &id
	} else if !v.prevSourceTime.IsZero() && !t.After(v.prevSourceTime) {
		return fmt.Errorf("%w: duplicate or unordered kline", domain.ErrConflict)
	}
	v.prevSourceTime = t
	p.SourceRows++
	if t.Before(p.Part.Start) || !t.Before(p.Part.End) {
		return nil
	}
	if p.Rows == 0 {
		p.FirstEvent = timestamp(r.eventTime())
	}
	p.LastEvent = timestamp(r.eventTime())
	if r.AggregateTrade != nil {
		id := r.AggregateTrade.ID
		if v.prevSelectedID != nil {
			if id <= *v.prevSelectedID || t.Before(v.prevSelectedTime) {
				return fmt.Errorf("%w: cross-part aggregate sequence conflict", domain.ErrConflict)
			}
			if id-*v.prevSelectedID > 1 {
				first, last := *v.prevSelectedID+1, id-1
				p.gap(HistoryGap{Reason: "observed_aggregate_id_gap", Start: v.prevSelectedTime, End: t.Add(time.Millisecond), FirstMissingID: &first, LastMissingID: &last})
			}
		}
		if p.FirstID == nil {
			p.FirstID = &id
		}
		p.LastID = &id
		v.prevSelectedID = &id
		v.prevSelectedTime = t
	} else {
		if t.After(v.nextCandle) {
			p.gap(HistoryGap{Reason: "missing_candle", Start: v.nextCandle, End: t})
		}
		v.nextCandle = t.Add(time.Minute)
	}
	p.Rows++
	return nil
}
func (v *historyValidator) finish() {
	if v.q.Dataset != HistoryAggTrades && v.nextCandle.Before(v.p.Part.End) {
		v.p.gap(HistoryGap{Reason: "missing_candle", Start: v.nextCandle, End: v.p.Part.End})
	}
	if v.q.Dataset == HistoryAggTrades && v.p.Rows == 0 {
		v.p.gap(HistoryGap{Reason: "no_observed_aggregate_trades", Start: v.p.Part.Start, End: v.p.Part.End})
	}
	if v.p.Gaps > 0 {
		v.p.Status = "incomplete"
	} else if v.q.Dataset == HistoryAggTrades {
		v.p.Status = "observed"
	} else {
		v.p.Status = "complete"
	}
}
func scanHistoryCSV(ctx context.Context, r io.Reader, d HistoryDataset, observed time.Time, visit func(HistoryRow) error) error {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 4096), historyMaxLine)
	first := true
	for s.Scan() {
		if e := ctx.Err(); e != nil {
			return e
		}
		line := s.Text()
		// Official numeric files use plain comma separated fields. No
		// multiline CSV, unmapped quoted fields or malformed extra columns.
		fields := strings.Split(line, ",")
		if first && historyHeader(d, fields) {
			first = false
			continue
		}
		first = false
		row, e := parseHistoryRow(d, fields, observed, HistoryArchive)
		if e != nil {
			return e
		}
		if e = visit(row); e != nil {
			return e
		}
	}
	if e := ctx.Err(); e != nil {
		return e
	}
	return s.Err()
}
func emitHistory(ctx context.Context, q HistoryRequest, p *HistoryPartResult, observed, available time.Time, scan func(func(HistoryRow) error) error, consume func(context.Context, HistoryChunk) error) error {
	if q.AsOf != nil && available.After(*q.AsOf) {
		p.Status = "unavailable_as_of"
		p.Reason = "verified source became available after requested as_of"
		return fmt.Errorf("%w: %s", domain.ErrNotReady, p.Reason)
	}
	chunk := make([]HistoryRow, 0, historyChunkRows)
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		if e := ctx.Err(); e != nil {
			return e
		}
		if e := consume(ctx, HistoryChunk{Request: q, Part: p.Part, SHA256: p.SHA256, PartStatus: p.Status, PartGapCount: p.Gaps, Rows: chunk}); e != nil {
			return e
		}
		p.EmittedRows += uint64(len(chunk))
		chunk = make([]HistoryRow, 0, historyChunkRows)
		return nil
	}
	if e := scan(func(r HistoryRow) error {
		t := r.rangeTime()
		if t.Before(p.Part.Start) || !t.Before(p.Part.End) {
			return nil
		}
		r.stamp(observed, available)
		chunk = append(chunk, r)
		if len(chunk) == historyChunkRows {
			return flush()
		}
		return nil
	}); e != nil {
		return e
	}
	if e := flush(); e != nil {
		return e
	}
	if p.EmittedRows != p.Rows {
		return fmt.Errorf("%w: emitted row count changed after validation", domain.ErrConflict)
	}
	return nil
}
