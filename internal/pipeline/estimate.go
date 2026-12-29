package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// Estimates never enter the research publication or the replay API.
type PositionStudy struct {
	NetOrders        []NetSeries
	Digest           string
	LastOrders       []LastOrderEstimate
	RadarHistory     []RadarHistoryRow
	StudyVersion     string
	Coverage         map[string]int64
	AfterClose       []OrderLedger
	OrderLedgers     []OrderLedger
	Publication      string
	DecisionEligible bool
	Scope            string
	Counts           map[string]int
	Windows          []OrderWindow
	Radar            []RadarChange
}
type OrderWindow struct {
	BalanceCheck                                           string `json:",omitempty"`
	History                                                *HistoryFacts
	Timing                                                 *CycleTiming
	LinearGross                                            domain.Decimal
	Market, Contract, ReportedStatus                       string
	PositionUpdated                                        domain.Timestamp
	Trader, Symbol, Direction, BaseAsset, QuoteAsset, Unit string
	Opened, Closed                                         domain.Timestamp
	PositionRecord                                         string
	Status                                                 string
	NetChange, EstimatedAtLastOrder                        domain.Decimal
	Orders                                                 []OrderChange
}
type OrderChange struct {
	AvgPrice           domain.Decimal
	Record             string
	OrderTime, Updated domain.Timestamp
	Direction          string
	Delta              domain.Decimal
	Candidate          *Behavior `json:",omitempty"`
}
type RadarHistoryRow struct {
	Record, Trader, Symbol, Side     string
	Opened, Closed, FirstObservedUTC domain.Timestamp
	Complete                         *bool
	Facts                            *HistoryFacts
}
type RadarChange struct {
	FirstObservedUTC                                              domain.Timestamp
	Record, Trader, Symbol, Side, Unit, ReportedAction, Candidate string
	SourceTime                                                    domain.Timestamp
	Before, After                                                 domain.Decimal
}
type positionKey struct{ trader, symbol, market, contract, side string }
type positionSeries struct {
	orders, positions []Record
	invalid           bool
}

func qty(r Record, name string) domain.Decimal { return r.Amounts[name].Amount.Value }
func instant(t domain.Timestamp) time.Time     { x, _ := t.Time(); return x }

func (s *PositionStudy) radarChange(r Record, revised bool) {
	b, a := qty(r, "before_qty"), qty(r, "after_qty")
	u := r.Amounts["before_qty"].Unit
	x := RadarChange{domain.Timestamp{}, r.ID, r.Trader.ExternalID, r.Symbol, string(r.PositionSide), u, r.Action, "unknown", r.EventTime, b, a}
	if revised || r.EventKey == "" {
		x.Candidate = "ambiguous_version"
	} else if b.Known() && a.Known() && u != "" && r.Amounts["after_qty"].Unit == u && (r.PositionSide == domain.Long || r.PositionSide == domain.Short) {
		bs, _ := sign(b)
		as, _ := sign(a)
		d, e := a.Sub(b)
		if bs >= 0 && as >= 0 && e == nil {
			ds, _ := sign(d)
			switch {
			case ds == 0:
				x.Candidate = "unchanged"
			case bs == 0:
				x.Candidate = "open"
			case as == 0:
				x.Candidate = "close"
			case ds > 0:
				x.Candidate = "add"
			default:
				x.Candidate = "reduce"
			}
			if ds < 0 {
				d, e = zero().Sub(d)
			}
			if q := qty(r, "quantity"); q.Known() && (e != nil || q != d || r.Amounts["quantity"].Unit != u) {
				x.Candidate = "quantity_conflict"
				s.Counts["radar_evidence_"+radarEvidence(r)]++
				switch {
				case r.Amounts["quantity"].Unit != u:
					s.Counts["radar_conflict_unit"]++
				case ds == 0:
					s.Counts["radar_conflict_unchanged"]++
				default:
					s.Counts["radar_conflict_delta"]++
				}
			}
		}
	}
	s.Counts["radar_"+x.Candidate]++
	s.Radar = append(s.Radar, x)
}

// A reported opening is only a hypothesis of flat inventory before the
// first order. A subsequent closing is a cross-check, never a forced reset.
func estimateWindow(k positionKey, orders []Record, pos *Record, ambiguous bool) OrderWindow {
	w := OrderWindow{Market: k.market, Contract: k.contract, Trader: k.trader, Symbol: k.symbol, Direction: k.side, Status: "relative_only"}
	if pos != nil {
		w.History = historyFacts(*pos)
		w.ReportedStatus = pos.SourceStatus
		w.PositionUpdated = pos.SourceTime
		w.Opened = pos.OpenTime
		w.Closed = pos.CloseTime
		w.PositionRecord = pos.ID
	}
	if pos != nil && !instant(pos.CloseTime).IsZero() && (instant(pos.CloseTime).Before(instant(pos.OpenTime)) || strings.EqualFold(pos.SourceStatus, "OPEN") || strings.EqualFold(pos.SourceStatus, "OPENING")) {
		ambiguous = true
	}
	if len(orders) == 0 {
		w.Status = "missing_orders"
		if ambiguous {
			w.Status = "ambiguous_history"
		}
		return w
	}
	first := orders[0]
	w.BaseAsset, w.QuoteAsset, w.Unit = first.Base, first.Quote, first.Amounts["quantity"].Unit
	if strings.EqualFold(strings.TrimSpace(w.Unit), "executedQty_raw") {
		w.Unit = ""
	}
	net := zero()
	var prev time.Time
	reason := ""
	for _, r := range orders {
		t, end := instant(r.EventTime), instant(r.SourceTime)
		b, e := Reconstruct(domain.Decimal{}, qty(r, "quantity"), r.Side, r.PositionSide)
		row := OrderChange{AvgPrice: qty(r, "avg_price"), Record: r.ID, OrderTime: r.EventTime, Updated: r.SourceTime, Delta: b.Delta}
		if r.Base != first.Base || r.Quote != first.Quote || r.Amounts["quantity"].Unit != first.Amounts["quantity"].Unit {
			reason = "mixed_units"
		}
		if e != nil || !b.Delta.Known() {
			reason = "invalid_execution"
		} else {
			v, _ := sign(b.Delta)
			row.Direction = "increase"
			if v < 0 {
				row.Direction = "decrease"
			}
			net, e = net.Add(b.Delta)
			if e != nil {
				reason = "arithmetic_error"
			}
		}
		if t.IsZero() || end.Before(t) || !t.After(prev) {
			reason = "ambiguous_order_sequence"
		}
		prev = end
		w.Orders = append(w.Orders, row)
	}
	if ambiguous {
		reason = "ambiguous_history"
	}
	if reason != "" {
		w.Status = reason
		return w
	}
	w.NetChange = net
	if pos == nil {
		return w
	}
	opened, closed := instant(pos.OpenTime), instant(pos.CloseTime)
	if opened.Before(instant(first.EventTime)) || opened.After(instant(first.SourceTime)) {
		w.Status = "opening_not_covered"
		return w
	}
	if !closed.IsZero() && (closed.Before(opened) || instant(orders[len(orders)-1].EventTime).After(closed) || prev.Before(closed)) {
		w.Status = "closing_not_covered"
		w.BalanceCheck = closeEvidence(k.side, orders, *pos)
		return w
	}
	for _, name := range []string{"max_qty", "closed_qty"} {
		if unit := pos.Amounts[name].Unit; unit != "" && first.Amounts["quantity"].Unit != "" && unit != first.Amounts["quantity"].Unit {
			w.Status = "mixed_units"
			w.BalanceCheck = "unit_mismatch"
			return w
		}
	}
	if !closed.IsZero() {
		w.BalanceCheck = balanceResult(k.side, orders, *pos)
	}
	cur, peak, reduced := zero(), zero(), zero()
	steps := make([]Behavior, len(orders))
	for i, r := range orders {
		b, e := Reconstruct(cur, qty(r, "quantity"), r.Side, r.PositionSide)
		if e != nil || b.Quality != domain.QualityKnown || i > 0 && cur == zero() {
			w.Status = "inconsistent_path"
			return w
		}
		steps[i] = b
		cur = b.After
		if cmp, _ := peak.Cmp(cur); cmp < 0 {
			peak = cur
		}
		reduced, e = reduced.Add(b.Closed)
		if e != nil {
			w.Status = "arithmetic_error"
			return w
		}
	}
	if !closed.IsZero() && cur != zero() {
		w.Status = "closing_conflict"
		return w
	}
	if !instant(pos.SourceTime).Before(prev) {
		if q := qty(*pos, "closed_qty"); q.Known() && q != reduced {
			w.Status = "closed_volume_conflict"
			return w
		}
		if q := qty(*pos, "max_qty"); q.Known() && q != peak {
			w.Status = "peak_conflict"
			return w
		}
	}
	w.Status = "opening_based_estimate"
	if !closed.IsZero() {
		w.Status = "historical_flat_candidate"
	}
	if _, cs, ok := walkOrders(orders, zero()); ok && len(cs) == 1 {
		w.Timing = &cs[0].CycleTiming
		w.LinearGross = cs[0].LinearGross
	}
	w.EstimatedAtLastOrder = cur
	for i := range steps {
		w.Orders[i].Candidate = &steps[i]
	}
	return w
}

func (s *PositionStudy) appendSeries(k positionKey, g *positionSeries) {
	sort.SliceStable(g.orders, func(i, j int) bool { return instant(g.orders[i].EventTime).Before(instant(g.orders[j].EventTime)) })

	add := func(w OrderWindow) {
		s.Counts[w.Status]++
		if w.BalanceCheck != "" {
			if w.Status == "closing_not_covered" {
				s.Counts["close_gap_"+w.BalanceCheck]++
			} else {
				s.Counts["hedge_check_"+w.BalanceCheck]++
			}
		}
		if w.History != nil && w.History.DurationMS != nil {
			s.Counts["binance_reported_duration"]++
		}
		if w.Timing != nil && w.Timing.HoldingMS != nil {
			s.Counts["binance_matched_duration"]++
		}
		for _, r := range w.Orders {
			if r.Direction != "" {
				s.Counts["orders_"+r.Direction+"_"+w.Direction]++
			}
			if r.Candidate != nil {
				s.Counts["binance_candidate_"+r.Candidate.Action]++
				s.Counts["action_"+r.Candidate.Action+"_"+w.Direction]++
			}
		}
		s.Windows = append(s.Windows, w)
	}
	lives := intervals(g.positions)
	start := 0
	var spanningUntil time.Time
	for i, v := range lives {
		p, a := v.p, v.start
		conflict := g.invalid || v.bad || !spanningUntil.Before(a)
		if v.bad {
			s.Counts["ambiguous_position_interval"]++
		}
		from := start
		for from < len(g.orders) && instant(g.orders[from].SourceTime).Before(a) {
			from++
		}
		if from > start {
			add(estimateWindow(k, g.orders[start:from], nil, g.invalid))
		}
		end := from
		for end < len(g.orders) {
			o := g.orders[end]
			placed, updated := instant(o.EventTime), instant(o.SourceTime)
			// An order placed after this close belongs to a gap or a later window.
			if !v.end.IsZero() && placed.After(v.end) {
				break
			}
			if i+1 < len(lives) {
				next := lives[i+1].start
				if !placed.Before(next) {
					break
				}
				if !updated.Before(next) {
					conflict = true
					if updated.After(spanningUntil) {
						spanningUntil = updated
					}
					s.Counts["order_spans_opening"]++
				}
			}
			end++
		}
		w := estimateWindow(k, g.orders[from:end], &p, conflict)
		if w.Status == "closing_not_covered" {
			s.gapMath("", k.side, g.orders[from:end], p)
		}
		add(w)
		start = end
	}
	if start < len(g.orders) {
		add(estimateWindow(k, g.orders[start:], nil, g.invalid))
	}
}

func EstimatePositions(ctx context.Context, path string) (PositionStudy, error) {
	db, e := openResearch(ctx, path)
	if e != nil {
		return PositionStudy{}, e
	}
	defer db.Close()
	report, e := inspectDB(ctx, db)
	if e != nil {
		return PositionStudy{}, e
	}
	return estimateDB(ctx, db, report)
}
func estimateDB(ctx context.Context, db *sql.DB, report Report) (PositionStudy, error) {
	s := PositionStudy{Scope: "retrospective only; unverified coverage; quantities at last observed order, never live", Counts: map[string]int{}}
	s.StudyVersion = "m03-position-5"
	s.Coverage = report.Coverage
	s.Publication = report.Publication
	s.Digest = report.Digest
	rows, e := db.QueryContext(ctx, `SELECT normalized,(SELECT min(rtrim(e.observed,'Z'))||'Z' FROM evidence e WHERE e.record_id=record.id) FROM record WHERE (source='binance_copy' AND kind IN ('order','position')) OR (source='911quant' AND kind IN ('event','history')) ORDER BY id`)
	if e != nil {
		return s, e
	}
	defer rows.Close()
	groups := map[positionKey]*positionSeries{}
	var keys []positionKey
	observed := map[string]domain.Timestamp{}
	var radar []Record
	versions := map[string]int{}
	for rows.Next() {
		var raw []byte
		var r Record
		var obs *string
		if e = rows.Scan(&raw, &obs); e != nil {
			return s, e
		}
		if e = json.Unmarshal(raw, &r); e != nil {
			return s, e
		}
		if obs != nil {
			observed[r.ID] = timestamp(*obs)
		}
		if r.Kind == "history" {
			h := RadarHistoryRow{Record: r.ID, Trader: r.Trader.ExternalID, Symbol: r.Symbol, Side: r.ReportedSide, Opened: r.OpenTime, Closed: r.CloseTime, FirstObservedUTC: observed[r.ID], Facts: historyFacts(r)}
			if b, ok := r.Flags["complete"]; ok {
				h.Complete = &b
			}
			s.RadarHistory = append(s.RadarHistory, h)
			s.Counts["radar_history_versions"]++
			continue
		}
		if r.Kind == "event" {
			radar = append(radar, r)
			versions[r.EventKey]++
			continue
		}
		side := string(r.PositionSide)
		if r.Kind == "position" {
			side = strings.ToUpper(strings.TrimSpace(r.ReportedSide))
		}
		if r.Kind == "order" {
			s.Counts["order_unit_"+quantityEvidence(r)]++
			if !r.Side.Valid() {
				r.Side = domain.Side(strings.ToUpper(strings.TrimSpace(r.ReportedSide)))
				if r.Side.Valid() {
					s.Counts["normalized_order_side"]++
				}
			}
			switch {
			case r.Symbol == "":
				s.Counts["unsupported_missing_symbol"]++
			case r.Trader.ExternalID == "":
				s.Counts["unsupported_missing_trader"]++
			case !r.Side.Valid():
				s.Counts["unsupported_buy_sell"]++
			case !r.PositionSide.Valid():
				s.Counts["unsupported_position_side"]++
			case side == "BOTH":
				s.Counts["net_order"]++
			}
		}
		if r.Symbol == "" || r.Trader.ExternalID == "" || (side != "LONG" && side != "SHORT" && !(side == "BOTH" && r.Kind == "order")) || r.Kind == "order" && !r.Side.Valid() {
			s.Counts["unsupported_"+r.Kind]++
			continue
		}
		k := positionKey{r.Trader.ExternalID, r.Symbol, r.Market, r.ContractType, side}
		g := groups[k]
		if g == nil {
			g = &positionSeries{}
			groups[k] = g
			keys = append(keys, k)
		}
		if r.Kind == "order" {
			g.orders = append(g.orders, r)
			if instant(r.EventTime).IsZero() || instant(r.SourceTime).Before(instant(r.EventTime)) {
				g.invalid = true
			}
		} else if instant(r.OpenTime).IsZero() {
			s.Counts["missing_open_time"]++
			g.invalid = true
		} else {
			g.positions = append(g.positions, r)
		}
	}
	if e = rows.Err(); e != nil {
		return s, e
	}
	for _, r := range radar {
		s.radarChange(r, versions[r.EventKey] > 1)
		s.Radar[len(s.Radar)-1].FirstObservedUTC = observed[r.ID]
	}
	for _, k := range keys {
		if e = ctx.Err(); e != nil {
			return s, e
		}
		if k.side == "BOTH" {
			s.netSeries(k, groups)
			x := &s.NetOrders[len(s.NetOrders)-1]
			x.FirstObservedUTC = observed[x.LastRecord]
			continue
		}
		first := len(s.Windows)
		s.appendSeries(k, groups[k])
		if len(groups[k].orders) > 0 {
			l := orderLedger(k, groups[k], s.Windows[first:])
			for i := range l.Steps {
				l.Steps[i].FirstObservedUTC = observed[l.Steps[i].Record]
			}
			tail := tailAfterClose(k, groups[k], s.Windows[first:])
			if tail != nil {
				for i := range tail.Steps {
					tail.Steps[i].FirstObservedUTC = observed[tail.Steps[i].Record]
				}
				s.Counts[tail.Status]++
				s.AfterClose = append(s.AfterClose, *tail)
			}
			x := lastOrder(l, tail, s.Windows[first:], groups[k].orders, observed)
			s.LastOrders = append(s.LastOrders, x)
			if !x.Quantity.Known() {
				s.Counts["last_unknown"]++
			} else if x.Quantity == zero() {
				s.Counts["last_flat_estimate"]++
			} else {
				s.Counts["last_nonzero_estimate"]++
			}
			s.Counts["ledger_"+l.Status]++
			if l.Status == "anchor_conflict" {
				s.Counts["anchor_reason_"+l.ConflictReason]++
			}
			for _, c := range l.MinimumScenarioCycles {
				if c.Ended && !c.PartialStart {
					s.Counts["minimum_scenario_closed_cycles"]++
				}
			}
			for _, c := range l.AnchoredCycles {
				if c.Ended && !c.PartialStart {
					s.Counts["anchored_closed_candidates"]++
				}
			}
			s.OrderLedgers = append(s.OrderLedgers, l)
		}
	}
	if len(s.Windows)+len(s.Radar)+len(s.RadarHistory)+len(s.NetOrders) == 0 {
		return s, fmt.Errorf("no supported position evidence")
	}
	return s, nil
}
