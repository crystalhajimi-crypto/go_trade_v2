package pipeline

import (
	"sort"
	"strings"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// All fields are retrospective hypotheses conditional on complete, ordered
// executions in one quantity unit. Never infer a true flat position from a
// minimum of the observed path. Flat anchors are independent position evidence.
type OrderLedger struct {
	Trader, Symbol, Direction, Market, Contract, BaseAsset, QuoteAsset, Unit string
	Status, ConflictReason                                                   string
	MinimumInitial, MinimumFinal, NetChange                                  domain.Decimal
	AnchorInitial, AnchorFinal                                               domain.Decimal
	Anchors                                                                  []FlatCheck
	Steps                                                                    []LedgerStep
	MinimumScenarioCycles, AnchoredCycles                                    []Cycle
}
type FlatCheck struct {
	Position, Boundary       string
	At                       domain.Timestamp
	ImpliedInitial, Residual domain.Decimal
}
type LedgerStep struct {
	FirstObservedUTC domain.Timestamp
	PreviousOrderMS  *int64
	Record           string
	Time, Updated    domain.Timestamp
	Delta, Price     domain.Decimal
	MinimumScenario  LedgerState
	Anchored         *LedgerState `json:",omitempty"`
}
type LedgerState struct {
	ActionSide                   string
	LinearGross                  domain.Decimal
	SameActionIntervalMS         *int64
	Before, After, LinearAverage domain.Decimal
	Action                       string
	Cycle                        int
}
type Cycle struct {
	FinalLinearAverage domain.Decimal
	CycleTiming
	EntryQuantity, LinearGross                 domain.Decimal
	lastReduction                              domain.Timestamp
	Number, FirstStep, LastStep                int
	PartialStart, Ended                        bool
	Initial, Final, Peak, Increased, Decreased domain.Decimal
	Adds, Reductions                           int
}

func nextAverage(prev domain.Decimal, b Behavior, price domain.Decimal) domain.Decimal {
	if b.Action == "close" {
		return domain.Decimal{}
	}
	if b.Action == "reduce" {
		return prev
	}
	if s, e := sign(price); e != nil || s <= 0 {
		return domain.Decimal{}
	}
	if b.Action == "open" {
		return price
	}
	// Keep missing entry cost unknown until a subsequent flat-to-open.
	if !prev.Known() {
		return domain.Decimal{}
	}
	a, e := prev.Mul(b.Before)
	if e != nil {
		return domain.Decimal{}
	}
	d, e := price.Mul(b.Opened)
	if e != nil {
		return domain.Decimal{}
	}
	total, e := a.Add(d)
	if e != nil {
		return domain.Decimal{}
	}
	avg, e := total.Quo(b.After, 16)
	if e != nil {
		return domain.Decimal{}
	}
	return avg
}

func walkOrders(rows []Record, start domain.Decimal) ([]LedgerState, []Cycle, bool) {
	cur := start
	var avg domain.Decimal
	var cycles []Cycle
	states := make([]LedgerState, len(rows))
	for i, r := range rows {
		b, e := Reconstruct(cur, qty(r, "quantity"), r.Side, r.PositionSide)
		if e != nil || b.Quality != domain.QualityKnown {
			return nil, nil, false
		}
		if i == 0 || cur == zero() {
			cycles = append(cycles, Cycle{Number: len(cycles) + 1, FirstStep: i + 1, PartialStart: cur != zero(), Initial: cur, Peak: cur, Increased: zero(), Decreased: zero()})
		}
		c := &cycles[len(cycles)-1]
		c.LastStep = i + 1
		c.Final = b.After
		c.Ended = b.After == zero()
		v, _ := b.After.Cmp(c.Peak)
		if v > 0 {
			c.Peak = b.After
		}
		c.Increased, e = c.Increased.Add(b.Opened)
		if e != nil {
			return nil, nil, false
		}
		c.Decreased, e = c.Decreased.Add(b.Closed)
		if e != nil {
			return nil, nil, false
		}
		if b.Action == "add" {
			c.Adds++
		}
		if b.Action == "reduce" {
			c.Reductions++
		}
		pnl, gap := c.observe(i, r, b, avg, v > 0)
		avg = nextAverage(avg, b, qty(r, "avg_price"))
		c.FinalLinearAverage = avg
		states[i] = LedgerState{Before: cur, After: b.After, LinearAverage: avg, Action: b.Action, Cycle: c.Number, ActionSide: b.Action + "_" + strings.ToLower(string(r.PositionSide)), LinearGross: pnl, SameActionIntervalMS: gap}
		cur = b.After
	}
	return states, cycles, true
}

// A boundary must intersect exactly one order's placement/update interval.
// A close corresponds to inventory AFTER the order, an open to BEFORE it.
func (l *OrderLedger) checkBoundary(at domain.Timestamp, id, kind string, prefix []domain.Decimal) int {
	t := instant(at)
	if t.IsZero() {
		return -1
	}
	i := sort.Search(len(l.Steps), func(i int) bool { return !instant(l.Steps[i].Updated).Before(t) })
	if i == len(l.Steps) || instant(l.Steps[i].Time).After(t) {
		return -1
	}
	if kind == "close" {
		i++
	}
	initial, e := zero().Sub(prefix[i])
	if e != nil {
		return -1
	}
	l.Anchors = append(l.Anchors, FlatCheck{Position: id, Boundary: kind, At: at, ImpliedInitial: initial})
	return i
}
func orderLedger(k positionKey, g *positionSeries, windows []OrderWindow) OrderLedger {
	rows := g.orders
	l := OrderLedger{Trader: k.trader, Symbol: k.symbol, Direction: k.side, Market: k.market, Contract: k.contract, Status: "minimum_scenario_only"}
	// Whole stream, with no split or reset at reported position boundaries.
	w := estimateWindow(k, rows, nil, false)
	l.BaseAsset, l.QuoteAsset, l.Unit = w.BaseAsset, w.QuoteAsset, w.Unit
	if !w.NetChange.Known() {
		l.Status = w.Status
		return l
	}
	prefix := make([]domain.Decimal, len(rows)+1)
	prefix[0] = zero()
	low := zero()
	for i, x := range w.Orders {
		p, e := prefix[i].Add(x.Delta)
		if e != nil {
			l.Status = "arithmetic_error"
			return l
		}
		prefix[i+1] = p
		if n, _ := p.Cmp(low); n < 0 {
			low = p
		}
		var gap *int64
		if i > 0 {
			gap = elapsed(w.Orders[i-1].OrderTime, x.OrderTime)
		}
		l.Steps = append(l.Steps, LedgerStep{PreviousOrderMS: gap, Record: x.Record, Time: x.OrderTime, Updated: x.Updated, Delta: x.Delta, Price: x.AvgPrice})
	}
	start, e := zero().Sub(low)
	if e != nil {
		l.Status = "arithmetic_error"
		return l
	}
	minStates, cycles, ok := walkOrders(rows, start)
	if !ok {
		l.Status = "arithmetic_error"
		return l
	}
	l.MinimumInitial = start
	l.NetChange = w.NetChange
	l.MinimumFinal = minStates[len(rows)-1].After
	l.MinimumScenarioCycles = cycles
	for i := range minStates {
		l.Steps[i].MinimumScenario = minStates[i]
	}
	pivot := -1
	conflict := g.invalid
	if conflict {
		l.ConflictReason = "invalid_history"
	}
	for _, p := range windows {
		if p.PositionRecord == "" {
			continue
		}
		if !instant(p.Closed).IsZero() && (instant(p.Closed).Before(instant(p.Opened)) || strings.EqualFold(p.ReportedStatus, "OPEN")) {
			conflict = true
			l.ConflictReason = "invalid_boundary"
		}
		if j := l.checkBoundary(p.Opened, p.PositionRecord, "open", prefix); j >= 0 {
			pivot = j
		}
		if j := l.checkBoundary(p.Closed, p.PositionRecord, "close", prefix); j >= 0 {
			pivot = j
		}
		switch p.Status {
		case "mixed_units", "peak_conflict", "closed_volume_conflict", "closing_conflict", "ambiguous_history", "inconsistent_path":
			conflict = true
			l.ConflictReason = p.Status
		}
	}
	if pivot < 0 {
		if conflict {
			l.Status = "history_conflict"
		}
		return l
	}
	// Walk backwards from a reported flat point, then independently replay
	// forward. Compare every anchor, including those in other cycles.
	reverse := make([]domain.Decimal, pivot+1)
	reverse[pivot] = zero()
	for i := pivot - 1; i >= 0; i-- {
		reverse[i], e = reverse[i+1].Sub(l.Steps[i].Delta)
		if e != nil {
			l.Status = "arithmetic_error"
			return l
		}
	}
	initial := reverse[0]
	if n, _ := initial.Cmp(start); n < 0 {
		l.ConflictReason = "below_minimum"
		conflict = true
	}
	for i, a := range l.Anchors {
		d, e := initial.Sub(a.ImpliedInitial)
		if e != nil || d != zero() {
			l.ConflictReason = "incompatible_anchors"
			conflict = true
		}
		l.Anchors[i].Residual = d
	}
	if conflict {
		l.Status = "anchor_conflict"
		return l
	}
	states, verified, ok := walkOrders(rows, initial)
	if !ok {
		l.Status = "invalid_reverse_path"
		return l
	}
	for i := 0; i < pivot; i++ {
		if states[i].Before != reverse[i] || states[i].After != reverse[i+1] {
			l.Status = "reverse_mismatch"
			return l
		}
	}
	for _, p := range windows {
		if p.PositionRecord == "" || len(p.Orders) == 0 {
			continue
		}
		i := sort.Search(len(l.Steps), func(i int) bool { return !instant(l.Steps[i].Time).Before(instant(p.Orders[0].OrderTime)) })
		end := i + len(p.Orders) - 1
		if end >= len(states) || states[i].Cycle != states[end].Cycle {
			l.Status = "lifecycle_conflict"
			return l
		}
		if p.EstimatedAtLastOrder.Known() && p.EstimatedAtLastOrder != states[end].After {
			l.Status = "window_conflict"
			return l
		}
	}
	l.Status = "anchored_estimate"
	l.AnchorInitial = initial
	l.AnchorFinal = states[len(rows)-1].After
	l.AnchoredCycles = verified
	for i := range states {
		l.Steps[i].Anchored = &states[i]
	}
	return l
}
