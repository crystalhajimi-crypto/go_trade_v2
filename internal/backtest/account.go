package backtest

import (
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

type Summary struct {
	Balance    string  `json:"balance"`
	Equity     string  `json:"equity"`
	Realized   string  `json:"realized"`
	Unrealized string  `json:"unrealized"`
	Fees       string  `json:"fees"`
	Funding    string  `json:"funding"`
	Net        string  `json:"net_pnl"`
	Return     string  `json:"cumulative_return"`
	Drawdown   string  `json:"max_drawdown"`
	Closed     int     `json:"closed"`
	Wins       int     `json:"wins"`
	WinRate    *string `json:"win_rate"`
}
type Point struct {
	At       time.Time `json:"at"`
	Balance  string    `json:"balance"`
	Equity   string    `json:"equity"`
	Drawdown string    `json:"drawdown"`
	Return   string    `json:"cumulative_return"`
}
type Position struct {
	ID         int                    `json:"position_id"`
	Trader     domain.SourceTraderKey `json:"trader"`
	Instrument domain.InstrumentKey   `json:"instrument"`
	Side       domain.PositionSide    `json:"side"`
	Opened     time.Time              `json:"opened_at"`
	Closed     *time.Time             `json:"closed_at"`
	Quantity   string                 `json:"quantity"`
	Average    string                 `json:"average_entry"`
	Settled    string                 `json:"settled_net"`
	Unrealized string                 `json:"unrealized"`
}
type Payment struct {
	At       time.Time `json:"at"`
	Position int       `json:"position_id"`
	Rate     string    `json:"rate"`
	Mark     string    `json:"mark"`
	Amount   string    `json:"amount"`
	Balance  string    `json:"balance"`
}
type Trade struct {
	Position    int       `json:"position_id"`
	Seq         int64     `json:"seq"`
	Signal      string    `json:"signal_id"`
	Event       string    `json:"event_id"`
	Record      string    `json:"record_id"`
	Watch       string    `json:"watch_publication"`
	Publication string    `json:"publication"`
	Observed    time.Time `json:"observed_at"`
	Available   time.Time `json:"available_at"`
	At          time.Time `json:"filled_at"`
	Action      string    `json:"action"`
	Open        string    `json:"open"`
	Price       string    `json:"fill_price"`
	Quantity    string    `json:"quantity"`
	Remaining   string    `json:"remaining"`
	Before      string    `json:"equity_before"`
	Fee         string    `json:"fee"`
	Realized    string    `json:"realized"`
	Balance     string    `json:"balance"`
	Equity      string    `json:"equity"`
}

// Immutable rational operations. Quantize recurrent postings and quantities
// at 18 decimal places so denominators cannot grow with replay length.
type number = *big.Rat

func zero() number           { return new(big.Rat) }
func add(a, b number) number { return zero().Add(a, b) }
func sub(a, b number) number { return zero().Sub(a, b) }
func mul(a, b number) number { return zero().Mul(a, b) }
func div(a, b number) number { return zero().Quo(a, b) }
func signed(v number, side domain.PositionSide) number {
	if side == domain.Short {
		return zero().Neg(v)
	}
	return v
}
func str(v number) string   { return strings.TrimRight(strings.TrimRight(v.FloatString(18), "0"), ".") }
func round(v number) number { r, _ := zero().SetString(v.FloatString(18)); return r }
func parse(s string) number {
	d, err := domain.ParseDecimal(s)
	if err != nil || len(s) > 40 {
		return nil
	}
	_, frac, _ := strings.Cut(s, ".")
	if len(frac) > 18 {
		return nil
	}
	r, _ := zero().SetString(d.String())
	return r
}

type key struct {
	trader     domain.SourceTraderKey
	instrument domain.InstrumentKey
	side       domain.PositionSide
}
type holding struct {
	id             int
	qty, cost, net number
	source         domain.Decimal
}
type account struct {
	r                                                                       *Report
	initial, balance, fee, slip, size, peak, worst, fees, funding, realized number
	active                                                                  map[key]*holding
	prices                                                                  map[domain.InstrumentKey]number
}

func newAccount(r *Report) (*account, error) {
	c := r.Config
	i, f, s, v := parse(c.Initial), parse(c.Fee), parse(c.Slip), parse(c.Size)
	limit := big.NewRat(10000, 1)
	if i == nil || f == nil || s == nil || v == nil || i.Sign() <= 0 || v.Sign() <= 0 || f.Sign() < 0 || s.Sign() < 0 || f.Cmp(limit) >= 0 || s.Cmp(limit) >= 0 ||
		(c.Mode != "fixed" && c.Mode != "equity_ratio") || (c.Mode == "equity_ratio" && v.Cmp(big.NewRat(1, 1)) > 0) {
		return nil, errors.New("invalid mode, capital, size or cost")
	}
	return &account{r: r, initial: i, balance: i, peak: i, worst: zero(), fee: div(f, limit), slip: div(s, limit), size: v, fees: zero(), funding: zero(), realized: zero(), active: map[key]*holding{}}, nil
}
func (a *account) mark(m Minute) error {
	a.prices = map[domain.InstrumentKey]number{}
	for k, v := range m.Opens {
		x := parse(v)
		if k.Validate() != nil || x == nil || x.Sign() <= 0 {
			return ErrNotReady
		}
		a.prices[k] = x
	}
	for k, f := range m.Funding {
		if k.Validate() != nil || parse(f.Rate) == nil || parse(f.Mark) == nil || parse(f.Mark).Sign() <= 0 {
			return ErrNotReady
		}
	}
	var keys []key
	for k := range a.active {
		if a.prices[k.instrument] == nil {
			return domain.ErrGap
		}
		if _, ok := m.Funding[k.instrument]; ok {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return a.active[keys[i]].id < a.active[keys[j]].id })
	for _, k := range keys {
		h := a.active[k]
		f := m.Funding[k.instrument]
		amount := round(sub(zero(), signed(mul(mul(h.qty, parse(f.Mark)), parse(f.Rate)), k.side)))
		h.net = add(h.net, amount)
		a.funding = add(a.funding, amount)
		a.balance = add(a.balance, amount)
		a.r.Funding = append(a.r.Funding, Payment{m.At.UTC(), h.id, f.Rate, f.Mark, str(amount), str(a.balance)})
	}
	return nil
}
func (a *account) value() (number, number) {
	eq, gross := a.balance, zero()
	for k, h := range a.active {
		value := round(mul(h.qty, a.prices[k.instrument]))
		pnl := signed(sub(value, h.cost), k.side)
		a.r.Positions[h.id-1].Unrealized = str(pnl)
		eq = add(eq, pnl)
		gross = add(gross, value)
	}
	return eq, gross
}
func (a *account) fill(o order, at time.Time) error {
	e, s := o.e, o.d.Signal
	k := key{e.Trader, e.Instrument, e.PositionSide}
	open := a.prices[k.instrument]
	if open == nil {
		return domain.ErrGap
	}
	eq, gross := a.value()
	h := a.active[k]
	if (h == nil) != (e.Action == "open") || h != nil && h.source != e.Before {
		return fmt.Errorf("%w: discontinuous position", ErrNotReady)
	}
	closing := o.d.Intent.ReduceOnly
	delta := signed(mul(open, a.slip), k.side)
	if closing {
		delta = sub(zero(), delta)
	}
	price := round(add(open, delta))
	if price.Sign() <= 0 {
		return ErrNotReady
	}
	qty, pnl := zero(), zero()
	if !closing {
		size := a.size
		if a.r.Config.Mode == "equity_ratio" {
			size = round(mul(size, eq))
		}
		if size.Sign() <= 0 || add(gross, size).Cmp(eq) > 0 {
			return errors.New("insufficient unlevered equity")
		}
		qty = round(div(size, price))
		if h == nil {
			h = &holding{len(a.r.Positions) + 1, zero(), zero(), zero(), e.Before}
			a.active[k] = h
			a.r.Positions = append(a.r.Positions, Position{ID: h.id, Trader: k.trader, Instrument: k.instrument, Side: k.side, Opened: at})
		}
		h.qty = add(h.qty, qty)
		h.cost = add(h.cost, round(mul(qty, price)))
	} else {
		qty = h.qty
		if e.Action == "reduce" {
			q, b := parse(e.Quantity.String()), parse(e.Before.String())
			if q == nil || b == nil || b.Sign() <= 0 {
				return ErrNotReady
			}
			qty = round(mul(h.qty, div(q, b)))
			if qty.Cmp(h.qty) >= 0 {
				return ErrNotReady
			}
		}
		basis := round(mul(h.cost, div(qty, h.qty)))
		pnl = signed(sub(round(mul(qty, price)), basis), k.side)
		h.qty = sub(h.qty, qty)
		h.cost = sub(h.cost, basis)
	}
	if qty.Sign() <= 0 {
		return errors.New("quantity below simulation precision")
	}
	fee := round(mul(mul(price, qty), a.fee))
	h.source = e.After
	h.net = add(h.net, sub(pnl, fee))
	a.balance = add(a.balance, sub(pnl, fee))
	a.fees = add(a.fees, fee)
	a.realized = add(a.realized, pnl)
	p := &a.r.Positions[h.id-1]
	p.Quantity = str(h.qty)
	p.Settled = str(h.net)
	if h.qty.Sign() == 0 {
		p.Closed = &at
		p.Unrealized = "0"
		delete(a.active, k)
		a.r.Summary.Closed++
		if h.net.Sign() > 0 {
			a.r.Summary.Wins++
		}
	} else {
		p.Average = str(div(h.cost, h.qty))
	}
	after, _ := a.value()
	a.r.Trades = append(a.r.Trades, Trade{h.id, o.d.Seq, s.ID, e.EventID, e.RecordID, s.WatchPublication, s.Publication, s.ObservedAt, s.AvailableAt, at, s.Action, str(open), str(price), str(qty), str(h.qty), str(eq), str(fee), str(pnl), str(a.balance), str(after)})
	return nil
}
func (a *account) sample(at time.Time) {
	eq, _ := a.value()
	if eq.Cmp(a.peak) > 0 {
		a.peak = eq
	}
	dd := div(sub(a.peak, eq), a.peak)
	if dd.Cmp(a.worst) > 0 {
		a.worst = dd
	}
	a.r.Curve = append(a.r.Curve, Point{at, str(a.balance), str(eq), str(dd), str(div(sub(eq, a.initial), a.initial))})
}
func (a *account) finish() {
	eq, _ := a.value()
	s := &a.r.Summary
	s.Balance = str(a.balance)
	s.Equity = str(eq)
	s.Realized = str(a.realized)
	s.Unrealized = str(sub(eq, a.balance))
	s.Fees = str(a.fees)
	s.Funding = str(a.funding)
	s.Net = str(sub(eq, a.initial))
	s.Return = str(div(sub(eq, a.initial), a.initial))
	s.Drawdown = str(a.worst)
	if s.Closed > 0 {
		v := str(big.NewRat(int64(s.Wins), int64(s.Closed)))
		s.WinRate = &v
	}
	for _, h := range a.active {
		a.r.Positions[h.id-1].Settled = str(h.net)
	}
}

// Check the exported ledger independently of the accumulator before publication.
func (a *account) reconcile() error {
	cash := a.initial
	for _, t := range a.r.Trades {
		cash = add(cash, sub(read(t.Realized), read(t.Fee)))
	}
	for _, p := range a.r.Funding {
		cash = add(cash, read(p.Amount))
	}
	settled, marked := a.initial, zero()
	for _, p := range a.r.Positions {
		settled = add(settled, read(p.Settled))
		marked = add(marked, read(p.Unrealized))
	}
	if cash.Cmp(settled) != 0 || cash.Cmp(a.balance) != 0 || str(add(cash, marked)) != a.r.Summary.Equity {
		return errors.New("ledger reconciliation failed")
	}
	return nil
}

// read accepts only canonical numbers emitted by str.
func read(s string) number { v, _ := zero().SetString(s); return v }
