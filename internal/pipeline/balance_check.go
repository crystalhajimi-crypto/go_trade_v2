package pipeline

import (
	"fmt"
	"math/big"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// Recompute complete-window totals from unsigned executions and raw sides.
// Do not consume reconstructed actions, inferred opening balances or PnL.
func balanceResult(side string, rows []Record, p Record) string {
	if len(rows) == 0 || instant(p.CloseTime).IsZero() {
		return "unavailable"
	}
	last := rows[len(rows)-1]
	if instant(p.SourceTime).Before(instant(last.SourceTime)) {
		return "stale"
	}
	return balanceMath(side, rows, p)
}

// Mathematical consistency is independent of time coverage. Never use this
// alone to establish an anchor or authorize a decision.
func balanceMath(side string, rows []Record, p Record) string {
	if len(rows) == 0 || (side != "LONG" && side != "SHORT") {
		return "invalid"
	}
	unit := rows[0].Amounts["quantity"].Unit
	for _, f := range []string{"max_qty", "closed_qty"} {
		if !qty(p, f).Known() {
			return "missing_totals"
		}
		if p.Amounts[f].Unit != unit {
			return "unit_mismatch"
		}
	}
	var cur, peak, closed big.Rat
	for i, r := range rows {
		q, ok := new(big.Rat).SetString(qty(r, "quantity").String())
		if !ok || q.Sign() <= 0 || !r.Side.Valid() || r.Amounts["quantity"].Unit != unit {
			return "invalid"
		}
		if (side == "LONG") == (r.Side == domain.Buy) {
			cur.Add(&cur, q)
		} else {
			cur.Sub(&cur, q)
			closed.Add(&closed, q)
		}
		if cur.Sign() < 0 || cur.Sign() == 0 && i+1 < len(rows) {
			return "path_conflict"
		}
		if cur.Cmp(&peak) > 0 {
			peak.Set(&cur)
		}
	}
	if cur.Sign() != 0 {
		return "residual"
	}
	for _, c := range []struct {
		name string
		got  *big.Rat
	}{{"max_qty", &peak}, {"closed_qty", &closed}} {
		want, ok := new(big.Rat).SetString(qty(p, c.name).String())
		if !ok || c.got.Cmp(want) != 0 {
			return c.name + "_conflict"
		}
	}
	if unit == "" {
		return "raw_match"
	}
	return "unit_match"
}

// Each order has exactly one owning stream. Matched net windows reference
// that stream; they are not additional orders.
func (s *PositionStudy) reconcileOrders(expected int64) error {
	ids := map[string]bool{}
	add := func(rows []OrderChange) error {
		for _, r := range rows {
			if r.Record == "" || ids[r.Record] {
				return fmt.Errorf("duplicate or empty execution reference")
			}
			ids[r.Record] = true
		}
		return nil
	}
	seen := map[string]bool{}
	for _, net := range s.NetOrders {
		if e := add(net.Changes); e != nil {
			return e
		}
		for _, w := range net.Matched {
			if seen[w.PositionRecord] {
				return fmt.Errorf("duplicate net position match")
			}
			seen[w.PositionRecord] = true
		}
	}
	for _, w := range s.Windows {
		if e := add(w.Orders); e != nil {
			return e
		}
		if w.Status == "missing_orders" {
			if seen[w.PositionRecord] {
				s.Counts["missing_window_matched_by_net"]++
			} else {
				s.Counts["missing_window_unmatched"]++
			}
		}
	}
	n := len(ids) + s.Counts["unsupported_order"]
	if int64(n) != expected {
		return fmt.Errorf("order accounting mismatch")
	}
	s.Counts["orders_accounted"] = n
	s.Counts["unique_stream_orders"] = len(ids)
	return nil
}
