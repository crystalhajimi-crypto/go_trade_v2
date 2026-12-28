package pipeline

import (
	"strings"
)

// The base asset is metadata. A matching symbol is useful for investigating
// a missing unit, but says nothing about coin vs contracts or multipliers.
func quantityEvidence(r Record) string {
	u := strings.TrimSpace(r.Amounts["quantity"].Unit)
	if u != "" && !strings.EqualFold(u, "executedQty_raw") {
		return "explicit"
	}
	if r.Base == "" || r.Quote == "" {
		return "missing_assets"
	}
	if r.Symbol == r.Base+r.Quote {
		return "base_quote_only"
	}
	return "symbol_unconfirmed"
}

// Recheck stored behavior at consumption time, including old publications.
func radarEvidence(r Record) string {
	b, a, q := r.Amounts["before_qty"], r.Amounts["after_qty"], r.Amounts["quantity"]
	if quantityEvidence(r) != "explicit" || b.Unit != q.Unit || a.Unit != q.Unit {
		return "unit_conflict"
	}
	if !q.Amount.Value.Known() {
		return "missing_quantity"
	}
	d, e := a.Amount.Value.Sub(b.Amount.Value)
	if e != nil {
		return "missing_delta"
	}
	if n, _ := sign(d); n < 0 {
		d, e = zero().Sub(d)
	}
	if e != nil {
		return "invalid_delta"
	}
	if d != q.Amount.Value {
		if d == zero() {
			return "unchanged"
		}
		if n, _ := sign(q.Amount.Value); n < 0 {
			return "negative"
		}
		return "delta_conflict"
	}
	return "matched"
}

// A delayed close can still have a consistent path. Keep that finding
// independent of timestamp coverage and never synthesize a fill.
func closeEvidence(side string, rows []Record, p Record) string {
	if len(rows) == 0 || instant(p.CloseTime).IsZero() || instant(p.CloseTime).Before(instant(p.OpenTime)) {
		return "invalid_boundary"
	}
	if instant(p.SourceTime).Before(instant(p.CloseTime)) {
		return "stale_history"
	}
	return balanceResult(side, rows, p)
}
