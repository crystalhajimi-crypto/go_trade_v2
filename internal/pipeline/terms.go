package pipeline

import (
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// An externally reviewed, versioned specification for exactly one aggregate
// order. The proof must cover the API field semantics, not just the symbol.
type OrderTerms struct {
	RecordID    string         `json:"record_id"`
	Proof       string         `json:"proof"`
	Symbol      string         `json:"symbol"`
	Market      string         `json:"market"`
	Contract    string         `json:"contract_type"`
	Base        string         `json:"base"`
	Quote       string         `json:"quote"`
	Unit        string         `json:"quantity_unit"`
	BasePerUnit domain.Decimal `json:"base_per_unit"`
	PnLCurrency string         `json:"pnl_currency"`
	ValidFrom   time.Time      `json:"valid_from"`
	ValidUntil  time.Time      `json:"valid_until"`
	KnownAt     time.Time      `json:"known_at"`
}

// Return a local copy only. No evidence or historical publication is amended.
// Before and After retain the source quantity dimension throughout a chain.
func (p *OrderTerms) apply(r Record, processed time.Time) (Record, string) {
	if p == nil {
		return r, "missing_terms"
	}
	if r.Kind != "order" || r.Trader.Source != "binance_copy" || r.ID == "" || p.RecordID != r.ID || strings.TrimSpace(p.Proof) == "" || p.Symbol != r.Symbol || p.Base == "" || p.Quote == "" || p.Base == p.Quote || p.Contract == "" || p.Market == "" {
		return r, "invalid_terms"
	}
	if p.ValidFrom.IsZero() || p.KnownAt.IsZero() || p.KnownAt.After(processed) || instant(r.EventTime).Before(p.ValidFrom) || !instant(r.SourceTime).Before(p.ValidUntil) {
		return r, "terms_time"
	}
	if r.Market != "" && r.Market != p.Market || r.ContractType != "" && r.ContractType != p.Contract || r.Base != "" && r.Base != p.Base || r.Quote != "" && r.Quote != p.Quote {
		return r, "instrument_conflict"
	}
	q := r.Amounts["quantity"]
	if q.Unit != "" && q.Unit != p.Unit {
		return r, "quantity_unit_conflict"
	}
	if p.Unit != p.Base && p.Unit != "CONTRACT" || p.Unit == p.Base && p.BasePerUnit.String() != "1" {
		return r, "invalid_multiplier"
	}
	converted, err := q.Amount.Value.Mul(p.BasePerUnit)
	if n, _ := sign(converted); err != nil || n <= 0 {
		return r, "invalid_multiplier"
	}
	pnl := r.Amounts["reported_pnl"]
	if pnl.Unit != "" && p.PnLCurrency != "" && pnl.Unit != p.PnLCurrency {
		return r, "pnl_currency_conflict"
	}
	r.Base, r.Quote, r.Market, r.ContractType = p.Base, p.Quote, p.Market, p.Contract
	q.Unit = p.Unit
	r.Amounts = map[string]Value{"quantity": q}
	return r, ""
}
