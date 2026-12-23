package pipeline

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// kindAliases are explicitly supported by the pinned M01 compact/runtime schema.
func kindAlias(source, kind string) string {
	if source == "911quant" {
		kind = strings.TrimPrefix(kind, "radar:")
		switch kind {
		case "trader", "position", "event", "history":
			return kind
		}
	}
	if source == "binance_copy" {
		switch kind {
		case "order", "position", "detail", "copier", "ranking":
			return kind
		case "trader_detail_snapshots":
			return "detail"
		case "copier_snapshots":
			return "copier"
		case "trader_snapshots":
			return "ranking"
		}
	}
	return ""
}

type spec struct{ name, field, unitField, fixedUnit string }

// Keep reported values even when their unit is unproven; never derive net
// PnL/ROI, notional or account equity from unrelated fields.
func value(m map[string]any, s spec) Value {
	unit := s.fixedUnit
	if s.unitField != "" {
		unit = str(m[s.unitField])
	}
	v := Value{Unit: unit}
	if x, exists := m[s.field]; !exists || x == nil {
		v.Amount = domain.DecimalObservation{Quality: domain.QualityMissing, Reason: "source_field_absent"}
	} else if d, err := decimal(x); err != nil {
		v.Amount = domain.DecimalObservation{Quality: domain.QualityConflict, Reason: "invalid_decimal"}
	} else {
		v.Amount = domain.DecimalObservation{Value: d, Quality: domain.QualityKnown}
	}
	return v
}

func normalize(source, id, kind string, m map[string]any) (Record, error) {
	r := Record{Trader: domain.SourceTraderKey{Source: domain.SourceID(source), ExternalID: id}, Kind: kindAlias(source, kind), Amounts: map[string]Value{}, Flags: map[string]bool{}, Issues: []string{}}
	if err := r.Trader.Validate(); err != nil || r.Kind == "" {
		return r, fmt.Errorf("unmapped identity or dataset")
	}
	b, err := json.Marshal(m)
	if err != nil {
		return r, err
	}
	r.ContentHash = digest(b)
	r.ID = key(source, id, r.Kind, r.ContentHash)
	r.Symbol, r.Base, r.Quote = str(m["symbol"]), str(m["baseAsset"]), str(m["quoteAsset"])
	r.Venue, r.Market, r.ContractType = str(m["venue"]), str(m["market"]), str(m["contractType"])
	r.PnLKind, r.SourceQuality, r.SourceType = str(m["pnlKind"]), str(m["quality"]), str(m["sourceType"])
	r.ReportedSide, r.Action, r.SourceStatus = str(m["side"]), str(m["action"]), str(m["status"])
	if source == "binance_copy" {
		r.Venue = "binance"
		for _, f := range []string{"leadPortfolioId", "portfolioId"} {
			if x := m[f]; x != nil && scalar(x) != id {
				return r, fmt.Errorf("source identity mismatch")
			}
		}
	}
	if source == "911quant" {
		if x := m["traderId"]; x != nil && scalar(x) != id {
			return r, fmt.Errorf("source identity mismatch")
		}
		if r.Kind == "trader" && scalar(m["id"]) != "" && scalar(m["id"]) != id {
			return r, fmt.Errorf("source identity mismatch")
		}
	}
	var fields []spec
	if source == "binance_copy" {
		switch r.Kind {
		case "order":
			if s := domain.Side(r.ReportedSide); s.Valid() {
				r.Side = s
			} else {
				r.Issues = append(r.Issues, "unknown_order_side")
			}
			if s := domain.PositionSide(str(m["positionSide"])); s.Valid() {
				r.PositionSide = s
			} else {
				r.Issues = append(r.Issues, "unknown_position_side")
			}
			r.EventTime, r.SourceTime = timestamp(m["orderTime"]), timestamp(m["orderUpdateTime"])
			fields = []spec{{"quantity", "executedQty", "quantityUnit", ""}, {"avg_price", "avgPrice", "", ""}, {"reported_pnl", "totalPnl", "pnlCurrency", ""}}
		case "position":
			r.OpenTime, r.CloseTime, r.SourceTime = timestamp(m["opened"]), timestamp(m["closed"]), timestamp(m["updateTime"])
			if s := domain.PositionSide(r.ReportedSide); s == domain.Long || s == domain.Short {
				r.PositionSide = s
			}
			fields = []spec{{"entry_price", "avgCost", "", ""}, {"exit_price", "avgClosePrice", "", ""}, {"closed_qty", "closedVolume", "quantityUnit", ""}, {"max_qty", "maxOpenInterest", "quantityUnit", ""}, {"reported_closing_pnl", "closingPnl", "pnlCurrency", ""}, {"reported_roi", "roi", "", "source_reported"}, {"leverage", "leverage", "", "source_reported"}}
		case "detail":
			r.SourceTime = timestamp(m["lastTradeTime"])
			fields = []spec{{"margin_balance", "marginBalance", "marginBalanceAsset", ""}, {"copy_aum", "copyAum", "copyAumAsset", ""}, {"copier_pnl", "copierPnl", "copierPnlAsset", ""}}
			if b, ok := m["positionShow"].(bool); ok {
				r.Flags["positionShow"] = b
			}
		case "copier":
			r.SourceTime = timestamp(m["createTime"])
			fields = []spec{{"margin_balance", "marginBalance", "marginBalanceAsset", ""}, {"copier_pnl", "totalPnl", "totalPnlAsset", ""}, {"reported_roi", "totalRoi", "", "source_reported"}}
		case "ranking":
			fields = []spec{{"reported_pnl", "pnl", "pnlCurrency", ""}, {"reported_roi", "roi", "", "source_reported"}, {"reported_mdd", "mdd", "", "source_reported"}, {"reported_win_rate", "winRate", "", "source_reported"}, {"copy_aum", "copyAum", "copyAumAsset", ""}, {"copier_pnl", "copierPnl", "copierPnlAsset", ""}}
		}
	} else {
		r.EventTime, r.SourceTime = timestamp(m["sourceTime"]), timestamp(m["updatedAt"])
		if r.Kind == "trader" {
			r.SourceTime = timestamp(m["lastUpdatedAt"])
		}
		r.OpenTime, r.CloseTime = timestamp(m["openedAt"]), timestamp(m["closedAt"])
		if s := domain.PositionSide(strings.ToUpper(r.ReportedSide)); s == domain.Long || s == domain.Short {
			r.PositionSide = s
		}
		fields = []spec{{"equity", "equity", "equityCurrency", ""}, {"margin_balance", "marginBalance", "marginBalanceAsset", ""}, {"notional", "notional", "notionalCurrency", ""}, {"unrealized_pnl", "unrealizedPnl", "pnlCurrency", ""}, {"realized_pnl", "realizedPnl", "pnlCurrency", ""}, {"estimated_pnl", "estimatedPnl", "pnlCurrency", ""}}
		if r.Kind == "event" || r.Kind == "position" || r.Kind == "history" {
			fields = append(fields, spec{"quantity", "quantity", "quantityUnit", ""}, spec{"price", "price", "", ""}, spec{"entry_price", "entryPrice", "", ""}, spec{"exit_price", "exitPrice", "", ""}, spec{"closed_qty", "closedQuantity", "quantityUnit", ""}, spec{"before_qty", "beforeQuantity", "quantityUnit", ""}, spec{"after_qty", "afterQuantity", "quantityUnit", ""})
		}
		for _, f := range []string{"complete", "equityStale", "baselineReady", "valuationComplete"} {
			if b, ok := m[f].(bool); ok {
				r.Flags[f] = b
			}
		}
	}
	if r.Kind == "order" {
		// M01 provides a content fingerprint, not a proven exchange order ID.
		r.EventKey = r.ID
	}
	if r.Kind == "event" && scalar(m["id"]) != "" {
		rawID, _ := json.Marshal(m["id"])
		r.EventKey = key(source, id, r.Kind, string(rawID))
	}
	if r.Kind == "order" || r.Kind == "history" || r.Kind == "event" || r.Kind == "position" {
		fields = append(fields, spec{"fee", "fee", "feeCurrency", ""}, spec{"funding", "fundingFee", "fundingCurrency", ""})
	}
	for _, f := range fields {
		a := value(m, f)
		if source == "911quant" && f.name == "equity" && r.Flags["equityStale"] && a.Amount.Value.Known() {
			a.Amount.Quality = domain.QualityStale
			a.Amount.Reason = "source_equity_stale"
		}
		r.Amounts[f.name] = a
		if a.Amount.Quality == domain.QualityMissing {
			r.Issues = append(r.Issues, "missing:"+f.name)
		}
		if a.Amount.Quality == domain.QualityConflict {
			r.Issues = append(r.Issues, "invalid:"+f.name)
		}
		if a.Amount.Value.Known() && a.Unit == "" {
			r.Issues = append(r.Issues, "unit_unknown:"+f.name)
		}
	}
	// Record source duration only from two valid reported endpoints.
	if o, ok := r.OpenTime.Time(); ok {
		if c, ok := r.CloseTime.Time(); ok {
			if c.Before(o) {
				r.Issues = append(r.Issues, "close_before_open")
			} else {
				n := c.UnixMilli() - o.UnixMilli()
				r.DurationMS = &n
			}
		}
	}
	if r.Kind == "order" {
		beh, err := Reconstruct(domain.Decimal{}, r.Amounts["quantity"].Amount.Value, r.Side, r.PositionSide)
		if err != nil {
			r.Issues = append(r.Issues, "invalid_order_quantity")
		}
		r.Behavior = &beh
	}
	if source == "911quant" && r.Kind == "event" {
		r.Behavior = radarBehavior(r)
	}
	return r, nil
}

// A radar before/after quantity is usable only for a positively identified
// side and explicitly ready, complete baseline with the same stated unit.
// It produces source-anchored transitions, not a continuous reconstructed
// account history. Reported actions remain separate.
func radarBehavior(r Record) *Behavior {
	b := &Behavior{Action: "unknown", Quality: domain.QualityUnknown, Reason: "source_baseline_unproven"}
	p, q := r.Amounts["before_qty"], r.Amounts["after_qty"]
	if !r.Flags["baselineReady"] || !r.Flags["complete"] || !r.PositionSide.Valid() || p.Unit == "" || p.Unit != q.Unit || !p.Amount.Value.Known() || !q.Amount.Value.Known() {
		return b
	}
	bs, _ := sign(p.Amount.Value)
	as, _ := sign(q.Amount.Value)
	if bs < 0 || as < 0 {
		b.Quality, b.Reason = domain.QualityConflict, "negative_hedge_magnitude"
		return b
	}
	delta, err := q.Amount.Value.Sub(p.Amount.Value)
	if err != nil {
		return b
	}
	ds, _ := sign(delta)
	if ds == 0 {
		b.Action, b.Quality, b.Reason = "unchanged", domain.QualityKnown, ""
		b.Before, b.After, b.Delta, b.Opened, b.Closed = p.Amount.Value, q.Amount.Value, zero(), zero(), zero()
		return b
	}
	qty := delta
	side := domain.Buy
	if ds < 0 {
		qty, err = zero().Sub(delta)
		side = domain.Sell
	}
	if r.PositionSide == domain.Short {
		if side == domain.Sell {
			side = domain.Buy
		} else {
			side = domain.Sell
		}
	}
	if err != nil {
		return b
	}
	v, err := Reconstruct(p.Amount.Value, qty, side, r.PositionSide)
	if err != nil {
		return b
	}
	return &v
}
