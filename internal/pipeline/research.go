package pipeline

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const projectionDDL = `
CREATE TABLE checkpoint(id INTEGER PRIMARY KEY CHECK(id=1),publication TEXT NOT NULL,phase TEXT NOT NULL,rowid_watermark INTEGER NOT NULL,done INTEGER NOT NULL,pages INTEGER NOT NULL,last_key TEXT NOT NULL);
CREATE TABLE movement(record_id TEXT PRIMARY KEY REFERENCES record(id),event_key TEXT NOT NULL,stream TEXT NOT NULL,event_utc TEXT,first_observed TEXT,action TEXT NOT NULL,qty_unit TEXT,delta TEXT,before_qty TEXT,after_qty TEXT,closed TEXT,opened TEXT,reason TEXT NOT NULL);
CREATE INDEX event_versions ON movement(event_key);
CREATE INDEX event_stream ON movement(stream,event_utc,record_id);
CREATE TABLE balance_fact(record_id TEXT NOT NULL REFERENCES record(id),field TEXT NOT NULL,amount TEXT,unit TEXT,quality TEXT NOT NULL,PRIMARY KEY(record_id,field)) WITHOUT ROWID;
CREATE VIEW research_events AS SELECT m.*,r.source,r.source_id,json_extract(CAST(r.normalized AS TEXT),'$.symbol') AS symbol,json_extract(CAST(r.normalized AS TEXT),'$.position_side') AS position_side FROM movement m JOIN record r ON m.record_id=r.id;
CREATE VIEW position_chain AS
 WITH ordered AS (SELECT *,lag(after_qty) OVER w previous_after,lag(record_id) OVER w previous_id,
 count(*) OVER (PARTITION BY stream,event_utc) simultaneous, count(*) OVER (PARTITION BY event_key) versions
 FROM movement WINDOW w AS (PARTITION BY stream ORDER BY event_utc,record_id)),
 marked AS (SELECT *,CASE WHEN versions>1 THEN 'revision_ambiguous' WHEN event_utc IS NULL THEN 'unknown_time' WHEN simultaneous>1 THEN 'ambiguous_order'
 WHEN reason<>'' THEN reason WHEN previous_id IS NULL THEN 'anchor' WHEN previous_after IS NULL THEN 'unproven_prior'
 WHEN previous_after<>before_qty THEN 'quantity_conflict' ELSE 'matched_boundary' END AS boundary FROM ordered)
 SELECT *,CASE WHEN boundary='matched_boundary' AND lag(boundary) OVER (PARTITION BY stream ORDER BY event_utc,record_id) NOT IN ('anchor','matched_boundary') THEN 'reanchor' ELSE boundary END AS link_status FROM marked;
CREATE VIEW ranking_summary AS SELECT kind,count(*) events,count(DISTINCT source_id) traders,sum(gap) intervals_with_gap FROM ranking_event GROUP BY kind;
CREATE VIEW account_facts AS SELECT r.source,r.source_id,r.kind,b.* FROM balance_fact b JOIN record r ON b.record_id=r.id;
`

func exact(d domain.Decimal) any {
	if !d.Known() {
		return nil
	}
	return d.String()
}
func optional(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func fixedUTC(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000000000Z") }

// Economic fields are facts about one version, never summed across observations,
// revisions, currencies, accounts or overlapping provider reports.
func (w *writer) project(r Record, observed *string) error {
	for name, v := range r.Amounts {
		if !strings.Contains(name, "pnl") && name != "equity" && name != "margin_balance" && name != "notional" && name != "copy_aum" && name != "fee" && name != "funding" {
			continue
		}
		if v.Amount.Quality == domain.QualityMissing {
			continue
		}
		if err := w.exec("INSERT INTO balance_fact VALUES(?,?,?,?,?)", r.ID, name, exact(v.Amount.Value), optional(v.Unit), v.Amount.Quality); err != nil {
			return err
		}
	}
	if r.Kind != "event" && r.Kind != "order" {
		return nil
	}
	if r.Behavior == nil {
		return fmt.Errorf("missing behavior")
	}
	b := *r.Behavior
	unit := r.Amounts["quantity"].Unit
	stream := key(string(r.Trader.Source), r.Trader.ExternalID, r.Venue, r.Market, r.ContractType, r.Symbol, string(r.PositionSide), unit)
	var event any
	if at, ok := r.EventTime.Time(); ok {
		event = fixedUTC(at)
	}
	reason := b.Reason
	switch {
	case r.Symbol == "":
		reason = "missing_symbol"
	case event == nil:
		reason = "event_time_unknown"
	case unit == "":
		reason = "quantity_unit_unknown"
	case !r.PositionSide.Valid():
		reason = "unknown_position_side"
	case r.EventKey == "":
		reason = "unknown_event_key"
	case b.Quality == domain.QualityKnown && r.Action != "" && !strings.EqualFold(r.Action, b.Action):
		reason = "reported_action_conflict"
	}
	id := r.EventKey
	if id == "" {
		id = r.ID
	}
	return w.exec("INSERT INTO movement VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)", r.ID, id, stream, event, observed, b.Action, optional(unit), exact(b.Delta), exact(b.Before), exact(b.After), exact(b.Closed), exact(b.Opened), reason)
}

func (w *writer) derive() error {
	stageLog(w.progress, "derive versioned accounts and events")
	type item struct {
		raw []byte
		obs *string
	}
	last, done := w.last, w.done
	var total int64
	if err := w.tx.QueryRowContext(w.ctx, "SELECT count(*) FROM record").Scan(&total); err != nil {
		return err
	}
	for {
		rows, err := w.tx.QueryContext(w.ctx, `SELECT r.normalized,(SELECT min(rtrim(observed,'Z'))||'Z' FROM evidence e WHERE e.record_id=r.id) FROM record r WHERE r.id>? ORDER BY r.id LIMIT 256`, last)
		if err != nil {
			return err
		}
		var batch []item
		for rows.Next() {
			var x item
			if err = rows.Scan(&x.raw, &x.obs); err != nil {
				rows.Close()
				return err
			}
			batch = append(batch, x)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		for _, x := range batch {
			var r Record
			if err = json.Unmarshal(x.raw, &r); err != nil {
				return err
			}
			if r.ID <= last {
				return fmt.Errorf("nonmonotonic projection")
			}
			if err = w.project(r, x.obs); err != nil {
				return err
			}
			last = r.ID
			done++
			w.rate("projection", done, total)
		}
		if done-w.done >= w.batch {
			if err = w.save(cursor{phase: "derive", last: last, done: done}); err != nil {
				return err
			}
		}
	}
}

// Validate the primary source fields independently of the mapping table before
// accepting an observation. Decimal values never pass through SQLite REAL.
func checkSource(r Record, m map[string]any) error {
	fields := map[string]string{}
	switch r.Kind {
	case "order":
		fields = map[string]string{"quantity": "executedQty", "avg_price": "avgPrice", "reported_pnl": "totalPnl"}
		if r.ReportedSide != str(m["side"]) || r.Side.Valid() && string(r.Side) != str(m["side"]) || r.PositionSide.Valid() && string(r.PositionSide) != str(m["positionSide"]) || r.EventTime != timestamp(m["orderTime"]) || r.SourceTime != timestamp(m["orderUpdateTime"]) {
			return fmt.Errorf("order field mismatch")
		}
	case "position":
		if r.Trader.Source == "binance_copy" {
			fields = map[string]string{"entry_price": "avgCost", "exit_price": "avgClosePrice", "closed_qty": "closedVolume", "reported_closing_pnl": "closingPnl"}
		} else {
			fields = map[string]string{"quantity": "quantity", "entry_price": "entryPrice"}
		}
	case "event":
		fields = map[string]string{"before_qty": "beforeQuantity", "after_qty": "afterQuantity", "price": "price", "quantity": "quantity"}
	case "history":
		fields = map[string]string{"closed_qty": "closedQuantity", "exit_price": "exitPrice"}
	case "copier":
		fields = map[string]string{"margin_balance": "marginBalance", "copier_pnl": "totalPnl"}
	case "detail":
		fields = map[string]string{"margin_balance": "marginBalance", "copier_pnl": "copierPnl"}
	case "ranking":
		fields = map[string]string{"reported_pnl": "pnl"}
	}
	if r.Trader.Source == "911quant" {
		for name, f := range map[string]string{"realized_pnl": "realizedPnl", "unrealized_pnl": "unrealizedPnl", "estimated_pnl": "estimatedPnl", "equity": "equity"} {
			fields[name] = f
		}
		if r.Kind == "event" && r.EventTime != timestamp(m["sourceTime"]) {
			return fmt.Errorf("event time mismatch")
		}
	}
	if _, ok := r.Amounts["fee"]; ok {
		fields["fee"] = "fee"
		fields["funding"] = "fundingFee"
	}
	for name, f := range fields {
		got, ok := r.Amounts[name]
		if !ok {
			return fmt.Errorf("missing mapped field %s", name)
		}
		if m[f] == nil {
			if got.Amount.Value.Known() {
				return fmt.Errorf("fabricated field %s", name)
			}
			continue
		}
		d, err := decimal(m[f])
		if err != nil {
			if got.Amount.Quality != domain.QualityConflict {
				return fmt.Errorf("invalid field accepted")
			}
			continue
		}
		var unitField string
		switch name {
		case "quantity", "before_qty", "after_qty", "closed_qty":
			unitField = "quantityUnit"
		case "reported_pnl", "reported_closing_pnl", "estimated_pnl", "unrealized_pnl", "realized_pnl":
			unitField = "pnlCurrency"
		case "equity":
			unitField = "equityCurrency"
		case "margin_balance":
			unitField = "marginBalanceAsset"
		case "fee":
			unitField = "feeCurrency"
		case "funding":
			unitField = "fundingCurrency"
		}
		if unitField != "" && str(m[unitField]) != got.Unit {
			return fmt.Errorf("source unit mismatch %s", name)
		}
		if d != got.Amount.Value {
			return fmt.Errorf("source amount mismatch %s", name)
		}
	}
	return nil
}
