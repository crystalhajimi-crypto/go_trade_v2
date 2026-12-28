package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"reflect"
	"sort"
	"strings"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// Only aggregates leave the workstation. The manifest links a prior review;
// this diagnostic does not certify the entire database or a live position.
type SpotSummary struct {
	Version, Verdict                   string
	DecisionEligible, ComparedPrevious bool
	Checks, Findings                   map[string]int
}
type spotFile struct {
	Followers      FollowStudy
	Positions      PositionStudy
	PositionReview PositionReview
}

func readPrivate(path string, dst any) error {
	f, e := os.Open(path)
	if e != nil {
		return e
	}
	defer f.Close()
	d := json.NewDecoder(f)
	if e = d.Decode(dst); e != nil {
		return e
	}
	if _, e = d.Token(); e != io.EOF {
		return fmt.Errorf("trailing report data")
	}
	return nil
}
func (a *SpotSummary) window(w OrderWindow, src map[string]Record, old map[string]string, net bool) error {
	if w.PositionRecord == "" {
		return nil
	}
	p, ok := src[w.PositionRecord]
	if !ok || p.Kind != "position" || p.Trader.ExternalID != w.Trader || p.Symbol != w.Symbol || !strings.EqualFold(strings.TrimSpace(p.ReportedSide), w.Direction) || p.OpenTime != w.Opened || p.CloseTime != w.Closed {
		return fmt.Errorf("history reference mismatch")
	}
	if a.ComparedPrevious && !net {
		before := old[w.PositionRecord]
		if before == "" {
			before = "other_revision"
		}
		if w.Status != before && (w.Status == "ambiguous_order_sequence" || w.Status == "closing_not_covered" || w.Status == "historical_flat_candidate") {
			a.Findings[before+"_to_"+w.Status]++
		}
	}
	if w.Status == "ambiguous_order_sequence" {
		reason := "invalid_time"
		for i, o := range w.Orders {
			if i > 0 && !instant(o.OrderTime).After(instant(w.Orders[i-1].Updated)) {
				reason = "overlap"
				if o.OrderTime == w.Orders[i-1].OrderTime {
					reason = "equal_placement"
				}
				break
			}
		}
		a.Findings["sequence_"+reason]++
	}
	if w.Status == "closing_not_covered" && len(w.Orders) > 0 {
		if instant(w.Orders[len(w.Orders)-1].Updated).Before(instant(w.Closed)) {
			a.Findings["last_update_before_close"]++
		} else {
			a.Findings["other_close_gap"]++
		}
	}
	if w.Status != "historical_flat_candidate" {
		return nil
	}
	if len(w.Orders) == 0 {
		return fmt.Errorf("empty candidate")
	}
	var rows []Record
	q := zero()
	for i, o := range w.Orders {
		r := src[o.Record]
		if r.Kind != "order" || r.Trader != p.Trader || r.Symbol != p.Symbol || r.EventTime != o.OrderTime || r.SourceTime != o.Updated || o.Candidate == nil {
			return fmt.Errorf("cycle evidence mismatch")
		}
		if net && r.PositionSide != domain.Both || !net && string(r.PositionSide) != w.Direction {
			return fmt.Errorf("position mode mismatch")
		}
		r.Side = domain.Side(strings.ToUpper(strings.TrimSpace(r.ReportedSide)))
		if i > 0 && !instant(r.EventTime).After(instant(rows[i-1].SourceTime)) {
			return fmt.Errorf("ambiguous candidate")
		}
		b, e := Reconstruct(q, qty(r, "quantity"), r.Side, domain.PositionSide(w.Direction))
		if e != nil || b.Quality != domain.QualityKnown || b != *o.Candidate || b.Delta != o.Delta {
			return fmt.Errorf("cycle replay mismatch")
		}
		rows = append(rows, r)
		q = b.After
	}
	if q != zero() || w.EstimatedAtLastOrder != q || balanceResult(w.Direction, rows, p) != w.BalanceCheck {
		return fmt.Errorf("history balance mismatch")
	}
	a.Checks["cycles_"+w.BalanceCheck]++
	return nil
}
func (a *SpotSummary) tail(x NetSeries, src map[string]Record) error {
	if !x.SignedLast.Known() {
		return nil
	}
	if len(x.Matched) == 0 {
		return fmt.Errorf("net baseline missing")
	}
	m := x.Matched[len(x.Matched)-1]
	if m.PositionRecord != x.AnchorRecord || x.AnchorUTC != m.Closed || len(m.Orders) == 0 {
		return fmt.Errorf("net baseline mismatch")
	}
	last := m.Orders[len(m.Orders)-1].Record
	idx := len(x.Changes) - len(x.Tail)
	if idx <= 0 || x.Changes[idx-1].Record != last {
		return fmt.Errorf("net tail discontinuity")
	}
	q := zero()
	for i, b := range x.Tail {
		r := src[b.Record]
		if r.Kind != "order" || r.PositionSide != domain.Both || b.Record != x.Changes[idx+i].Record || r.Trader.ExternalID != x.Trader || r.Symbol != x.Symbol || !instant(r.EventTime).After(instant(src[last].SourceTime)) {
			return fmt.Errorf("net tail evidence mismatch")
		}
		v, e := Reconstruct(q, qty(r, "quantity"), domain.Side(strings.ToUpper(strings.TrimSpace(r.ReportedSide))), domain.Both)
		if e != nil || v.Quality != domain.QualityKnown || v != b.Behavior {
			return fmt.Errorf("net tail replay mismatch")
		}
		if v.Action == "reverse" {
			a.Checks["reversals"]++
		}
		last = b.Record
		q = v.After
	}
	if q != x.SignedLast || last != x.LastRecord {
		return fmt.Errorf("net final mismatch")
	}
	a.Checks["net_tails"]++
	return nil
}
func (a *SpotSummary) followers(ctx context.Context, dbPath string, f FollowStudy) error {
	db, e := openResearch(ctx, dbPath)
	if e != nil {
		return e
	}
	defer db.Close()
	ranks, e := readRanks(ctx, db, &FollowStudy{Summary: FollowReview{Counts: map[string]int{}}})
	if e != nil {
		return e
	}
	n := 0
	for _, b := range f.Batches {
		if len(b.Problems) > 0 {
			continue
		}
		copyBatch := CopyBatch{Trader: b.Trader, Job: b.Job, State: b.State, FinishedUTC: b.FinishedUTC, Expected: b.Expected, Collected: b.Collected, Rows: append([]CopyRow(nil), b.Rows...)}
		if e = copyBatch.finish(); e != nil || len(copyBatch.Problems) > 0 || !reflect.DeepEqual(copyBatch.Stats, b.Stats) || !reflect.DeepEqual(copyBatch.Sorts, b.Sorts) || !reflect.DeepEqual(copyBatch.AgeGroups, b.AgeGroups) || !reflect.DeepEqual(copyBatch.MarginGroups, b.MarginGroups) {
			return fmt.Errorf("copier stats or sorting mismatch")
		}
		n += len(b.Rows)
		a.Checks["verified_batches"]++
	}
	if n != f.Summary.Counts["verified_rows"] || a.Checks["verified_batches"] != f.Summary.Counts["verified_batches"] || len(f.Daily) != len(f.Summary.Days) {
		return fmt.Errorf("copier totals mismatch")
	}
	for i, d := range f.Daily {
		if !reflect.DeepEqual(selectDay(d.CutoffUTC, ranks, f.Batches, f.Summary.MinSamples), d) || f.Summary.Days[i].Selected != len(d.Top10) {
			return fmt.Errorf("daily selection mismatch")
		}
		a.Checks["daily_replays"]++
	}
	return nil
}

// SpotCheck consumes existing reports. Optional previous is the version-3
// full-review of this same publication. It is never used to select traders.
func SpotCheck(ctx context.Context, path, current, previous string) (SpotSummary, error) {
	a := SpotSummary{Version: "spot-2", Verdict: "DATA_REVIEW_REQUIRED", Checks: map[string]int{}, Findings: map[string]int{}}
	db, e := openResearch(ctx, path)
	if e != nil {
		return a, e
	}
	defer db.Close()
	var pub, digest string
	if e = db.QueryRowContext(ctx, "SELECT publication,digest FROM manifest WHERE id=1 AND mode='retrospective'").Scan(&pub, &digest); e != nil {
		return a, e
	}
	old := map[string]string{}
	if previous != "" {
		var prev struct {
			Positions struct {
				Publication, Digest, StudyVersion string
				Windows                           []struct{ PositionRecord, Status string }
			}
		}
		if e = readPrivate(previous, &prev); e != nil {
			return a, e
		}
		if prev.Positions.Publication != pub || prev.Positions.Digest != digest || prev.Positions.StudyVersion != "m03-position-3" {
			return a, fmt.Errorf("previous report mismatch")
		}
		for _, w := range prev.Positions.Windows {
			if w.PositionRecord != "" {
				old[w.PositionRecord] = w.Status
			}
		}
		a.ComparedPrevious = true
	}
	var f spotFile
	if e = readPrivate(current, &f); e != nil {
		return a, e
	}
	s, v, c := &f.Positions, f.PositionReview, f.Followers.Summary
	if pub == "" || digest == "" || s.Publication != pub || s.Digest != digest || (s.StudyVersion != "m03-position-4" && s.StudyVersion != "m03-position-5") || v.StudyVersion != s.StudyVersion || v.Publication != pub || v.Digest != digest || !v.ExistingPairMatched || !maps.Equal(v.Counts, s.Counts) || c.Digest != digest || c.Publication != pub || c.Version != "copier-basic-1" || s.DecisionEligible || v.DecisionEligible || c.DecisionEligible {
		return a, fmt.Errorf("expected matching retrospective v4/v5 report")
	}
	rows, e := db.QueryContext(ctx, `SELECT normalized FROM record WHERE (source='binance_copy' AND kind IN ('order','position')) OR (source='911quant' AND kind='event')`)
	if e != nil {
		return a, e
	}
	defer rows.Close()
	src := map[string]Record{}
	var total, events int
	for rows.Next() {
		var raw []byte
		var r Record
		if e = rows.Scan(&raw); e != nil {
			return a, e
		}
		if e = json.Unmarshal(raw, &r); e != nil {
			return a, e
		}
		if r.Kind == "order" {
			total++
		}
		if r.Kind == "event" {
			events++
		}
		src[r.ID] = r
	}
	if e = rows.Err(); e != nil {
		return a, e
	}
	if total != v.Counts["orders_accounted"] || len(s.Radar) != events {
		return a, fmt.Errorf("source count mismatch")
	}
	snapshot := *s
	snapshot.Counts = map[string]int{"unsupported_order": s.Counts["unsupported_order"]}
	if e = snapshot.reconcileOrders(int64(total)); e != nil {
		return a, e
	}
	for _, k := range []string{"unique_stream_orders", "missing_window_unmatched", "missing_window_matched_by_net"} {
		if snapshot.Counts[k] != v.Counts[k] {
			return a, fmt.Errorf("count mismatch %s", k)
		}
	}
	for _, w := range s.Windows {
		if e = a.window(w, src, old, false); e != nil {
			return a, e
		}
		for _, o := range w.Orders {
			if e = a.order(o, src[o.Record], w.Trader, w.Symbol, w.Direction); e != nil {
				return a, e
			}
		}
	}
	for _, x := range s.NetOrders {
		for _, o := range x.Changes {
			if e = a.order(o, src[o.Record], x.Trader, x.Symbol, "BOTH"); e != nil {
				return a, e
			}
		}
		for _, w := range x.Matched {
			if e = a.window(w, src, old, true); e != nil {
				return a, e
			}
		}
		if e = a.tail(x, src); e != nil {
			return a, e
		}
	}
	for _, l := range s.OrderLedgers {
		if e = a.anchor(l); e != nil {
			return a, e
		}
	}
	for _, r := range s.Radar {
		if r.Candidate != "quantity_conflict" {
			continue
		}
		rec := src[r.Record]
		d, e := qty(rec, "after_qty").Sub(qty(rec, "before_qty"))
		if e != nil || qty(rec, "before_qty") != r.Before || qty(rec, "after_qty") != r.After {
			return a, fmt.Errorf("radar evidence mismatch")
		}
		if n, _ := sign(d); n < 0 {
			d, e = zero().Sub(d)
			if e != nil {
				return a, e
			}
		}
		q := qty(rec, "quantity")
		if rec.Amounts["quantity"].Unit != r.Unit {
			a.Findings["radar_unit"]++
		} else if n, e := q.Cmp(d); e != nil || n == 0 {
			return a, fmt.Errorf("radar conflict not reproduced")
		} else if n < 0 {
			a.Findings["radar_reported_smaller"]++
		} else {
			a.Findings["radar_reported_larger"]++
		}
		a.Checks["radar_conflicts"]++
	}
	if a.Checks["cycles_raw_match"] != v.Counts["hedge_check_raw_match"]+v.Counts["net_balance_raw_match"] || a.Checks["radar_conflicts"] != v.Counts["radar_quantity_conflict"] || a.Checks["net_tails"] != v.Counts["net_last_flat"]+v.Counts["net_last_short"]+v.Counts["net_last_long"] {
		return a, fmt.Errorf("detail totals mismatch")
	}
	if e = a.followers(ctx, path, f.Followers); e != nil {
		return a, e
	}
	// Recompute current rules without writing or trusting the legacy estimates.
	fresh, err := estimateDB(ctx, db, Report{Publication: pub, Digest: digest})
	if err != nil {
		return a, err
	}
	if err = fresh.reconcileOrders(int64(total)); err != nil {
		return a, err
	}
	for _, k := range []string{"unique_stream_orders", "closing_not_covered", "ledger_anchor_conflict", "radar_quantity_conflict"} {
		if fresh.Counts[k] != v.Counts[k] {
			return a, fmt.Errorf("evidence count mismatch: %s", k)
		}
	}
	for k, n := range fresh.Counts {
		if strings.HasPrefix(k, "net_close_gap_") || strings.HasPrefix(k, "close_gap_") || strings.HasPrefix(k, "anchor_reason_") || strings.HasPrefix(k, "order_unit_") || strings.HasPrefix(k, "radar_evidence_") {
			a.Findings[k] = n
		}
	}
	for _, x := range fresh.LastOrders {
		switch x.Method {
		case "uncovered_close", "anchor_conflict":
			if x.Quantity.Known() || x.LinearAverage.Known() {
				return a, fmt.Errorf("unsafe last estimate")
			}
			a.Checks["withheld_"+x.Method]++
		}
	}
	for prefix, k := range map[string]string{"close_gap_": "closing_not_covered", "anchor_reason_": "ledger_anchor_conflict", "radar_evidence_": "radar_quantity_conflict", "order_unit_": "orders_accounted"} {
		sum := 0
		for key, n := range fresh.Counts {
			if strings.HasPrefix(key, prefix) {
				sum += n
			}
		}
		if sum != fresh.Counts[k] {
			return a, fmt.Errorf("incomplete classification: %s", k)
		}
	}
	a.Checks["v5_recomputed"] = 1
	a.Checks["completed"] = 1
	return a, nil
}

func (a *SpotSummary) order(o OrderChange, r Record, trader, symbol, side string) error {
	if r.Kind != "order" || r.Trader.ExternalID != trader || r.Symbol != symbol || string(r.PositionSide) != side || r.EventTime != o.OrderTime || r.SourceTime != o.Updated || qty(r, "avg_price") != o.AvgPrice {
		return fmt.Errorf("order identity, time or price mismatch")
	}
	b, e := Reconstruct(domain.Decimal{}, qty(r, "quantity"), domain.Side(strings.ToUpper(strings.TrimSpace(r.ReportedSide))), r.PositionSide)
	if e != nil || !b.Delta.Known() {
		a.Findings["invalid_execution"]++
	} else if b.Delta != o.Delta {
		return fmt.Errorf("order signed quantity mismatch")
	}
	if r.Amounts["quantity"].Unit == "" {
		a.Findings["orders_without_unit"]++
	}
	a.Checks["orders"]++
	return nil
}
func (a *SpotSummary) anchor(l OrderLedger) error {
	if l.Status != "anchor_conflict" {
		return nil
	}
	prefix := map[string][2]domain.Decimal{}
	q := zero()
	for _, step := range l.Steps {
		next, e := q.Add(step.Delta)
		if e != nil {
			return e
		}
		prefix[step.Record] = [2]domain.Decimal{q, next}
		q = next
	}
	reason := "other_anchor_conflict"
	for _, p := range l.Anchors {
		i := sort.Search(len(l.Steps), func(i int) bool { return !instant(l.Steps[i].Updated).Before(instant(p.At)) })
		if i == len(l.Steps) || instant(l.Steps[i].Time).After(instant(p.At)) {
			return fmt.Errorf("uncovered ledger anchor")
		}
		j := 0
		if p.Boundary == "close" {
			j = 1
		}
		value, e := zero().Sub(prefix[l.Steps[i].Record][j])
		if e != nil || value != p.ImpliedInitial {
			return fmt.Errorf("anchor arithmetic mismatch")
		}
		if value != l.Anchors[len(l.Anchors)-1].ImpliedInitial {
			reason = "incompatible_anchors"
		}
	}
	a.Findings[reason]++
	return nil
}
