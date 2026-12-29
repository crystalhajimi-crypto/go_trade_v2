package pipeline

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"
)

// Issued by the independent observer, never synthesized from watermarks.
// Batch identifies a continuous stream epoch, not a pagination request.
type ChainProof struct {
	Batch       string    `json:"batch"`
	Proof       string    `json:"proof"`
	AnchorProof string    `json:"anchor_proof"`
	Sequence    int64     `json:"sequence"`
	From        time.Time `json:"from"`
	Through     time.Time `json:"through"`
	KnownAt     time.Time `json:"known_at"`
	Complete    bool      `json:"complete"`
}

func checkChain(x Receipt, event, end time.Time) string {
	p := x.Coverage
	if p == nil || !p.Complete || strings.TrimSpace(p.Batch) == "" || strings.TrimSpace(p.Proof) == "" || p.Sequence < 1 || p.From.IsZero() || p.Through.Before(end) || p.From.After(event) || p.KnownAt.Before(p.Through) || p.KnownAt.After(x.ProcessedAt) {
		return "coverage_gap"
	}
	if x.Previous == "" && (p.Sequence != 1 || strings.TrimSpace(p.AnchorProof) == "" || p.From.After(x.BaselineAt) || !x.BaselineAt.Before(event)) {
		return "unverified_opening"
	}
	return ""
}

func (s *PositionStudy) gapMath(prefix, side string, rows []Record, p Record) {
	s.Counts[prefix+"gap_math_"+balanceMath(side, rows, p)]++
	t, c := instant(p.SourceTime), instant(p.CloseTime)
	reason := "current"
	switch {
	case t.IsZero():
		reason = "unknown_update"
	case t.Before(c):
		reason = "update_before_close"
	}
	s.Counts[prefix+"gap_clock_"+reason]++
}

type EvidenceReport struct {
	Version, Publication, Verdict     string
	Complete, DecisionEligible        bool
	Raw, Economics, Positions, Timing map[string]int
	Coverage                          map[string]int64
	ReplayExcluded                    map[string]int
	PrefixChecked                     bool
}

// Count explicit source declarations separately from agreement with a
// contract. An asset pair, fee token or margin currency proves neither.
func economics(r Record, m map[string]any, counts map[string]int) {
	prefix := string(r.Trader.Source) + "/" + r.Kind + "/"
	for _, k := range []string{"reported_pnl", "reported_closing_pnl", "realized_pnl", "unrealized_pnl"} {
		v := r.Amounts[k]
		if !v.Amount.Value.Known() {
			continue
		}
		unit := strings.TrimSpace(v.Unit)
		label := "currency_missing"
		if unit != "" {
			label = "currency_unresolved"
		}
		if unit == "USDT" || unit == "USDC" || unit == "BTC" || unit == "ETH" {
			label = "reported_" + unit
		}
		counts[prefix+k+"/"+label]++
		// A second native field is corroboration only. Never parse "U" as USDT.
		other := map[string]string{"reported_pnl": "totalPnlAsset", "reported_closing_pnl": "closingPnlAsset", "realized_pnl": "realizedPnlAsset", "unrealized_pnl": "unrealizedPnlAsset"}[k]
		if u := str(m[other]); u != "" {
			switch {
			case unit == "":
				counts[prefix+k+"/alternative_only"]++
			case unit != u:
				counts[prefix+k+"/currency_conflict"]++
			default:
				counts[prefix+k+"/fields_agree"]++
			}
		}
	}
	if r.Kind != "order" {
		return
	}
	counts[prefix+quantityEvidence(r)]++
	a, b := m["contractMultiplier"], m["contractSize"]
	if a == nil && b == nil {
		counts[prefix+"multiplier_missing"]++
		return
	}
	if a == nil {
		a = b
	}
	d, e := decimal(a)
	n, _ := sign(d)
	if e != nil || n <= 0 {
		counts[prefix+"multiplier_invalid"]++
		return
	}
	if b != nil {
		second, err := decimal(b)
		if err != nil || second != d {
			counts[prefix+"multiplier_conflict"]++
			return
		}
	}
	// contractSize may be quote face value. Require explicit base denomination.
	if r.Base == "" || str(m["contractSizeUnit"]) != r.Base || r.Market == "" || r.ContractType == "" || r.Amounts["quantity"].Unit != "CONTRACT" {
		counts[prefix+"multiplier_unresolved"]++
		return
	}
	base, err := qty(r, "quantity").Mul(d)
	if n, _ := sign(base); err != nil || n <= 0 {
		counts[prefix+"conversion_invalid"]++
		return
	}
	if m["baseQty"] == nil {
		counts[prefix+"conversion_unconfirmed"]++
		return
	}
	check, err := decimal(m["baseQty"])
	if err != nil || check != base {
		counts[prefix+"conversion_conflict"]++
		return
	}
	counts[prefix+"conversion_source_match"]++
}

func auditObject(raw []byte, origin, path, h string) (map[string]any, error) {
	var err error
	if origin == "archive" {
		raw, err = unpack(raw)
	}
	if err != nil || digest(raw) != h {
		return nil, fmt.Errorf("raw payload mismatch")
	}
	v, err := decode(raw)
	if err != nil {
		return nil, err
	}
	v, err = pathValue(v, path)
	if err != nil {
		return nil, err
	}
	return object(v)
}

// Read indexed pointers, not a Cartesian join of requests and revisions.
func (a *EvidenceReport) crosscheck(ctx context.Context, db *sql.DB, s *snapshot, opt Options, seen map[string]bool) error {
	query := "SELECT payload FROM m01_raw_evidence WHERE id=? AND source=? AND source_id=? AND dataset=? AND raw_hash=?"
	if s.Kind == "runtime" {
		query = `SELECT b.raw FROM m01_request q JOIN m01_payload b ON b.hash=q.response_hash JOIN m01_deep_observation o ON o.request_id=q.id WHERE q.id=? AND o.source=? AND o.source_id=? AND o.kind=? AND q.response_hash=? AND o.path=? AND o.observed_ms=?`
	}
	stmt, e := s.db.PrepareContext(ctx, query)
	if e != nil {
		return e
	}
	defer stmt.Close()
	rows, e := db.QueryContext(ctx, `SELECT e.pointer,e.path,e.source,e.source_id,e.kind,e.raw_hash,coalesce(e.observed,''),r.normalized,r.id
 FROM evidence e JOIN record r ON r.id=e.record_id WHERE e.origin=? AND e.status='mapped' AND r.kind IN ('order','position','event','history','detail','trader')`, s.Kind)
	if e != nil {
		return e
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var ptr, path, src, id, kind, h, observed, rid string
		var raw, norm []byte
		if e = rows.Scan(&ptr, &path, &src, &id, &kind, &h, &observed, &norm, &rid); e != nil {
			return e
		}
		args := []any{ptr, src, id, kind, h}
		if s.Kind == "runtime" {
			at, err := time.Parse(time.RFC3339Nano, observed)
			if err != nil {
				return err
			}
			args = append(args, path, at.UnixMilli())
		}
		if e = stmt.QueryRowContext(ctx, args...).Scan(&raw); e != nil {
			return fmt.Errorf("%s raw pointer: %w", s.Kind, e)
		}
		m, err := auditObject(raw, s.Kind, path, h)
		if err != nil {
			return err
		}
		r, err := normalize(src, id, kind, m)
		if err != nil || r.ID != rid || checkSource(r, m) != nil {
			return fmt.Errorf("source mapping mismatch for %s/%s", src, kind)
		}
		encoded, err := json.Marshal(r)
		if err != nil || !bytes.Equal(encoded, norm) {
			return fmt.Errorf("derived record mismatch for %s/%s", src, kind)
		}
		a.Raw[s.Kind+"/"+src+"/"+r.Kind]++
		if !seen[rid] {
			economics(r, m, a.Economics)
			seen[rid] = true
		}
		if r.Kind == "order" || r.Kind == "event" {
			label := "observed"
			if observed == "" {
				label = "missing_observation"
			} else if at, err := time.Parse(time.RFC3339Nano, observed); err != nil || instant(r.EventTime).IsZero() || instant(r.EventTime).After(at) || r.Kind == "order" && (instant(r.SourceTime).Before(instant(r.EventTime)) || instant(r.SourceTime).After(at)) {
				label = "unusable_time"
			}
			a.Timing[s.Kind+"/"+r.Kind+"/"+label]++
		}
		count++
		if count%10000 == 0 {
			stageLog(opt.Progress, fmt.Sprintf("%s checked %d raw links", s.Kind, count))
		}
	}
	if e = rows.Err(); e != nil {
		return e
	}
	return s.unchanged(ctx)
}

func EvidenceReview(ctx context.Context, opt Options, receipts string, cut time.Time) (EvidenceReport, error) {
	a := EvidenceReport{Version: "evidence-1", Verdict: "DATA_REVIEW_REQUIRED", Raw: map[string]int{}, Economics: map[string]int{}, Positions: map[string]int{}, Timing: map[string]int{}}
	db, e := openResearch(ctx, opt.Output)
	if e != nil {
		return a, e
	}
	defer db.Close()
	stageLog(opt.Progress, "verify research manifest and content")
	report, e := inspectDB(ctx, db)
	if e != nil {
		return a, e
	}
	a.Publication = report.Publication
	a.Coverage = report.Coverage
	if len(report.Inputs) != 2 {
		return a, fmt.Errorf("joint publication required")
	}
	seen := map[string]bool{}
	for _, input := range report.Inputs {
		path := opt.Archive
		if input.Kind == "runtime" {
			path = opt.Runtime
		}
		stageLog(opt.Progress, "verify source "+input.Kind)
		s, err := openSnapshot(ctx, path, input.Kind)
		if err != nil {
			return a, err
		}
		defer s.db.Close()
		if input != s.Input {
			return a, fmt.Errorf("wrong %s input", input.Kind)
		}
		if e = a.crosscheck(ctx, db, s, opt, seen); e != nil {
			return a, e
		}
	}
	expected := int64(0)
	for _, k := range []string{"order", "position", "event", "history", "detail", "trader"} {
		expected += report.Counts[k]
	}
	if int64(len(seen)) != expected {
		return a, fmt.Errorf("raw record coverage mismatch %d/%d", len(seen), expected)
	}
	a.Raw["unique_records"] = len(seen)
	stageLog(opt.Progress, "reconcile history, coverage and balances separately")
	study, e := estimateDB(ctx, db, report)
	if e != nil {
		return a, e
	}
	if e = study.reconcileOrders(report.Counts["order"]); e != nil {
		return a, e
	}
	for k, n := range study.Counts {
		if strings.Contains(k, "gap_math_") || strings.Contains(k, "gap_clock_") || strings.HasPrefix(k, "anchor_reason_") || strings.HasPrefix(k, "ledger_") || strings.HasPrefix(k, "net_last_") || strings.HasPrefix(k, "last_") || strings.HasPrefix(k, "radar_conflict_") || k == "unique_stream_orders" || k == "missing_window_unmatched" || k == "closing_not_covered" || k == "net_check_closing_not_covered" {
			a.Positions[k] = n
		}
	}
	for _, prefix := range []string{"", "net_"} {
		expected := study.Counts["closing_not_covered"]
		if prefix != "" {
			expected = study.Counts["net_check_closing_not_covered"]
		}
		for _, axis := range []string{"gap_math_", "gap_clock_"} {
			sum := 0
			for k, n := range a.Positions {
				if strings.HasPrefix(k, prefix+axis) {
					sum += n
				}
			}
			if sum != expected {
				return a, fmt.Errorf("incomplete gap reconciliation")
			}
		}
	}
	if receipts != "" {
		if cut.IsZero() {
			return a, fmt.Errorf("explicit decision cutoff required")
		}
		xs, _, err := readReceipts(receipts)
		if err != nil {
			return a, err
		}
		full, err := replay(ctx, opt.Output, xs, cut)
		if err != nil {
			return a, err
		}
		a.ReplayExcluded = full.Excluded
		a.Timing["actions"] = len(full.Actions)
		if len(full.Actions) > 1 {
			split := full.Actions[len(full.Actions)/2].Available
			if split.Equal(full.Actions[len(full.Actions)-1].Available) {
				split = full.Actions[0].Available
			}
			if split.Before(full.Actions[len(full.Actions)-1].Available) {
				var prefix []Receipt
				for _, x := range xs {
					if !x.AvailableAt.After(split) {
						prefix = append(prefix, x)
					}
				}
				short, err := replay(ctx, opt.Output, prefix, split)
				if err != nil {
					return a, err
				}
				n := len(short.Actions)
				if n == 0 || n >= len(full.Actions) || !full.Actions[n].Available.After(split) || !reflect.DeepEqual(full.Actions[:n], short.Actions) {
					return a, fmt.Errorf("replay prefix mismatch")
				}
				a.PrefixChecked = true
			}
		}
	} else {
		a.Timing["missing_receipt_file"] = 1
	}
	a.Complete = true
	return a, nil
}
