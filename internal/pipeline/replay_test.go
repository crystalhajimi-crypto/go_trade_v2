package pipeline

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func addOrder(t *testing.T, o Options, ix int, side, qty string) {
	db := openFixture(t, o.Runtime)
	defer db.Close()
	at := int64(1700000000000) + int64(ix)*1000
	req := fmt.Sprintf("request%d", ix)
	raw := []byte(fmt.Sprintf(`{"symbol":"BTCUSDT","market":"UM","contractType":"PERPETUAL","side":"%s","positionSide":"BOTH","quantityUnit":"BTC","executedQty":"%s","avgPrice":"3.01","orderTime":%d,"orderUpdateTime":%d}`, side, qty, at, at+1))
	v, e := decode(raw)
	if e != nil {
		t.Fatal(e)
	}
	h, _ := canonical(v)
	resp := []byte(fmt.Sprintf(`{"success":true,"code":"000000","data":{"total":1,"list":[%s]}}`, raw))
	rh := digest(resp)
	execTest(t, db, "INSERT INTO m01_payload VALUES(?,?)", rh, resp)
	execTest(t, db, `INSERT INTO m01_request(id,source,endpoint,at_ms,outcome,http_status,response_hash) VALUES(?,'binance_copy','orders',?,'success',200,?)`, req, at, rh)
	execTest(t, db, "INSERT INTO m01_deep_attempt VALUES(?,'deep',1,?,'')", req, ix+1)
	execTest(t, db, "INSERT INTO m01_deep_page(job_id,page,request_id,total,count,cursor,observed_ms) VALUES('deep',?,?,1,1,'',?)", ix+1, req, at+2)
	execTest(t, db, "INSERT INTO m01_deep_revision VALUES('binance_copy','T','order',?,?,?,'/data/list/0',NULL,?)", h, h, req, at+2)
	execTest(t, db, "INSERT INTO m01_deep_observation VALUES(?,'/data/list/0','binance_copy','T','order',?,?,?)", req, h, h, at+2)
}
func receiptsFor(t *testing.T, o Options) []Receipt {
	db, e := openResearch(t.Context(), o.Output)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	rows, e := db.Query("SELECT record_id,pointer,path,observed FROM evidence WHERE origin='runtime' AND kind='order' ORDER BY observed")
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	var out []Receipt
	for rows.Next() {
		var x Receipt
		var s string
		if e = rows.Scan(&x.RecordID, &x.Request, &x.Path, &s); e != nil {
			t.Fatal(e)
		}
		at, _ := time.Parse(time.RFC3339Nano, s)
		x.Proof = "fixture"
		x.EventID = x.Request
		x.AvailableAt = at.Add(2 * time.Millisecond)
		x.ProcessedAt = at.Add(time.Millisecond)
		x.QualifiedAt = at.Add(-time.Hour)
		x.BaselineAt = at.Add(-time.Minute)
		x.Terms = &OrderTerms{RecordID: x.RecordID, Proof: "fixture terms", Symbol: "BTCUSDT", Market: "UM", Contract: "PERPETUAL", Base: "BTC", Quote: "USDT", Unit: "BTC", BasePerUnit: number(1), ValidFrom: at.Add(-time.Hour), ValidUntil: at.Add(time.Hour), KnownAt: at}
		x.Coverage = &ChainProof{Batch: "fixture", Proof: "synthetic coverage", AnchorProof: "synthetic snapshot", From: at.Add(-time.Minute), Through: at, KnownAt: at, Sequence: int64(len(out) + 1), Complete: true}
		if len(out) == 0 {
			x.Before = mustDecimal(t, "3")
		} else {
			x.Previous = out[len(out)-1].RecordID
		}
		out = append(out, x)
	}
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	return out
}
func TestReplayPrefixAndPositions(t *testing.T) {
	o := pair(t, t.TempDir())
	addOrder(t, o, 1, "BUY", "1")
	addOrder(t, o, 2, "BUY", "1")
	if _, e := Build(t.Context(), o); e != nil {
		t.Fatal(e)
	}
	xs := receiptsFor(t, o)
	if len(xs) != 3 {
		t.Fatal(xs)
	}
	replayAt := func(in []Receipt, at time.Time) ReplayResult {
		t.Helper()
		r, e := Replay(t.Context(), o.Output, in, at)
		if e != nil {
			t.Fatal(e)
		}
		return r
	}
	a := replayAt(xs[:1], xs[0].AvailableAt)
	b := replayAt(xs, xs[0].AvailableAt)
	if len(a.Actions) != 1 || !reflect.DeepEqual(a, b) || a.Actions[0].Behavior.Action != "reverse" || a.Actions[0].Behavior.After.String() != "-2" {
		t.Fatal(a, b)
	}
	c := replayAt(append(xs, xs[0]), xs[2].AvailableAt)
	if len(c.Actions) != 3 || c.Actions[1].Behavior.Action != "reduce" || c.Actions[2].Behavior.Action != "close" || c.Excluded["duplicate"] != 1 {
		t.Fatal(c)
	}
	if len(replayAt(xs, xs[0].AvailableAt.Add(-1)).Actions) != 0 {
		t.Fatal("early event")
	}
	invalid := xs[0]
	invalid.AvailableAt = time.Time{}
	if len(replayAt([]Receipt{invalid}, xs[2].AvailableAt).Actions) != 0 {
		t.Fatal("unknown availability")
	}
	invalid = xs[0]
	invalid.QualifiedAt = xs[2].AvailableAt
	if len(replayAt([]Receipt{invalid}, xs[2].AvailableAt).Actions) != 0 {
		t.Fatal("future qualification")
	}
	if len(replayAt(xs[1:], xs[2].AvailableAt).Actions) != 0 {
		t.Fatal("missing anchor")
	}
	bad := xs[1]
	bad.EventID = xs[0].EventID
	c = replayAt([]Receipt{xs[0], bad, xs[2]}, xs[2].AvailableAt)
	if len(c.Actions) != 1 || c.Excluded["revision"] != 1 {
		t.Fatal(c)
	}
	bad = xs[0]
	bad.AvailableAt = xs[1].AvailableAt
	if len(replayAt([]Receipt{bad, xs[1]}, xs[2].AvailableAt).Actions) != 0 {
		t.Fatal("ambiguous order")
	}
	var data []byte
	for _, x := range xs {
		line, _ := json.Marshal(x)
		data = append(append(data, line...), '\n')
	}
	receiptPath := o.Output + ".jsonl"
	if e := os.WriteFile(receiptPath, data, 0600); e != nil {
		t.Fatal(e)
	}
	report, e := Accept(t.Context(), o, receiptPath)
	if e != nil || !report.PrefixChecked || report.ReplayEvents != 3 || report.EligibleForReview {
		t.Fatal(report, e)
	}
}
func TestActivationRollbackAndDelta(t *testing.T) {
	dir := t.TempDir()
	o := pair(t, dir)
	ctx := context.Background()
	first, e := Accept(ctx, o, "")
	if e != nil || first.EligibleForReview || first.RealAcceptance {
		t.Fatal(first, e)
	}
	cat := filepath.Join(dir, "catalog.db")
	p, e := Activate(ctx, cat, o.Output, false)
	if e != nil {
		t.Fatal(e)
	}
	o.Base = o.Output
	o.Output = filepath.Join(dir, "second.db")
	addOrder(t, o, 1, "BUY", "2")
	second, e := Accept(ctx, o, "")
	if e != nil || second.Counts["order"] != 2 || second.Publication == first.Publication {
		t.Fatal(second, e)
	}
	if _, e = Activate(ctx, cat, o.Output, false); e != nil {
		t.Fatal(e)
	}
	if _, e = Activate(ctx, cat, o.Output, false); e != nil {
		t.Fatal(e)
	}
	rolled, e := Activate(ctx, cat, "", true)
	if e != nil || rolled != p {
		t.Fatal(rolled, e)
	}
	if _, e = Activate(ctx, o.Archive, "", true); e == nil {
		t.Fatal("accepted archive as catalog")
	}
}

// Full synthetic gate. Test data never establishes real acceptance.
func completeSample(t *testing.T, dir string) Options {
	o := pair(t, dir)
	seed, _, e := fingerprint(t.Context(), o.Archive)
	if e != nil {
		t.Fatal(e)
	}
	if err := os.Remove(o.Runtime); err != nil {
		t.Fatal(err)
	}
	makeRuntime(t, o.Runtime, seed, []byte(`{"symbol":"BTCUSDT","market":"UM","contractType":"PERPETUAL","side":"SELL","positionSide":"BOTH","quantityUnit":"BTC","executedQty":"5","avgPrice":"3.01","totalPnl":"-1.004","pnlCurrency":"USDT","orderTime":1700000000000,"orderUpdateTime":1700000000001}`), true)
	addOrder(t, o, 1, "BUY", "1")
	addOrder(t, o, 2, "BUY", "1")
	d := openFixture(t, o.Runtime)
	defer d.Close()
	tx, e := d.Begin()
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	for i := 1; i <= 101; i++ {
		id := fmt.Sprintf("rank-%04d", i)
		execTest(t, tx, "INSERT INTO m01_member(source,source_id,stable_id,qualification,proof_ref) VALUES('binance_copy',?,?,'historical_verified','fixture')", id, stable("binance_copy", id))
	}
	execTest(t, tx, "INSERT INTO m01_member(source,source_id,stable_id,qualification,proof_ref) VALUES('911quant','1',?,'historical_verified','fixture')", stable("911quant", "1"))
	for _, p := range []struct{ source, id, endpoint, kind, logical, path, raw string }{
		{"binance_copy", "T", "positions", "position", "p", "/data/list/0", `{"positionId":"p","symbol":"BTCUSDT","side":"LONG","opened":1699999999000,"closed":1700000000000,"closingPnl":"-1.004","pnlCurrency":"USDT"}`},
		{"911quant", "1", "events", "event", "n:2", "/0", `{"id":2,"traderId":1,"symbol":"BTCUSDT","venue":"binance","market":"UM","contractType":"PERPETUAL","side":"SHORT","sourceTime":"2023-11-14T22:13:20Z","complete":true,"baselineReady":true,"quantityUnit":"BTC","beforeQuantity":"0","afterQuantity":"1","quantity":"1","action":"open"}`},
	} {
		v, e := decode([]byte(p.raw))
		if e != nil {
			t.Fatal(e)
		}
		h, _ := canonical(v)
		raw := []byte("[" + p.raw + "]")
		if p.kind == "position" {
			raw = []byte(`{"success":true,"code":"000000","data":{"total":1,"list":[` + p.raw + `]}}`)
		}
		rh := digest(raw)
		req := p.endpoint
		execTest(t, tx, "INSERT INTO m01_payload VALUES(?,?)", rh, raw)
		execTest(t, tx, `INSERT INTO m01_deep_job(id,source,source_id,endpoint,mode,state,created_ms,due_ms,priority,row_count,used,budget) VALUES(?,?,?,?,'refresh','complete',1,1,1,1,1,1)`, req, p.source, p.id, p.endpoint)
		execTest(t, tx, `INSERT INTO m01_request(id,source,endpoint,at_ms,outcome,http_status,response_hash) VALUES(?,?,?,1,'success',200,?)`, req, p.source, p.endpoint, rh)
		execTest(t, tx, "INSERT INTO m01_deep_attempt VALUES(?,?,1,1,'')", req, req)
		execTest(t, tx, "INSERT INTO m01_deep_page(job_id,page,request_id,total,count,cursor,observed_ms) VALUES(?,1,?,1,1,'',1700000000002)", req, req)
		execTest(t, tx, "INSERT INTO m01_deep_revision VALUES(?,?,?,?,?,?,?,NULL,1700000000002)", p.source, p.id, p.kind, p.logical, h, req, p.path)
		execTest(t, tx, "INSERT INTO m01_deep_observation VALUES(?,?,?,?,?,?,?,1700000000002)", req, p.path, p.source, p.id, p.kind, p.logical, h)
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
	o.batch = 5000
	return o
}
func TestReviewGate(t *testing.T) {
	o := completeSample(t, t.TempDir())
	if _, e := Build(t.Context(), o); e != nil {
		t.Fatal(e)
	}
	path := o.Output + ".jsonl"
	f, e := os.Create(path)
	if e != nil {
		t.Fatal(e)
	}
	for _, x := range receiptsFor(t, o) {
		if e = json.NewEncoder(f).Encode(x); e != nil {
			t.Fatal(e)
		}
	}
	f.Close()
	a, e := Accept(t.Context(), o, path)
	if e != nil || !a.EligibleForReview || a.RealAcceptance || a.ReplayEvents != 3 {
		t.Fatal(a.Blockers, a.ReplayEvents, e)
	}
}

func TestObservationReviewAndDecisionIsolation(t *testing.T) {
	o := completeSample(t, t.TempDir())
	p, err := Preflight(t.Context(), o)
	if err != nil || !p.SeedMatched || len(p.Blockers) != 0 || p.CompleteRankings != 2 || p.Versions["binance_copy/order"] != 3 || p.LastBeijing != "2023-11-15T06:13:22.002+08:00" {
		t.Fatal(p, err)
	}
	if _, err = os.Stat(o.Output); !os.IsNotExist(err) {
		t.Fatal("preflight created output")
	}
	a, err := Accept(t.Context(), o, "")
	if err != nil || !a.DataEligibleForReview || a.EligibleForReview || a.RealAcceptance || a.ReplayEvents != 0 || a.PrefixChecked || a.FirstObserved["order"] != 3 || !reflect.DeepEqual(a.DecisionBlockers, []string{"no_verified_decision_time_sample"}) {
		t.Fatal(a.Blockers, a.DecisionBlockers, a.FirstObserved, err)
	}
	for _, s := range a.Samples {
		if s.Origin == "runtime" && s.FirstObservedUTC == "" {
			t.Fatal("missing observed sample")
		}
	}
	o.Archive = o.Output
	p, err = Preflight(t.Context(), o)
	if err != nil || p.SeedMatched || !reflect.DeepEqual(p.Blockers, []string{"seed_sha_mismatch"}) {
		t.Fatal(p, err)
	}
	p, err = Preflight(t.Context(), pair(t, t.TempDir()))
	if err != nil || !p.SeedMatched || len(p.Blockers) != 3 {
		t.Fatal(p, err)
	}
}

func TestReportRecoveryOnly(t *testing.T) {
	o := pair(t, t.TempDir())
	ctx := t.Context()
	o.ExistingOnly = true
	missing := func(path string) {
		t.Helper()
		if _, err := Accept(ctx, o, ""); err == nil {
			t.Fatal("missing result accepted")
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("unexpected rebuild", path)
		}
	}
	missing(o.Output)
	o.ExistingOnly = false
	if _, err := Build(ctx, o); err != nil {
		t.Fatal(err)
	}
	o.ExistingOnly = true
	missing(o.Output + ".recheck.db")
	o.ExistingOnly = false
	a, err := Accept(ctx, o, "")
	if err != nil {
		t.Fatal(err)
	}
	o.ExistingOnly = true
	b, err := Accept(ctx, o, "")
	if err != nil || !b.RebuildVerified || b.Digest != a.Digest || !reflect.DeepEqual(a.Blockers, b.Blockers) {
		t.Fatal(err, b.Blockers)
	}
	o.Runtime = o.Archive
	if _, err = Accept(ctx, o, ""); err == nil {
		t.Fatal("accepted changed input")
	}
}
