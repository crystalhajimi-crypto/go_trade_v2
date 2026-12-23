package pipeline

import (
	"bytes"
	"compress/flate"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

func mustDecimal(t *testing.T, s string) domain.Decimal {
	t.Helper()
	d, e := domain.ParseDecimal(s)
	if e != nil {
		t.Fatal(e)
	}
	return d
}
func TestAnchoredTransitions(t *testing.T) {
	for _, c := range []struct {
		before, qty                   string
		side                          domain.Side
		position                      domain.PositionSide
		action, after, closed, opened string
	}{
		{"3", "5", domain.Sell, domain.Both, "reverse", "-2", "3", "2"},
		{"-3", "5", domain.Buy, domain.Both, "reverse", "2", "3", "2"},
		{"3", "2", domain.Sell, domain.Long, "reduce", "1", "2", "0"},
		{"3", "3", domain.Buy, domain.Short, "close", "0", "3", "0"},
		{"0", "2", domain.Sell, domain.Short, "open", "2", "0", "2"},
		{"1", "2", domain.Sell, domain.Short, "add", "3", "0", "2"},
	} {
		got, err := Reconstruct(mustDecimal(t, c.before), mustDecimal(t, c.qty), c.side, c.position)
		if err != nil || got.Action != c.action || got.After.String() != c.after || got.Closed.String() != c.closed || got.Opened.String() != c.opened || got.Quality != domain.QualityKnown {
			t.Fatalf("%+v %v: %+v", c, err, got)
		}
	}
	got, e := Reconstruct(domain.Decimal{}, mustDecimal(t, "5"), domain.Sell, domain.Both)
	if e != nil || got.Action != "unknown" || got.Before.Known() || got.After.Known() || got.Delta.String() != "-5" {
		t.Fatalf("unknown baseline: %+v %v", got, e)
	}
	got, e = Reconstruct(mustDecimal(t, "1"), mustDecimal(t, "2"), domain.Sell, domain.Long)
	if e != nil || got.Quality != domain.QualityConflict || got.After.Known() {
		t.Fatalf("hedge cross: %+v %v", got, e)
	}
}

func TestNormalizePrecisionUnknownAndSourceBoundary(t *testing.T) {
	v, err := decode([]byte(`{"symbol":"BTCUSDT","side":"SELL","positionSide":"LONG","executedQty":"0.000000000000000001","avgPrice":1.234567890123456789e2,"totalPnl":"0","orderTime":1700000000000,"orderUpdateTime":1700000000001}`))
	if err != nil {
		t.Fatal(err)
	}
	r, err := normalize("binance_copy", "id", "order", v.(map[string]any))
	if err != nil {
		t.Fatal(err)
	}
	if r.Amounts["avg_price"].Amount.Value.String() != "123.4567890123456789" || r.Amounts["quantity"].Amount.Value.String() != "0.000000000000000001" || r.Amounts["reported_pnl"].Amount.Value.String() != "0" || r.Amounts["reported_pnl"].Unit != "" || r.PositionSide != domain.Long || r.Side != domain.Sell || r.Behavior.After.Known() || r.DecisionEligible {
		t.Fatalf("%+v", r)
	}
	v, err = decode([]byte(`{"traderId":1,"id":2,"side":"SHORT","action":"reduce","beforeQuantity":"5","afterQuantity":2,"quantityUnit":"base","complete":true,"baselineReady":true,"equity":"3.1","equityStale":true,"pnlCurrency":"USDT","realizedPnl":"0"}`))
	if err != nil {
		t.Fatal(err)
	}
	r, err = normalize("911quant", "1", "event", v.(map[string]any))
	if err != nil || r.Behavior.Action != "reduce" || r.Behavior.Closed.String() != "3" || r.Amounts["equity"].Amount.Quality != domain.QualityStale || r.Amounts["unrealized_pnl"].Amount.Value.Known() {
		t.Fatalf("%+v %v", r, err)
	}
	if _, err = normalize("911quant", "9", "event", v.(map[string]any)); err == nil {
		t.Fatal("identity mismatch accepted")
	}
	if _, err = decode([]byte(`{"a":{"x":1,"x":2}}`)); err == nil {
		t.Fatal("duplicate JSON key accepted")
	}
}

func execTest(t *testing.T, q interface {
	Exec(string, ...any) (sql.Result, error)
}, s string, args ...any) {
	t.Helper()
	if _, e := q.Exec(s, args...); e != nil {
		t.Fatalf("%s: %v", s, e)
	}
}

// Use the actual pinned upstream DDL rather than hand inventing table shapes.
func upstreamDDL(t *testing.T, path, name string) string {
	t.Helper()
	b, e := os.ReadFile(filepath.Join("..", "..", path))
	if e != nil {
		t.Fatal(e)
	}
	_, s, ok := strings.Cut(string(b), "const "+name+" = `")
	if !ok {
		t.Fatal(name)
	}
	s, _, ok = strings.Cut(s, "`")
	if !ok {
		t.Fatal(name)
	}
	return s
}
func openFixture(t *testing.T, path string) *sql.DB {
	t.Helper()
	d, e := sql.Open("sqlite", uri(path, "mode=rwc&_pragma=foreign_keys(1)&_pragma=journal_mode(DELETE)"))
	if e != nil {
		t.Fatal(e)
	}
	d.SetMaxOpenConns(1)
	return d
}
func stable(source, id string) string {
	b, _ := json.Marshal(struct{ Source, ID string }{source, id})
	return digest(b)
}
func makeArchive(t *testing.T, path string, raw []byte) string {
	t.Helper()
	d := openFixture(t, path)
	execTest(t, d, "PRAGMA application_id=1196709426; PRAGMA user_version=1")
	ddl := upstreamDDL(t, "internal/legacy/business.go", "businessDDL")
	if digest([]byte(ddl)) != archiveDDLHash {
		t.Fatal("archive schema drift")
	}
	execTest(t, d, ddl)
	execTest(t, d, "INSERT INTO m01_business_meta VALUES(1,2,?,'lineage')", archiveDDLHash)
	execTest(t, d, "INSERT INTO m01_business_import VALUES('import','main','holdings',1)")
	execTest(t, d, "INSERT INTO m01_source_identity VALUES('binance_copy','T',?)", stable("binance_copy", "T"))
	execTest(t, d, "INSERT INTO m01_historical_proof VALUES('import','binance_copy','T','historical_verified',?)", []byte(`{"state":"historical_verified"}`))
	h := digest(raw)
	id := key("binance_copy", "T", "order", "old-fingerprint", h)
	var compressed bytes.Buffer
	compressed.Write([]byte{0, 'M', 'Z', 2})
	z, _ := flate.NewWriter(&compressed, flate.BestSpeed)
	z.Write(raw)
	z.Close()
	execTest(t, d, "INSERT INTO m01_raw_evidence VALUES(?,'binance_copy','T','order','old-fingerprint',?,?)", id, h, compressed.Bytes())
	execTest(t, d, `INSERT INTO m01_legacy_revision VALUES('row','rev','main','order_fingerprints','binance_copy','T','order','old-fingerprint',NULL,NULL,'raw_json',?,X'00',X'00',X'00','')`, id)
	execTest(t, d, `INSERT INTO m01_legacy_revision VALUES('missing','rev','main','order_observations','binance_copy','T','order','other',NULL,NULL,'',NULL,X'00',X'00',X'00','missing_original_payload')`)
	execTest(t, d, "INSERT INTO m01_import_table VALUES('import','main','order_fingerprints',X'00'),('import','main','order_observations',X'00')")
	execTest(t, d, "INSERT INTO m01_import_row VALUES('import','main','order_fingerprints',1,'row','rev'),('import','main','order_observations',1,'missing','rev')")
	if e := d.Close(); e != nil {
		t.Fatal(e)
	}
	hash, _, err := fingerprint(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	return hash
}
func makeRuntime(t *testing.T, path, seed string, raw []byte, rankings bool) {
	t.Helper()
	d := openFixture(t, path)
	defer d.Close()
	execTest(t, d, "PRAGMA application_id=1196709426; PRAGMA user_version=1")
	ddl := upstreamDDL(t, "internal/collector/store.go", "runtimeDDL") + upstreamDDL(t, "internal/collector/deep_schema.go", "deepDDL")
	if digest([]byte(ddl)) != runtimeDDLHash {
		t.Fatal("runtime schema drift")
	}
	execTest(t, d, ddl)
	execTest(t, d, "INSERT INTO m01_runtime_meta VALUES(1,2,?,'instance',?,'import','lineage',X'00')", runtimeDDLHash, seed)
	execTest(t, d, "INSERT INTO m01_member(source,source_id,stable_id,qualification,proof_ref) VALUES('binance_copy','T',?,'historical_verified','proof')", stable("binance_copy", "T"))
	v, e := decode(raw)
	if e != nil {
		t.Fatal(e)
	}
	h, e := canonical(v)
	if e != nil {
		t.Fatal(e)
	}
	resp := []byte(fmt.Sprintf(`{"success":true,"code":"000000","data":{"total":1,"list":[%s]}}`, raw))
	rh := digest(resp)
	execTest(t, d, "INSERT INTO m01_payload VALUES(?,?)", rh, resp)
	execTest(t, d, `INSERT INTO m01_deep_job(id,source,source_id,endpoint,mode,state,created_ms,due_ms,priority,row_count,used,budget) VALUES('deep','binance_copy','T','orders','incremental','complete',1,1,1,1,1,1)`)
	execTest(t, d, `INSERT INTO m01_request(id,source,endpoint,at_ms,outcome,http_status,response_hash) VALUES('request','binance_copy','orders',1,'success',200,?)`, rh)
	execTest(t, d, "INSERT INTO m01_deep_attempt VALUES('request','deep',1,1,'')")
	execTest(t, d, "INSERT INTO m01_deep_page(job_id,page,request_id,total,count,cursor,observed_ms) VALUES('deep',1,'request',1,1,'',1700000000002)")
	execTest(t, d, "INSERT INTO m01_deep_revision VALUES('binance_copy','T','order',?,?,'request','/data/list/0',NULL,1700000000002)", h, h)
	execTest(t, d, "INSERT INTO m01_deep_observation VALUES('request','/data/list/0','binance_copy','T','order',?,?,1700000000002)", h, h)
	execTest(t, d, "INSERT INTO m01_deep_watermark VALUES('binance_copy','T','orders',1700000000000,1700000000001,1700000000002,'deep')")
	if !rankings {
		return
	}
	tx, e := d.Begin()
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	for batch := 1; batch <= 2; batch++ {
		job := fmt.Sprintf("rank%d", batch)
		at := int64(1700000000000) + int64(batch)*48*3600*1000
		execTest(t, tx, "INSERT INTO m01_rank_job(id,state,created_ms,first_total,used,budget) VALUES(?,'complete',?,1000,34,40)", job, at)
		for page := 1; page <= 34; page++ {
			entries := []map[string]any{}
			limit := min(30, 1000-(page-1)*30)
			for i := 0; i < limit; i++ {
				rank := (page-1)*30 + i + 1
				n := rank
				if batch == 2 {
					if rank == 1 {
						n = 101
					} else if rank == 101 {
						n = 1
					}
				}
				trader := fmt.Sprintf("rank-%04d", n)
				entries = append(entries, map[string]any{"leadPortfolioId": trader, "pnl": fmt.Sprint(1001 - rank)})
			}
			b, _ := json.Marshal(map[string]any{"code": "000000", "success": true, "data": map[string]any{"total": 1000, "list": entries}})
			h := digest(b)
			request := fmt.Sprintf("%s-%02d", job, page)
			req, _ := json.Marshal(map[string]any{"pageNumber": page, "pageSize": 30, "timeRange": "90D", "dataType": "PNL", "order": "DESC", "portfolioType": "PUBLIC", "userAsset": 0, "favoriteOnly": false, "hideFull": false, "nickname": ""})
			execTest(t, tx, "INSERT INTO m01_payload VALUES(?,?) ON CONFLICT DO NOTHING", h, b)
			execTest(t, tx, "INSERT INTO m01_request(id,source,job_id,endpoint,page,at_ms,request_json,outcome,http_status,response_hash) VALUES(?,'binance_copy',?,'ranking',?,?,?,'success',200,?)", request, job, page, at, req, h)
			execTest(t, tx, "INSERT INTO m01_rank_page VALUES(?,?,?,1000,?,?)", job, page, request, limit, at)
			for i, row := range entries {
				execTest(t, tx, "INSERT INTO m01_rank_item VALUES(?,?,?,?,?,?)", job, (page-1)*30+i+1, row["leadPortfolioId"], page, i, row["pnl"])
			}
		}
	}
	if e = tx.Commit(); e != nil {
		t.Fatal(e)
	}
}

func TestSnapshotPipelineAuditAndTamper(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	archive := filepath.Join(dir, "archive.db")
	runtime := filepath.Join(dir, "runtime.db")
	out := filepath.Join(dir, "result.db")
	raw := []byte(`{"symbol":"BTCUSDT","side":"SELL","positionSide":"LONG","executedQty":"0.01","avgPrice":"12345.01","totalPnl":"0","pnlCurrency":"USDT","orderTime":1700000000000,"orderUpdateTime":1700000000001}`)
	seed := makeArchive(t, archive, raw)
	makeRuntime(t, runtime, seed, raw, true)
	opt := Options{Archive: archive, Runtime: runtime, Output: out}
	r, e := Build(ctx, opt)
	if e != nil {
		t.Fatal(e)
	}
	if !r.Complete || r.RealAcceptance || r.Counts["order"] != 1 || r.Counts["ranking_entry"] != 2000 || r.Counts["ranking_event"] != 2 || r.Counts["evidence"] != 2002 || r.Quality["archive:legacy_revision:order//missing_original_payload"] != 1 {
		t.Fatalf("%+v", r)
	}
	d := openFixture(t, out)
	var normalized []byte
	if e = d.QueryRow("SELECT normalized FROM record WHERE kind='order'").Scan(&normalized); e != nil {
		t.Fatal(e)
	}
	var rec Record
	if e = json.Unmarshal(normalized, &rec); e != nil {
		t.Fatal(e)
	}
	if rec.Amounts["avg_price"].Amount.Value.String() != "12345.01" || rec.Amounts["reported_pnl"].Amount.Value.String() != "0" || rec.Behavior.Before.Known() {
		t.Fatalf("bad normalized record %+v", rec)
	}
	var count int
	if e = d.QueryRow("SELECT count(*) FROM ranking_event WHERE gap=1").Scan(&count); e != nil || count != 2 {
		t.Fatalf("gap count=%d %v", count, e)
	}
	d.Close()
	a, e := Audit(ctx, opt)
	if e != nil || !a.RebuildVerified || a.Digest != r.Digest {
		t.Fatalf("audit: %+v %v", a, e)
	}
	if _, e = Build(ctx, opt); e == nil {
		t.Fatal("overwrote old publication")
	}
	d = openFixture(t, out)
	execTest(t, d, "UPDATE record SET normalized=X'00' WHERE kind='order'")
	d.Close()
	if _, e = Inspect(ctx, out); e == nil {
		t.Fatal("tampering undetected")
	}
}

func TestRefuseChangedInputOrSidecar(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	archive := filepath.Join(dir, "archive.db")
	runtime := filepath.Join(dir, "runtime.db")
	out := filepath.Join(dir, "result.db")
	raw := []byte(`{"symbol":"BTCUSDT","side":"BUY","positionSide":"BOTH","executedQty":"1"}`)
	seed := makeArchive(t, archive, raw)
	makeRuntime(t, runtime, seed, raw, false)
	opt := Options{Archive: archive, Runtime: runtime, Output: out}
	if err := os.WriteFile(archive+"-wal", []byte("unsafe"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, e := Build(ctx, opt); e == nil {
		t.Fatal("accepted live sidecar")
	}
	os.Remove(archive + "-wal")
	d := openFixture(t, runtime)
	execTest(t, d, "UPDATE m01_payload SET raw=X'00'")
	d.Close()
	if _, e := Build(ctx, opt); e == nil {
		t.Fatal("accepted corrupt raw payload")
	}
	if _, e := os.Stat(out); !os.IsNotExist(e) {
		t.Fatal("partial publication visible")
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, e := Build(cancelCtx, opt); e == nil {
		t.Fatal("cancelled build succeeded")
	}
}

func TestTimeSemantics(t *testing.T) {
	if _, ok := timestamp(json.Number("0")).Time(); ok {
		t.Fatal("epoch fabricated")
	}
	a, ok := timestamp("2026-01-01T03:00:00+03:00").Time()
	if !ok || a.Location() != time.UTC || a.Hour() != 0 {
		t.Fatalf("%v", a)
	}
}

func TestRevisionsAndIncompleteRanking(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	runtime := filepath.Join(dir, "runtime.db")
	out := filepath.Join(dir, "result.db")
	raw := []byte(`{"symbol":"BTCUSDT","side":"BUY","positionSide":"BOTH","executedQty":"1"}`)
	makeRuntime(t, runtime, "seed", raw, false)
	db := openFixture(t, runtime)
	execTest(t, db, "INSERT INTO m01_rank_job(id,state,created_ms,first_total,used,budget) VALUES('failed','failed',1,1000,0,40)")
	db.Close()
	r, err := Build(ctx, Options{Runtime: runtime, Output: out})
	if err != nil || r.Counts["ranking_event"] != 0 || r.Counts["ranking_publication"] != 0 || r.Quality["runtime-ranking:jobs:excluded_noncomplete"] != 1 {
		t.Fatalf("incomplete ranking: %+v %v", r, err)
	}
	db = openFixture(t, out)
	execTest(t, db, "DROP VIEW standard_order; CREATE VIEW standard_order AS SELECT * FROM record WHERE 0")
	db.Close()
	if _, err = Inspect(ctx, out); err == nil {
		t.Fatal("changed schema not detected")
	}
}

func TestRadarMissingBaselineAndUnit(t *testing.T) {
	for _, raw := range []string{
		`{"traderId":1,"side":"LONG","beforeQuantity":"0","afterQuantity":"5","complete":true,"baselineReady":true}`,
		`{"traderId":1,"side":"LONG","beforeQuantity":"0","afterQuantity":"5","quantityUnit":"base","complete":false,"baselineReady":true}`,
	} {
		v, err := decode([]byte(raw))
		if err != nil {
			t.Fatal(err)
		}
		r, err := normalize("911quant", "1", "event", v.(map[string]any))
		if err != nil || r.Behavior.Quality != domain.QualityUnknown || r.Behavior.After.Known() {
			t.Fatalf("%+v %v", r, err)
		}
	}
}

func TestArchiveFirstObservationUTC(t *testing.T) {
	dir := t.TempDir()
	archive, out := filepath.Join(dir, "archive.db"), filepath.Join(dir, "out.db")
	makeArchive(t, archive, []byte(`{"symbol":"BTCUSDT","side":"BUY","positionSide":"LONG","executedQty":"1"}`))
	d := openFixture(t, archive)
	execTest(t, d, "UPDATE m01_legacy_revision SET observed_at='2026-12-23T00:00:00.000000001Z' WHERE row_key='row'")
	execTest(t, d, `INSERT INTO m01_legacy_revision SELECT 'early',revision,library,table_name,source,source_id,dataset,record_key,'2026-12-23T00:00:00Z',NULL,raw_kind,evidence_id,payload,field_checks,time_checks,issue FROM m01_legacy_revision WHERE row_key='row'`)
	execTest(t, d, "INSERT INTO m01_import_row VALUES('import','main','order_fingerprints',2,'early','rev')")
	d.Close()
	if _, err := Build(context.Background(), Options{Archive: archive, Output: out}); err != nil {
		t.Fatal(err)
	}
	db := openFixture(t, out)
	defer db.Close()
	var got string
	if err := db.QueryRow("SELECT observed FROM evidence WHERE origin='archive'").Scan(&got); err != nil || got != "2026-12-23T00:00:00Z" {
		t.Fatalf("earliest UTC: %q %v", got, err)
	}
}
