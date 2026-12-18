package collector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

func TestRuntimeAuditAndOfflineRestore(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	queue(t, s, DeepSpec{ID: "audit-detail", Source: Binance, SourceID: "id-0001", Endpoint: "detail", Budget: 1})
	tick(t, s, Binance, fixtureHTTP(`{"success":true,"code":"000000","data":{"leadPortfolioId":"id-0001","marginBalance":"123.4567890123456789"}}`))
	queue(t, s, DeepSpec{ID: "audit-radar", Source: Radar, Endpoint: "traders", Budget: 1})
	tick(t, s, Radar, fixtureHTTP(`{"traders":[{"id":2,"name":"A","equity":"100.0000000001","positions":[]},{"id":3,"name":"B","positions":[]}],"serverTime":"2026-12-16T10:00:00Z"}`))
	a, err := AuditRuntime(ctx, s.path, "", c)
	if err != nil || !a.Complete || a.VerifiedDeepJobs != 2 || a.VerifiedRankRows != 1000 || !a.Guards[Binance].HandoffVerified || !a.Guards[Radar].HandoffVerified {
		t.Fatalf("audit %v %+v", err, a)
	}
	backup := filepath.Join(t.TempDir(), "backup.db")
	restored := filepath.Join(t.TempDir(), "restored.db")
	if err = s.db.Backup(ctx, backup); err != nil {
		t.Fatal(err)
	}
	if err = storage.Restore(ctx, backup, restored); err != nil {
		t.Fatal(err)
	}
	cmp, err := CompareRuntime(ctx, s.path, restored, c)
	if err != nil || !cmp.Equal || cmp.Right.Guards[Binance].HandoffVerified || cmp.Right.Guards[Radar].HandoffVerified {
		t.Fatalf("comparison %v %+v", err, cmp)
	}
	db, err := storage.Open(ctx, restored)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Write(ctx, func(tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, "UPDATE m01_deep_revision SET source_time='tampered' WHERE source='binance_copy'")
		return e
	})
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	a, err = AuditRuntime(ctx, restored, "", c)
	if err == nil || a.Issues["deep_readback"] == 0 {
		t.Fatalf("tampered time not detected %v %+v", err, a)
	}
}
func TestAutomaticQueueBoundAndRadarRefreshPriority(t *testing.T) {
	ctx := context.Background()
	s, _, _ := setupDeep(t)
	p, err := s.planDeep(ctx, Binance, 2, 5, true)
	if err != nil || len(p.Created) != 2 {
		t.Fatalf("%+v %v", p, err)
	}
	p, err = s.planDeep(ctx, Binance, 2, 5, true)
	if err != nil || len(p.Created) != 0 || !p.QueueFull || p.ActiveBefore != 2 {
		t.Fatalf("%+v %v", p, err)
	}
	p, err = s.planDeep(ctx, Radar, 1, 1, true)
	if err != nil || len(p.Created) != 1 || p.Created[0].Endpoint != "traders" {
		t.Fatalf("%+v %v", p, err)
	}
}
func TestWorkerFiniteCooldownAndSample(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	queue(t, s, DeepSpec{ID: "worker-429", Source: Radar, Endpoint: "traders", Budget: 1})
	x, err := s.deepOnce(ctx, Radar, func(context.Context, deepHTTP) response { return response{status: 429, reason: "http_status"} })
	if err == nil || x.Job == nil || x.Job.State != "failed" {
		t.Fatalf("%+v %v", x, err)
	}
	failure := err
	until, err := s.workerCooldown(ctx, Radar, DispatchResult{Deep: &x}, failure)
	if err != nil || until <= c.Now().UnixMilli() {
		t.Fatalf("cooldown %d %v", until, err)
	}
	advance(t, c, time.Duration(until-c.Now().UnixMilli()+1)*time.Millisecond)
	until, err = s.workerCooldown(ctx, Radar, DispatchResult{Deep: &x}, failure)
	if err != nil || until != 0 {
		t.Fatalf("expired cooldown %d %v", until, err)
	}
	w := WorkerResult{Source: Radar}
	if err = s.workerSample(ctx, &w); err != nil || w.Samples != 1 || w.PeakDBBytes == 0 || w.RequestsAtStart != w.RequestsAtEnd {
		t.Fatalf("%+v %v", w, err)
	}
}

func TestRuntimeAuditMissingPathAndBudgetTamper(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	missing := filepath.Join(t.TempDir(), "missing.db")
	if _, err := AuditRuntime(ctx, missing, "", c); err == nil {
		t.Fatal("missing runtime accepted")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatal("audit created runtime", err)
	}
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, "UPDATE m01_request SET at_ms=(SELECT min(at_ms) FROM m01_request WHERE source='binance_copy' AND outcome='success') WHERE id=(SELECT id FROM m01_request WHERE source='binance_copy' AND outcome='success' ORDER BY at_ms DESC LIMIT 1)")
		return e
	})
	if err != nil {
		t.Fatal(err)
	}
	a, err := AuditRuntime(ctx, s.path, "", c)
	if err == nil || a.Issues["interval"] == 0 {
		t.Fatalf("budget ledger tamper not detected %+v %v", a, err)
	}
}

func TestWorkerIsolatesCrossPageDuplicate(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	queue(t, s, DeepSpec{ID: "duplicate-copiers", Source: Binance, SourceID: "id-0001", Endpoint: "copiers", Budget: 3})
	// A complete first page followed by an otherwise valid last page that
	// repeats a logical ID simulates mutable upstream page membership.
	var rows []string
	for i := 0; i < 30; i++ {
		rows = append(rows, fmt.Sprintf("{\"copyPortfolioId\":\"copier-%02d\"}", i))
	}
	first := "{\"code\":\"000000\",\"success\":true,\"data\":{\"total\":31,\"list\":[" + strings.Join(rows, ",") + "]}}"
	j := tick(t, s, Binance, fixtureHTTP(first))
	if j.State != "pending" || j.Page != 2 || j.RowCount != 30 {
		t.Fatal(j)
	}
	advance(t, c, 8*time.Second)
	raw := `{"code":"000000","success":true,"data":{"total":31,"list":[{"copyPortfolioId":"copier-00"}]}}`
	x, failure := s.deepOnce(ctx, Binance, fixtureHTTP(raw))
	if failure == nil || x.Job == nil || x.Job.State != "failed" || x.Reason != "cross_page_duplicate" ||
		x.Job.Used != 2 || x.Job.Page != 2 || x.Job.RowCount != 30 {
		t.Fatalf("duplicate settlement %+v %v", x, failure)
	}
	a, err := s.AuditDeep(ctx, x.Job.ID)
	if err != nil || a.GapReason == nil || *a.GapReason != x.Reason || a.Attempts != 2 ||
		a.SuccessfulPages != 1 || a.VerifiedObservations != 30 {
		t.Fatalf("duplicate evidence %+v %v", a, err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_payload WHERE hash=?", digest([]byte(raw))) != 1 ||
		countRows(t, s, "SELECT count(*) FROM m01_deep_watermark WHERE source_id='id-0001' AND endpoint='copiers'") != 0 {
		t.Fatal("missing failed payload or invented watermark")
	}
	result := DispatchResult{Deep: &x, Reason: x.Reason}
	until, err := s.workerCooldown(ctx, Binance, result, failure)
	if err != nil || until <= c.Now().UnixMilli() {
		t.Fatalf("duplicate should isolate with existing cooldown: %d %v", until, err)
	}
	if got, err := s.workerCooldown(ctx, Binance, result, errors.New("storage failure")); err != nil || got != 0 {
		t.Fatalf("storage error incorrectly recoverable: %d %v", got, err)
	}
	if got, err := s.workerCooldown(ctx, Radar, result, failure); err != nil || got != 0 {
		t.Fatalf("wrong source incorrectly recoverable: %d %v", got, err)
	}
	// A blocked guard must not be treated as a recoverable
	// settled pagination failure, even if the returned job looks identical.
	err = s.db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE m01_guard SET blocked=1 WHERE source=?", Binance)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := s.workerCooldown(ctx, Binance, result, failure); err != nil || got != 0 {
		t.Fatalf("blocked guard incorrectly recoverable: %d %v", got, err)
	}
	err = s.db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE m01_guard SET blocked=0 WHERE source=?", Binance)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	queue(t, s, DeepSpec{ID: "next-detail", Source: Binance, SourceID: "id-0002", Endpoint: "detail", Budget: 1})
	calls := 0
	before := countRows(t, s, "SELECT count(*) FROM m01_request WHERE source=?", Binance)
	// A subsequent dispatch before the cooldown cannot send.
	if _, err := s.deepOnce(ctx, Binance, func(context.Context, deepHTTP) response { calls++; return response{} }); err != nil || calls != 0 {
		t.Fatalf("cooldown bypassed: %d %v", calls, err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_request WHERE source=?", Binance) != before {
		t.Fatal("cooldown consumed another request")
	}
	advance(t, c, time.Duration(until-c.Now().UnixMilli()+1)*time.Millisecond)
	next := tick(t, s, Binance, fixtureHTTP(`{"success":true,"code":"000000","data":{"leadPortfolioId":"id-0002","marginBalance":"1"}}`))
	if next.ID != "next-detail" || next.State != "complete" {
		t.Fatal(next)
	}
	original, err := s.DeepJob(ctx, x.Job.ID)
	if err != nil || original.State != "failed" || original.Used != 2 ||
		countRows(t, s, "SELECT count(*) FROM m01_request WHERE source=?", Binance) != before+1 {
		t.Fatalf("failed job retried or ledger changed: %+v %v", original, err)
	}
	audit, err := AuditRuntime(ctx, s.path, "", c)
	if err != nil || !audit.Complete || !audit.Quiescent || audit.Guards[Binance].BudgetViolations != 0 ||
		audit.Guards[Binance].IntervalViolations != 0 || audit.Guards[Binance].UnknownRequests != 0 {
		t.Fatalf("final audit %+v %v", audit, err)
	}
}
