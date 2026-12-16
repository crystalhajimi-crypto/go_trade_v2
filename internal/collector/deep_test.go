package collector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

const completeGuardConfig = `{"binance":{"interval_seconds":8,"hourly_limit":500},"911quant":{"interval_seconds":8,"hourly_limit":500},"endpoint_hourly_limits":{"binance":{"ranking":80,"detail":60,"positions":120,"orders":300,"copiers":60},"911quant":{"traders":240,"events":180,"history":30,"trader_detail":60}}}`

func advance(t *testing.T, c *domain.ManualClock, d time.Duration) {
	t.Helper()
	if err := c.Advance(d); err != nil {
		t.Fatal(err)
	}
}
func setupDeep(t *testing.T) (*Store, *domain.ManualClock, string) {
	t.Helper()
	s, c, root := runtimeFixture(t)
	if err := os.WriteFile(configPath(root), []byte(completeGuardConfig), 0600); err != nil {
		t.Fatal(err)
	}
	old, err := os.ReadFile(statePath(root))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sourceStatePath(root, Radar), old, 0600); err != nil {
		t.Fatal(err)
	}
	transfer(t, s, root)
	if err := s.TakeoverSource(context.Background(), root, Radar, true); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if _, err := s.runRanking(context.Background(), "first-rank", fakeSender(t, &calls, nil), fakeWait(c), nil); err != nil || calls != Pages {
		t.Fatal(calls, err)
	}
	advance(t, c, 8*time.Second)
	return s, c, root
}
func queue(t *testing.T, s *Store, spec DeepSpec) DeepJob {
	t.Helper()
	j, err := s.EnqueueDeep(context.Background(), spec)
	if err != nil {
		t.Fatal(spec, err)
	}
	return j
}
func tick(t *testing.T, s *Store, source string, send deepSender) DeepJob {
	t.Helper()
	x, err := s.deepOnce(context.Background(), source, send)
	if err != nil || x.Job == nil {
		t.Fatalf("tick %+v %v", x, err)
	}
	return *x.Job
}
func countRows(t *testing.T, s *Store, query string, args ...any) int {
	t.Helper()
	var n int
	if err := s.db.Query(context.Background(), func(c *sql.Conn) error { return c.QueryRowContext(context.Background(), query, args...).Scan(&n) }); err != nil {
		t.Fatal(err)
	}
	return n
}
func fixtureHTTP(raw string) deepSender {
	return func(context.Context, deepHTTP) response { return response{status: 200, raw: []byte(raw)} }
}

func TestDeepV1UpgradePreservesActualBMarkerDebitAndSeal(t *testing.T) {
	ctx := context.Background()
	c := testClock(t)
	root := t.TempDir()
	path := filepath.Join(root, "runtime.db")
	db, err := storage.Create(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	instance, err := randomID()
	if err != nil {
		t.Fatal(err)
	}
	p := DefaultPolicy()
	raw, _ := json.Marshal(p)
	if err := db.Write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, runtimeDDL); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO m01_runtime_meta VALUES(1,1,?,?,?,?,?,?)", digest([]byte(runtimeDDL)), instance, "seed", "import", "lineage", raw)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	old := &Store{db: db, clock: c, path: path, instance: instance, policy: p}
	oldRoot := filepath.Join(root, "old")
	if err := os.MkdirAll(filepath.Join(oldRoot, "configs"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(oldRoot, "data"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath(oldRoot), []byte(completeGuardConfig), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath(oldRoot), []byte(fmt.Sprintf(`{"requests_ms":[%d],"block_until_ms":0,"block_reason":"","failures":0}`, c.Now().UnixMilli()-10000)), 0600); err != nil {
		t.Fatal(err)
	}
	transfer(t, old, oldRoot)
	calls := 0
	if _, err := old.runRanking(ctx, "v1-batch", fakeSender(t, &calls, nil), fakeWait(c), nil); err != nil {
		t.Fatal(err)
	}
	if countRows(t, old, "SELECT count(*) FROM m01_request") != 35 {
		t.Fatal("v1 debit count")
	}
	marker := filepath.Join(lockPath(oldRoot), "gotrade-v2-seal")
	before, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(ctx, path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	after, err := os.ReadFile(marker)
	if err != nil || string(after) != string(before) {
		t.Fatal("seal changed")
	}
	status, err := s.Status(ctx)
	if err != nil || status.RuntimeVersion != 2 || status.SeedHash != "seed" || !status.HandoffReady || !status.RankingHealthy || status.RequestsLastHour != 35 || status.Identities != 1000 || s.instance != instance {
		t.Fatal(status, err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_deep_job") != 0 || countRows(t, s, "SELECT count(*) FROM m01_rank_item") != 1000 {
		t.Fatal("old data changed")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(ctx, path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "upgraded-detail", Source: Binance, SourceID: "id-0001", Endpoint: "detail", Budget: 1})
	j := tick(t, s, Binance, fixtureHTTP(`{"success":true,"code":"000000","data":{"leadPortfolioId":"id-0001","marginBalance":"123.4567890123456789"}}`))
	if j.State != "complete" || j.RowCount != 1 || countRows(t, s, "SELECT count(*) FROM m01_request") != 36 {
		t.Fatal(j)
	}
}

func TestDeepBinanceEndpointsDedupAndReadback(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	raw := `{"success":true,"code":"000000","data":{"leadPortfolioId":"id-0001","marginBalance":"123.4567890123456789","copyAum":null,"copierPnl":"-0.0","positionShow":false}}`
	spec := DeepSpec{ID: "detail-one", Source: Binance, SourceID: "id-0001", Endpoint: "funds", Budget: 1}
	j := queue(t, s, spec)
	if j.Endpoint != "detail" {
		t.Fatal(j)
	}
	// A funds alias is not a distinct new request path.
	second := spec
	second.ID = "alias-duplicate"
	second.Endpoint = "detail"
	if _, err := s.EnqueueDeep(ctx, second); err == nil {
		t.Fatal("duplicate active detail")
	}
	got := tick(t, s, Binance, func(_ context.Context, r deepHTTP) response {
		if r.Method != "GET" || !strings.HasSuffix(r.URL, "detail?portfolioId=id-0001") {
			t.Fatal(r)
		}
		return response{status: 200, raw: []byte(raw)}
	})
	if got.State != "complete" || got.RowCount != 1 || got.Used != 1 {
		t.Fatal(got)
	}
	if _, err := s.EnqueueDeep(ctx, spec); err != nil {
		t.Fatal(err)
	}
	calls := 0
	if x, err := s.deepOnce(ctx, Binance, func(context.Context, deepHTTP) response { calls++; return response{} }); err != nil || x.Job != nil || calls != 0 {
		t.Fatal(x, err, calls)
	}
	advance(t, c, 8*time.Second)
	second.ID = "detail-two"
	queue(t, s, second)
	got = tick(t, s, Binance, fixtureHTTP(raw))
	if got.State != "complete" {
		t.Fatal(got)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_deep_revision WHERE kind='detail'") != 1 || countRows(t, s, "SELECT count(*) FROM m01_deep_observation WHERE kind='detail'") != 2 || countRows(t, s, "SELECT count(*) FROM m01_payload WHERE hash=?", digest([]byte(raw))) != 1 {
		t.Fatal("dedup or observation count")
	}
	a, err := s.AuditDeep(ctx, "detail-two")
	if err != nil || a.Attempts != 1 || a.VerifiedObservations != 1 || a.SuccessfulPages != 1 {
		t.Fatal(a, err)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "pos-one", Source: Binance, SourceID: "id-0001", Endpoint: "positions", Budget: 2})
	pos := `{"code":"000000","success":true,"data":{"total":1,"list":[{"positionId":"p","symbol":"BTCUSDT","side":"LONG","status":"OPEN","opened":10,"updateTime":20,"avgCost":null,"closingPnl":0,"leverage":"10x"}]}}`
	j = tick(t, s, Binance, func(_ context.Context, r deepHTTP) response {
		if r.Method != "POST" || !strings.Contains(r.URL, "position-history") {
			t.Fatal(r)
		}
		return response{status: 200, raw: []byte(pos)}
	})
	if j.State != "complete" || j.RowCount != 1 {
		t.Fatal(j)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "pos-two", Source: Binance, SourceID: "id-0001", Endpoint: "positions", Budget: 2})
	j = tick(t, s, Binance, fixtureHTTP(strings.ReplaceAll(pos, `"closingPnl":0`, `"closingPnl":"-5.0000000000000001"`)))
	if j.State != "complete" || countRows(t, s, "SELECT count(*) FROM m01_deep_revision WHERE kind='position'") != 2 {
		t.Fatal(j)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "copier", Source: Binance, SourceID: "id-0001", Endpoint: "copiers", Budget: 1})
	j = tick(t, s, Binance, func(_ context.Context, r deepHTTP) response {
		if !strings.HasSuffix(r.URL, "copy-traders") || !strings.Contains(string(r.Body), `"sort":"ALL_PNL"`) {
			t.Fatal(r)
		}
		return response{status: 200, raw: []byte(`{"code":"000000","success":true,"data":{"total":1,"list":[{"copyPortfolioId":"copier","marginBalance":0,"marginBalanceAsset":"USDT","totalPnl":null,"totalPnlAsset":"USDT"}]}}`)}
	})
	if j.State != "complete" || j.RowCount != 1 {
		t.Fatal(j)
	}
	for _, id := range []string{"pos-one", "pos-two", "copier"} {
		if a, err := s.AuditDeep(ctx, id); err != nil || a.VerifiedObservations != 1 {
			t.Fatal(id, a, err)
		}
	}
}

func orderFixture(end int64, n, total int, cursor bool) string {
	rows := make([]map[string]any, 0, n)
	for i := 0; i < n; i++ {
		ts := end - int64(i)
		rows = append(rows, map[string]any{"symbol": "BTCUSDT", "side": "BUY", "positionSide": "LONG", "orderTime": ts - 1, "orderUpdateTime": ts, "executedQty": "0.00000000123456789", "totalPnl": nil})
	}
	v := map[string]any{"total": total, "list": rows}
	if cursor {
		v["indexValue"] = fmt.Sprint(end - int64(n-1))
	}
	raw, _ := json.Marshal(map[string]any{"success": true, "code": "000000", "data": v})
	return string(raw)
}
func TestDeepOrderCursorWatermarkAndGapRepair(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	spec := DeepSpec{ID: "orders", Source: Binance, SourceID: "id-0001", Endpoint: "orders", Budget: 3}
	j := queue(t, s, spec)
	end := *j.WindowEndMS - 100
	j = tick(t, s, Binance, fixtureHTTP(orderFixture(end, 50, 51, true)))
	if j.State != "pending" || j.RowCount != 50 || j.Cursor != fmt.Sprint(end-49) || j.Used != 1 {
		t.Fatal(j)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_deep_watermark") != 0 {
		t.Fatal("premature watermark")
	}
	advance(t, c, 8*time.Second)
	// Reopen proves cursor, lease ownership and consumed pages persist.
	reopened, err := Open(ctx, s.path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	j = tick(t, reopened, Binance, func(_ context.Context, r deepHTTP) response {
		if !strings.Contains(string(r.Body), fmt.Sprintf(`"indexValue":"%d"`, end-49)) {
			t.Fatal(r)
		}
		return response{status: 200, raw: []byte(orderFixture(end-50, 1, 51, false))}
	})
	if j.State != "complete" || j.Used != 2 || j.RowCount != 51 {
		t.Fatal(j)
	}
	a, err := s.AuditDeep(ctx, spec.ID)
	if err != nil || a.SuccessfulPages != 2 || a.VerifiedObservations != 51 || a.CoverageThroughMS == nil || *a.CoverageThroughMS != *j.WindowEndMS {
		t.Fatal(a, err)
	}
	through := *j.WindowEndMS
	advance(t, c, 8*time.Second)
	spec.ID = "orders-gap"
	spec.Budget = 1
	next := queue(t, s, spec)
	if *next.WindowStartMS != through-overlapWindow.Milliseconds() {
		t.Fatal(next)
	}
	j = tick(t, s, Binance, fixtureHTTP(orderFixture(*next.WindowEndMS-100, 50, 100, true)))
	if j.State != "partial" || j.Reason != "page_budget_exhausted" {
		t.Fatal(j)
	}
	a, err = s.AuditDeep(ctx, j.ID)
	if err != nil || a.GapReason == nil || *a.CoverageThroughMS != through {
		t.Fatal(a, err)
	}
	advance(t, c, 8*time.Second)
	repair, err := s.RepairOrderGap(ctx, j.ID, 2)
	if err != nil || repair.Mode != "backfill" || repair.Priority != 3 || *repair.WindowEndMS >= *j.WindowEndMS {
		t.Fatal(repair, err)
	}
	rj := tick(t, s, Binance, fixtureHTTP(orderFixture(*repair.WindowEndMS-100, 1, 1, false)))
	if rj.State != "complete" {
		t.Fatal(rj)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_deep_gap WHERE job_id=? AND resolved_by IS NOT NULL", j.ID) != 0 {
		t.Fatal("partial child falsely closed parent")
	}
	// Explicit successful full original repair resolves the original gap.
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "full-repair", Source: Binance, SourceID: "id-0001", Endpoint: "orders", Mode: "backfill", StartMS: j.WindowStartMS, EndMS: j.WindowEndMS, Budget: 2})
	rj = tick(t, s, Binance, fixtureHTTP(orderFixture(*j.WindowEndMS-100, 1, 1, false)))
	if rj.State != "complete" || countRows(t, s, "SELECT count(*) FROM m01_deep_gap WHERE job_id=? AND resolved_by='full-repair'", j.ID) != 1 {
		t.Fatal(rj)
	}
}

func TestDeepActualGateAllEntryPathsAndPriority(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	for _, ep := range []string{"detail", "funds", "orders", "positions", "copiers"} {
		for _, id := range []string{"id-0101", "id-0150", "absent"} {
			if _, err := s.EnqueueDeep(ctx, DeepSpec{ID: "denied-" + ep + id, Source: Binance, SourceID: id, Endpoint: ep, Budget: 1}); !errors.Is(err, ErrBlocked) {
				t.Fatal(ep, id, err)
			}
		}
	}
	if _, err := s.EnqueueDeep(ctx, DeepSpec{ID: "radar-unobserved", Source: Radar, SourceID: "2", Endpoint: "detail", Budget: 1}); !errors.Is(err, ErrBlocked) {
		t.Fatal(err)
	}
	before := countRows(t, s, "SELECT count(*) FROM m01_request")
	queue(t, s, DeepSpec{ID: "archive-race", Source: Binance, SourceID: "id-0001", Endpoint: "detail", Budget: 1})
	l, _, err := s.claimDeep(ctx, Binance)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE m01_member SET activity='archived' WHERE source=? AND source_id='id-0001'", Binance)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.reserveDeep(ctx, l); !errors.Is(err, ErrBlocked) {
		t.Fatal(err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_request") != before {
		t.Fatal("revocation charged or sent")
	}
	if err := s.releaseDeep(ctx, l, "denied", c.Now().UnixMilli()+60000); err != nil {
		t.Fatal(err)
	}
	queue(t, s, DeepSpec{ID: "rank-priority", Source: Binance, SourceID: "id-0002", Endpoint: "detail", Budget: 1})
	if _, _, err := s.acquire(ctx, "manual-priority"); err != nil {
		t.Fatal(err)
	}
	called := 0
	if x, err := s.deepOnce(ctx, Binance, func(context.Context, deepHTTP) response { called++; return response{} }); err != nil || x.Job != nil || called != 0 {
		t.Fatal(x, err, called)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_request") != before {
		t.Fatal("rank preemption charged deep request")
	}
}

func TestRadarIndependentDiscoveryLimitsAndLifecycle(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	list := `{"traders":[{"id":2,"name":"A","equity":"100.0000000001","positions":[{"symbol":"BTCUSDT","side":"LONG","quantity":null}]},{"id":3,"name":"B","positions":[]}],"serverTime":"2026-12-16T10:00:00Z"}`
	queue(t, s, DeepSpec{ID: "binance-first", Source: Binance, SourceID: "id-0001", Endpoint: "detail", Budget: 1})
	_ = tick(t, s, Binance, fixtureHTTP(`{"code":"000000","success":true,"data":{"leadPortfolioId":"id-0001"}}`))
	queue(t, s, DeepSpec{ID: "radar-list", Source: Radar, Endpoint: "traders", Budget: 1})
	// No wait: Binance's immediately preceding debit does not consume the
	// independent radar source interval or endpoint ceiling.
	j := tick(t, s, Radar, func(_ context.Context, r deepHTTP) response {
		if r.URL != radarBase+"/traders" {
			t.Fatal(r)
		}
		return response{status: 200, raw: []byte(list)}
	})
	if j.State != "complete" || j.RowCount != 3 {
		t.Fatal(j)
	}
	a, err := s.Authorization(ctx, Radar, "2", "trader_detail")
	if err != nil || !a.Allowed || !a.Historical {
		t.Fatal(a, err)
	}
	status, err := s.DeepStatus(ctx, Radar)
	if err != nil || !status.HandoffReady || status.AuthorizedRadar != 2 || status.RequestsLastHour != 2 {
		t.Fatal(status, err)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "radar-events", Source: Radar, Endpoint: "events", Budget: 1})
	j = tick(t, s, Radar, fixtureHTTP(`[{"id":"event","traderId":4,"symbol":"ETHUSDT","sourceTime":"2026-12-16T09:00:00Z","quantity":null}]`))
	if j.State != "partial" || j.RowCount != 1 {
		t.Fatal(j)
	}
	a, err = s.Authorization(ctx, Radar, "4", "detail")
	if err != nil || !a.Historical || a.Allowed {
		t.Fatal(a, err)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "radar-detail", Source: Radar, SourceID: "2", Endpoint: "funds", Budget: 1})
	j = tick(t, s, Radar, func(_ context.Context, r deepHTTP) response {
		if r.URL != radarBase+"/traders/2" {
			t.Fatal(r)
		}
		return response{status: 200, raw: []byte(`{"id":2,"name":"A","positions":[],"events":[],"history":{"rows":[],"limited":true}}`)}
	})
	if j.State != "partial" || j.Reason != "radar_history_limited" {
		t.Fatal(j)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "radar-history", Source: Radar, Endpoint: "history", Budget: 1})
	j = tick(t, s, Radar, fixtureHTTP(`{"rows":[{"id":3,"traderId":4,"realizedPnl":0,"estimatedPnl":null}],"limited":false}`))
	if j.State != "partial" || j.RowCount != 1 {
		t.Fatal(j)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "radar-empty", Source: Radar, Endpoint: "traders", Budget: 1})
	j = tick(t, s, Radar, fixtureHTTP(`{"traders":[]}`))
	if j.State != "complete" {
		t.Fatal(j)
	}
	a, err = s.Authorization(ctx, Radar, "2", "detail")
	if err != nil || !a.Historical || a.Allowed {
		t.Fatal(a, err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_radar_event WHERE kind='list_not_observed'") != 2 {
		t.Fatal("absence evidence")
	}
	for _, id := range []string{"radar-list", "radar-events", "radar-detail", "radar-history", "radar-empty"} {
		if _, err := s.AuditDeep(ctx, id); err != nil {
			t.Fatal(id, err)
		}
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "radar-return", Source: Radar, Endpoint: "traders", Budget: 1})
	j = tick(t, s, Radar, fixtureHTTP(list))
	if j.State != "complete" {
		t.Fatal(j)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_radar_event WHERE kind='list_return_observed'") != 2 {
		t.Fatal("return evidence")
	}
	advance(t, c, 31*time.Minute)
	a, err = s.Authorization(ctx, Radar, "2", "detail")
	if err != nil || !a.Historical || a.Allowed {
		t.Fatal(a, err)
	}
}

func TestDeepRecoveryNoRefundAndSourceIsolation(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	queue(t, s, DeepSpec{ID: "uncertain-radar", Source: Radar, Endpoint: "traders", Budget: 1})
	l, j, err := s.claimDeep(ctx, Radar)
	if err != nil || j.ID == "" {
		t.Fatal(j, err)
	}
	r, err := s.reserveDeep(ctx, l)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.confirmDeep(ctx, l, r); err != nil {
		t.Fatal(err)
	}
	advance(t, c, leaseTTL+time.Millisecond)
	n, err := s.RecoverDeep(ctx)
	if err != nil || n != 1 {
		t.Fatal(n, err)
	}
	j, err = s.DeepJob(ctx, j.ID)
	if err != nil || j.Used != 1 || j.State != "failed" {
		t.Fatal(j, err)
	}
	rs, err := s.DeepStatus(ctx, Radar)
	if err != nil || !rs.GuardBlocked || rs.RequestsLastHour != 2 {
		t.Fatal(rs, err)
	}
	bs, err := s.DeepStatus(ctx, Binance)
	if err != nil || bs.GuardBlocked {
		t.Fatal(bs, err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_request WHERE id=? AND outcome='unknown'", r.id) != 1 {
		t.Fatal("unknown debit lost")
	}
	if _, err := s.commitDeep(ctx, l, r, response{status: 200, raw: []byte(`{"traders":[]}`)}); err != nil {
		t.Fatal(err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_deep_page WHERE job_id=?", j.ID) != 0 {
		t.Fatal("late response advanced page")
	}
}

func TestDeepQueuePlanAndGuardFailure(t *testing.T) {
	ctx := context.Background()
	s, c, root := setupDeep(t)
	plan, err := s.PlanDeep(ctx, Binance, 5, 3)
	if err != nil || len(plan.Created) != 5 || plan.Eligible != 400 {
		t.Fatal(plan, err)
	}
	again, err := s.PlanDeep(ctx, Binance, 5, 3)
	if err != nil || len(again.Created) != 5 || again.SkippedActive != 5 {
		t.Fatal(again, err)
	}
	before := countRows(t, s, "SELECT count(*) FROM m01_request")
	if err := s.DeepControl(ctx, plan.Created[0].ID, "pause"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeepControl(ctx, plan.Created[0].ID, "resume"); err != nil {
		t.Fatal(err)
	}
	// A tampered exclusion marker stops every actual deep endpoint before debit.
	if err := os.WriteFile(filepath.Join(lockPath(root), "gotrade-v2-seal"), []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	calls := 0
	_, err = s.deepOnce(ctx, Binance, func(context.Context, deepHTTP) response { calls++; return response{} })
	if err == nil || calls != 0 || countRows(t, s, "SELECT count(*) FROM m01_request") != before {
		t.Fatal(err, calls)
	}
	// 911Quant guard still independently usable.
	queue(t, s, DeepSpec{ID: "radar-429", Source: Radar, Endpoint: "traders", Budget: 1})
	r, err := s.deepOnce(ctx, Radar, func(context.Context, deepHTTP) response {
		return response{status: 429, retry: "7200", raw: []byte("limited")}
	})
	if err == nil || r.Job == nil || r.Job.State != "failed" {
		t.Fatal(r, err)
	}
	rs, err := s.DeepStatus(ctx, Radar)
	if err != nil || rs.BlockUntilMS == nil || *rs.BlockUntilMS < c.Now().UnixMilli()+2*hourMS {
		t.Fatal(rs, err)
	}
}

func TestDeepStrictMalformedAndBoundary(t *testing.T) {
	start, end := int64(10), int64(1000)
	j := DeepJob{Source: Binance, SourceID: "a", Endpoint: "orders", Page: 1, WindowStartMS: &start, WindowEndMS: &end}
	for _, raw := range []string{
		`{"code":"000000","success":true,"data":{"total":null,"list":[]}}`,
		`{"code":"000000","success":true,"data":{"total":1,"list":null}}`,
		`{"code":"000000","success":true,"data":{"total":1,"list":[{"symbol":"BTC","side":"BUY","orderTime":30,"orderUpdateTime":40,"executedQty":null}],"indexValue":"39"}}`,
		`{"code":"000000","success":true,"data":{"total":1,"list":[{"symbol":"BTC","side":"BUY","orderTime":30,"orderUpdateTime":40,"extra":{"x":1,"x":2}}]}}`,
	} {
		if _, err := parseDeep(j, []byte(raw)); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	for _, raw := range []string{`{"id":3,"name":"a","positions":[],"events":[],"history":{"rows":[]}}`, `{"id":2,"name":"a","positions":[],"events":[{"id":1,"traderId":3}],"history":{"rows":[]}}`} {
		if _, err := parseDeep(DeepJob{Source: Radar, SourceID: "2", Endpoint: "trader_detail", Page: 1}, []byte(raw)); err == nil {
			t.Fatal("identity mismatch accepted")
		}
	}
}

func TestDeepMissingGuardAndRealEndpointBudget(t *testing.T) {
	ctx := context.Background()
	s, c, root := runtimeFixture(t)
	// A global radar discovery is allowed to queue, but actual send requires
	// the independent old exclusion and source history.
	queue(t, s, DeepSpec{ID: "no-guard", Source: Radar, Endpoint: "traders", Budget: 1})
	calls := 0
	_, err := s.deepOnce(ctx, Radar, func(context.Context, deepHTTP) response { calls++; return response{} })
	if err == nil || calls != 0 || countRows(t, s, "SELECT count(*) FROM m01_request") != 0 {
		t.Fatal(err, calls)
	}
	if _, err := InspectSourceGuard(root, Radar, c.Now().UnixMilli()); err == nil {
		t.Fatal("absent state accepted")
	}
	if err := s.TakeoverSource(ctx, root, Radar, true); err == nil {
		t.Fatal("absent radar state accepted")
	}
	if _, err := os.Stat(sourceLockPath(root, Radar)); !os.IsNotExist(err) {
		t.Fatal("absent state created lock", err)
	}
	if err := os.WriteFile(configPath(root), []byte(strings.ReplaceAll(completeGuardConfig, `"detail":60`, `"detail":1`)), 0600); err != nil {
		t.Fatal(err)
	}
	transfer(t, s, root)
	calls = 0
	if _, err := s.runRanking(ctx, "rank", fakeSender(t, &calls, nil), fakeWait(c), nil); err != nil {
		t.Fatal(err)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "limited-detail", Source: Binance, SourceID: "id-0001", Endpoint: "funds", Budget: 1})
	before := countRows(t, s, "SELECT count(*) FROM m01_request")
	calls = 0
	out, err := s.deepOnce(ctx, Binance, func(context.Context, deepHTTP) response { calls++; return response{} })
	if err != nil || out.Reason != "endpoint_hourly_limit" || calls != 0 || countRows(t, s, "SELECT count(*) FROM m01_request") != before {
		t.Fatal(out, err, calls)
	}
	advance(t, c, time.Hour)
	j := tick(t, s, Binance, fixtureHTTP(`{"code":"000000","success":true,"data":{"leadPortfolioId":"id-0001"}}`))
	if j.State != "complete" {
		t.Fatal(j)
	}
	advance(t, c, 8*time.Second)
	queue(t, s, DeepSpec{ID: "limited-other-detail", Source: Binance, SourceID: "id-0002", Endpoint: "detail", Budget: 1})
	out, err = s.deepOnce(ctx, Binance, func(context.Context, deepHTTP) response { calls++; return response{} })
	if err != nil || out.Reason != "endpoint_hourly_limit" || calls != 0 {
		t.Fatal(out, err, calls)
	}
}

func TestDeepFenceAndAutomaticGapPlan(t *testing.T) {
	ctx := context.Background()
	s, c, _ := setupDeep(t)
	queue(t, s, DeepSpec{ID: "fence", Source: Binance, SourceID: "id-0001", Endpoint: "detail", Budget: 1})
	l, j, err := s.claimDeep(ctx, Binance)
	if err != nil || j.ID == "" {
		t.Fatal(err, j)
	}
	r, err := s.reserveDeep(ctx, l)
	if err != nil {
		t.Fatal(err)
	}
	other, err := Open(ctx, s.path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if l2, j2, err := other.claimDeep(ctx, Binance); err != nil || l2.job != "" || j2.ID != "" {
		t.Fatal(l2, j2, err)
	}
	if err := other.DeepControl(ctx, j.ID, "pause"); err != nil {
		t.Fatal(err)
	}
	if err := s.confirmDeep(ctx, l, r); !errors.Is(err, ErrBlocked) {
		t.Fatal("pause failed to fence", err)
	}
	if _, err := s.commitDeep(ctx, l, r, response{reason: "pre_send_fence_rejected"}); err != nil {
		t.Fatal(err)
	}
	if countRows(t, s, "SELECT count(*) FROM m01_request WHERE id=? AND outcome='failed'", r.id) != 1 {
		t.Fatal("debit not settled")
	}
	advance(t, c, 8*time.Second)
	// Limit eligible population so the scheduler can allocate its P3 slot.
	if err := s.db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE m01_member SET activity='archived' WHERE source=? AND source_id<>'id-0001'", Binance)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	j = queue(t, s, DeepSpec{ID: "auto-gap", Source: Binance, SourceID: "id-0001", Endpoint: "orders", Budget: 1})
	j = tick(t, s, Binance, fixtureHTTP(orderFixture(*j.WindowEndMS-100, 50, 100, true)))
	if j.State != "partial" {
		t.Fatal(j)
	}
	advance(t, c, time.Hour+time.Second)
	plan, err := s.PlanDeep(ctx, Binance, 10, 2)
	if err != nil || plan.RepairCreated != 1 {
		t.Fatal(plan, err)
	}
	repairCount := 0
	for _, job := range plan.Created {
		if job.Mode == "backfill" {
			repairCount++
			if job.Priority != 3 {
				t.Fatal(job)
			}
		}
	}
	if repairCount != 1 {
		t.Fatal(plan)
	}
}

func TestDeepAuditDetectsTamperedIndex(t *testing.T) {
	ctx := context.Background()
	s, _, _ := setupDeep(t)
	queue(t, s, DeepSpec{ID: "audit", Source: Binance, SourceID: "id-0001", Endpoint: "detail", Budget: 1})
	tick(t, s, Binance, fixtureHTTP(`{"code":"000000","success":true,"data":{"leadPortfolioId":"id-0001","marginBalance":"0"}}`))
	if _, err := s.AuditDeep(ctx, "audit"); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE m01_deep_revision SET first_path='/not-original' WHERE kind='detail'")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AuditDeep(ctx, "audit"); err == nil {
		t.Fatal("tampered first evidence pointer accepted")
	}
}
