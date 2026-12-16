package collector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/legacy"
)

func testClock(t *testing.T) *domain.ManualClock {
	t.Helper()
	c, err := domain.NewManualClock(time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func testSeeds(c domain.Clock) legacy.RuntimeSeeds {
	at := c.Now().Add(-24 * time.Hour).Format(time.RFC3339Nano)
	makeItem := func(source, id, state string) legacy.RuntimeSeed {
		p := legacy.HistoricalProof{Source: source, SourceID: id, State: state}
		if state == "historical_verified" {
			p.RawSHA256 = strings.Repeat("a", 64)
			p.ObservedAt = &at
		}
		return legacy.RuntimeSeed{StableID: stableID(source, id), Proof: p}
	}
	return legacy.RuntimeSeeds{
		SHA256: strings.Repeat("b", 64), ImportID: "synthetic", Lineage: "test",
		Items: []legacy.RuntimeSeed{
			makeItem(Binance, "id-0001", "historical_verified"),
			makeItem(Binance, "id-0150", "pending_review"),
			makeItem(Radar, "id-0001", "historical_verified"),
		},
	}
}

func runtimeFixture(t *testing.T) (*Store, *domain.ManualClock, string) {
	t.Helper()
	ctx := context.Background()
	clock := testClock(t)
	root := t.TempDir()
	s, err := create(ctx, filepath.Join(root, "runtime.db"), testSeeds(clock), clock, DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	oldRoot := filepath.Join(root, "old")
	if err := os.MkdirAll(filepath.Join(oldRoot, "data"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(oldRoot, "configs"), 0700); err != nil {
		t.Fatal(err)
	}
	cfg := []byte(`{"binance":{"interval_seconds":8,"hourly_limit":500},"911quant":{"interval_seconds":8,"hourly_limit":500},"endpoint_hourly_limits":{"binance":{"ranking":80}}}`)
	raw := []byte(fmt.Sprintf(`{"requests_ms":[%d],"block_until_ms":0,"block_reason":"","failures":0}`, clock.Now().UnixMilli()-10000))
	if err := os.WriteFile(configPath(oldRoot), cfg, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath(oldRoot), raw, 0600); err != nil {
		t.Fatal(err)
	}
	return s, clock, oldRoot
}

func transfer(t *testing.T, s *Store, root string) {
	t.Helper()
	before, err := os.ReadFile(statePath(root))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Takeover(context.Background(), root, true); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(statePath(root))
	if err != nil || string(before) != string(after) {
		t.Fatal("old state changed", err)
	}
}

func fixtureResponse(page, total int, duplicate bool) []byte {
	var list []map[string]any
	for i := 0; i < min(PageSize, total-(page-1)*PageSize); i++ {
		rank := (page-1)*PageSize + i + 1
		id := fmt.Sprintf("id-%04d", rank)
		if duplicate && page == 2 && i == 0 {
			id = "id-0001"
		}
		list = append(list, map[string]any{"leadPortfolioId": id, "nickname": id, "pnl": fmt.Sprintf("%d.125", total-rank), "roi": nil})
	}
	raw, _ := json.Marshal(map[string]any{"success": true, "code": "000000", "data": map[string]any{"list": list, "total": total}})
	return raw
}

func fakeSender(t *testing.T, calls *int, mutate func(int) response) sender {
	t.Helper()
	return func(_ context.Context, request []byte) response {
		*calls++
		var req requestDTO
		if err := json.Unmarshal(request, &req); err != nil {
			t.Fatal(err)
		}
		expected, _ := rankingRequest(req.PageNumber)
		if string(expected) != string(request) {
			t.Fatal("unexpected request scope")
		}
		if mutate != nil {
			return mutate(req.PageNumber)
		}
		return response{raw: fixtureResponse(req.PageNumber, 1020, false), status: http.StatusOK}
	}
}

func fakeWait(c *domain.ManualClock) func(context.Context, time.Duration) error {
	return func(_ context.Context, d time.Duration) error { return c.Advance(d) }
}

func TestFullRankingAtomicPublicationAndIdempotency(t *testing.T) {
	ctx := context.Background()
	s, clock, root := runtimeFixture(t)
	a, err := s.Authorization(ctx, Binance, "id-0001", "orders")
	if err != nil || !a.Historical || a.Allowed {
		t.Fatalf("seed must not authorize deep collection: %+v %v", a, err)
	}
	transfer(t, s, root)
	calls := 0
	j, err := s.runRanking(ctx, "batch-1", fakeSender(t, &calls, nil), fakeWait(clock), nil)
	if err != nil || j.State != "complete" || j.NextPage != Pages+1 || j.Used != Pages || calls != Pages {
		t.Fatalf("complete batch: %+v calls=%d err=%v", j, calls, err)
	}
	status, err := s.Status(ctx)
	if err != nil || status.Identities != Top+1 || status.Qualifications["historical_verified"] != Deep+1 ||
		status.Qualifications["pending_review"] != 1 || status.EffectiveActivities["core"] != Deep || !status.RankingHealthy {
		t.Fatalf("incorrect status: %+v %v", status, err)
	}
	pub, err := s.Latest(ctx, Top)
	if err != nil || len(pub.Items) != Top || pub.Items[Top-1].SourceID != "id-1000" || !pub.Fresh {
		t.Fatalf("latest: size=%d fresh=%v err=%v", len(pub.Items), pub.Fresh, err)
	}
	for _, item := range pub.Items {
		if item.Rank < 1 || item.Rank > Top || !strings.Contains(string(item.Raw), `"roi":null`) {
			t.Fatal("ranking evidence lost or wrong range")
		}
	}
	for _, id := range []string{"id-0001", "id-0100"} {
		a, err := s.Authorization(ctx, Binance, id, "orders")
		if err != nil || !a.Historical || !a.Allowed || a.Activity != "core" {
			t.Fatalf("core %s: %+v %v", id, a, err)
		}
	}
	for _, id := range []string{"id-0101", "id-0150", "missing"} {
		a, err := s.Authorization(ctx, Binance, id, "orders")
		if err != nil || a.Allowed {
			t.Fatalf("ordinary/pending %s authorized: %+v %v", id, a, err)
		}
	}
	radar, err := s.Authorization(ctx, Radar, "id-0001", "orders")
	if err != nil || !radar.Historical || radar.Allowed {
		t.Fatalf("cross-source activity leak: %+v %v", radar, err)
	}
	events, err := s.EventsAfter(ctx, 0, 1000)
	if err != nil || len(events) != Deep-1 {
		t.Fatalf("qualification events: %d %v", len(events), err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, s.path, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	j, err = reopened.runRanking(ctx, "batch-1", fakeSender(t, &calls, nil), fakeWait(clock), nil)
	if err != nil || j.State != "complete" || calls != Pages {
		t.Fatalf("idempotent replay transmitted a request: %+v %d %v", j, calls, err)
	}
	after, err := reopened.EventsAfter(ctx, events[len(events)-1].ID, 100)
	if err != nil || len(after) != 0 {
		t.Fatal("duplicate events", after, err)
	}
	// A later invalid batch cannot replace the pointer or authorize activity.
	_, err = reopened.runRanking(ctx, "bad-batch", fakeSender(t, &calls, func(page int) response {
		return response{raw: fixtureResponse(page, 1020, true), status: 200}
	}), fakeWait(clock), nil)
	if err == nil {
		t.Fatal("duplicate page batch unexpectedly published")
	}
	pub, err = reopened.Latest(ctx, 10)
	if err != nil || pub.Batch == nil || *pub.Batch != "batch-1" || pub.Fresh {
		t.Fatalf("invalid batch changed publication: %+v %v", pub, err)
	}
	a, err = reopened.Authorization(ctx, Binance, "id-0001", "orders")
	if err != nil || !a.Historical || a.Allowed {
		t.Fatalf("gap must deny deep activity: %+v %v", a, err)
	}
}

func TestNoHandoffNoHTTPAndUnknownLockRefused(t *testing.T) {
	ctx := context.Background()
	s, clock, root := runtimeFixture(t)
	calls := 0
	_, err := s.runRanking(ctx, "blocked", fakeSender(t, &calls, nil), fakeWait(clock), nil)
	if !errors.Is(err, ErrBlocked) || calls != 0 {
		t.Fatalf("untransferred source sent requests: %d %v", calls, err)
	}
	if err := os.Mkdir(lockPath(root), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lockPath(root), "write-pending"), []byte("unknown"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.Takeover(ctx, root, true); !errors.Is(err, ErrBlocked) {
		t.Fatal("unknown lock accepted", err)
	}
	if _, err := os.Stat(filepath.Join(lockPath(root), "write-pending")); err != nil {
		t.Fatal("unknown lock removed", err)
	}
}

func TestPauseResumeAndCrossHandleLease(t *testing.T) {
	ctx := context.Background()
	s, c, root := runtimeFixture(t)
	transfer(t, s, root)
	second, err := Open(ctx, s.path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	calls := 0
	j, err := s.runRanking(ctx, "paused", fakeSender(t, &calls, nil), fakeWait(c), func(j Job, stage string) {
		if stage == "response_committed" && j.NextPage == 2 {
			if _, _, err := second.acquire(ctx, "other"); !errors.Is(err, ErrConflict) {
				t.Fatal("second acquisition not fenced", err)
			}
			if err := second.Pause(ctx, j.ID); err != nil {
				t.Fatal(err)
			}
		}
	})
	if err != nil || j.State != "paused" || j.NextPage != 2 || j.Used != 1 || calls != 1 {
		t.Fatalf("page pause: %+v %d %v", j, calls, err)
	}
	if err := second.Resume(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	j, err = second.runRanking(ctx, "paused", fakeSender(t, &calls, nil), fakeWait(c), nil)
	if err != nil || j.State != "complete" || calls != Pages || j.Used != Pages {
		t.Fatalf("resume duplicated a page or debit: %+v %d %v", j, calls, err)
	}
}

func TestExpiredInflightRetainsDebitAndBlocks(t *testing.T) {
	ctx := context.Background()
	s, c, root := runtimeFixture(t)
	transfer(t, s, root)
	l, _, err := s.acquire(ctx, "crash")
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.reserveRanking(ctx, l)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.confirmSend(ctx, l, r); err != nil {
		t.Fatal(err)
	}
	if err := c.Advance(leaseTTL); err != nil {
		t.Fatal(err)
	}
	n, err := s.Recover(ctx)
	if err != nil || n != 1 {
		t.Fatal("recovery", n, err)
	}
	j, err := s.Job(ctx, "crash")
	if err != nil || j.State != "failed" || j.Used != 1 {
		t.Fatal("crash debit lost", j, err)
	}
	var outcome string
	if err := s.db.Query(ctx, func(q *sql.Conn) error {
		return q.QueryRowContext(ctx, "SELECT outcome FROM m01_request WHERE id=?", r.id).Scan(&outcome)
	}); err != nil || outcome != "unknown" {
		t.Fatal("unknown attempt not retained", outcome, err)
	}
	calls := 0
	_, err = s.runRanking(ctx, "retry", fakeSender(t, &calls, nil), fakeWait(c), nil)
	var wait *WaitError
	if !errors.As(err, &wait) || calls != 0 || wait.Reason != "source_cooldown" {
		t.Fatal("unknown attempt could retry too soon", calls, err)
	}
}

func TestRetryAfterAndPersistentGuard(t *testing.T) {
	ctx := context.Background()
	s, c, root := runtimeFixture(t)
	transfer(t, s, root)
	calls := 0
	_, err := s.runRanking(ctx, "rate-limited", fakeSender(t, &calls, func(int) response {
		return response{raw: []byte("rate limited"), status: 429, retry: "7200", reason: "http_failure"}
	}), fakeWait(c), nil)
	if err == nil || calls != 1 {
		t.Fatal("expected one charged failure", err, calls)
	}
	view, err := s.Status(ctx)
	if err != nil || view.GuardBlockUntilMS == nil || *view.GuardBlockUntilMS != c.Now().UnixMilli()+7200000 || view.RequestsLastHour != 2 {
		t.Fatal("incorrect durable cooldown/usage", view, err)
	}
	reopened, err := Open(ctx, s.path, c)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	_, err = reopened.runRanking(ctx, "still-blocked", fakeSender(t, &calls, nil), fakeWait(c), nil)
	var deferred *WaitError
	if !errors.As(err, &deferred) || calls != 1 {
		t.Fatal("restart ignored Retry-After", err, calls)
	}
}

func TestGuardChangeAndSealConflictFailClosed(t *testing.T) {
	ctx := context.Background()
	s, c, root := runtimeFixture(t)
	transfer(t, s, root)
	l, _, err := s.acquire(ctx, "seal")
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.reserveRanking(ctx, l)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lockPath(root), "gotrade-v2-seal"), []byte("older-backup-seal"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.confirmSend(ctx, l, r); !errors.Is(err, ErrBlocked) {
		t.Fatal("stale backup seal accepted", err)
	}
	if err := os.WriteFile(filepath.Join(lockPath(root), "gotrade-v2-seal"), []byte(r.id), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath(root), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.confirmSend(ctx, l, r); !errors.Is(err, ErrBlocked) {
		t.Fatal("changed old state accepted", err)
	}
	if err := c.Advance(leaseTTL); err != nil {
		t.Fatal(err)
	}
}

func TestRollingBudgetAndLegacyEndpointBudget(t *testing.T) {
	ctx := context.Background()
	s, c, root := runtimeFixture(t)
	raw := []byte(`{"binance":{"interval_seconds":8,"hourly_limit":40},"endpoint_hourly_limits":{"binance":{"ranking":1}}}`)
	if err := os.WriteFile(configPath(root), raw, 0600); err != nil {
		t.Fatal(err)
	}
	transfer(t, s, root)
	calls := 0
	_, err := s.runRanking(ctx, "limited", fakeSender(t, &calls, nil), fakeWait(c), nil)
	var deferred *WaitError
	if !errors.As(err, &deferred) || deferred.Reason != "ranking_hourly_limit" || calls != 0 {
		t.Fatal("legacy request not conservatively charged to endpoint", err, calls)
	}
	if err := c.Advance(time.Hour - 10*time.Second); err != nil {
		t.Fatal(err)
	}
	// The previous debit is exactly at the excluded window boundary.
	l, _, err := s.acquire(ctx, "limited")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.reserveRanking(ctx, l); err != nil {
		t.Fatal("rolling-hour exact boundary", err)
	}
}

func TestTransitionBoundariesAndNoRenewFromContinuouslyInside(t *testing.T) {
	p := DefaultPolicy()
	core, inside := 3, 101
	m := Member{Source: Binance, ID: "x", Qualification: "historical_verified", Membership: "unknown", Activity: "unknown"}
	m, _ = transition(m, &inside, p.Observe100.Milliseconds(), p)
	if m.Activity != "unknown" {
		t.Fatal("seed alone opened observation", m)
	}
	m, _ = transition(m, &core, 0, p)
	m, _ = transition(m, &inside, 0, p)
	if m.Activity != "observe100" || m.Out100MS == nil || *m.Out100MS != 0 {
		t.Fatal("no exit100 observation", m)
	}
	m, _ = transition(m, &inside, p.Observe100.Milliseconds()-1, p)
	if m.Activity != "observe100" {
		t.Fatal("early expiration", m)
	}
	m, events := transition(m, &inside, 1, p)
	if m.Activity != "archived" || len(events) != 1 || events[0] != "archive" {
		t.Fatal("30 day boundary failed", m, events)
	}
	m, _ = transition(m, &inside, 0, p)
	if m.Activity != "archived" {
		t.Fatal("continuous inside renewed archived state")
	}
	m, _ = transition(m, nil, 0, p)
	m, events = transition(m, &inside, 0, p)
	if m.Activity != "observe100" || !m.BackfillPending || len(events) != 1 || events[0] != "return_top1000" {
		t.Fatal("confirmed return did not reset once", m, events)
	}
	m, _ = transition(m, nil, 0, p)
	m, _ = transition(m, nil, p.Observe1000.Milliseconds(), p)
	if m.Activity != "archived" {
		t.Fatal("14 day boundary failed", m)
	}
	m, _ = transition(m, &core, 0, p)
	if m.Activity != "core" || m.Out100MS != nil || m.Out1000MS != nil {
		t.Fatal("Top100 return did not reactivate", m)
	}
}

func TestPageFailClosedAndPrecision(t *testing.T) {
	for _, raw := range []string{
		`{"success":true,"code":"000000","data":{"total":999,"list":[]}}`,
		`{"success":true,"success":false,"code":"000000","data":{"total":1000,"list":[]}}`,
		`{"success":true,"code":"000000","data":{"list":[]}}`,
		`{"success":true,"code":"000000","data":{"total":1000,"list":[]}}`,
		`{"success":true,"code":"000000","data":{"total":1000,"list":null}}`,
	} {
		if _, err := parsePage([]byte(raw), 1); err == nil {
			t.Fatalf("accepted invalid page: %s", raw)
		}
	}
	d, err := parsePNL([]byte(`"1.234567890123456789E-5"`))
	if err != nil || d.String() != "0.00001234567890123456789" {
		t.Fatal("precision loss", d.String(), err)
	}
}

func TestScheduledRankingPersistsAcrossHandlesAndSkipsMissedPeriods(t *testing.T) {
	ctx := context.Background()
	s, clock, root := runtimeFixture(t)
	transfer(t, s, root)
	schedule, err := s.ConfigureSchedule(ctx, 24*time.Hour)
	if err != nil || schedule.ActiveJob != nil {
		t.Fatal(schedule, err)
	}
	first, err := s.claimScheduled(ctx)
	if err != nil || first.Job == nil || first.Reason != "pending" {
		t.Fatal(first, err)
	}
	second, err := Open(ctx, s.path, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	same, err := second.claimScheduled(ctx)
	if err != nil || same.Job == nil || same.Job.ID != first.Job.ID {
		t.Fatal("duplicate scheduled job", same, err)
	}
	if err := s.Pause(ctx, first.Job.ID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	run := func(id string) (Job, error) {
		return second.runRanking(ctx, id, fakeSender(t, &calls, nil), fakeWait(clock), nil)
	}
	paused, err := second.scheduledOnce(ctx, run)
	if err != nil || paused.Reason != "paused" || calls != 0 {
		t.Fatal(paused, calls, err)
	}
	if err := s.Resume(ctx, first.Job.ID); err != nil {
		t.Fatal(err)
	}
	done, err := second.scheduledOnce(ctx, run)
	if err != nil || done.Job == nil || done.Job.State != "complete" || calls != Pages || done.Schedule.ActiveJob != nil {
		t.Fatal(done, calls, err)
	}
	idle, err := s.scheduledOnce(ctx, run)
	if err != nil || idle.Reason != "not_due" || calls != Pages {
		t.Fatal(idle, calls, err)
	}
	if err := clock.Advance(5 * 24 * time.Hour); err != nil {
		t.Fatal(err)
	}
	next, err := s.claimScheduled(ctx)
	if err != nil || next.Job == nil || next.Job.ID == first.Job.ID {
		t.Fatal(next, err)
	}
	if err := s.Cancel(ctx, next.Job.ID); err != nil {
		t.Fatal(err)
	}
	final, err := s.scheduledOnce(ctx, run)
	if err != nil || final.Schedule.NextDueMS != clock.Now().Add(24*time.Hour).UnixMilli() || calls != Pages {
		t.Fatal(final, calls, err)
	}
}

// Vary only the reported population: page size, identity and PNL remain an
// independent set of invariants, rather than being derived from source total.
func changeRankingFixture(t *testing.T, page, total int, change func(map[string]any)) []byte {
	t.Helper()
	var envelope map[string]any
	if err := json.Unmarshal(fixtureResponse(page, 1020, false), &envelope); err != nil {
		t.Fatal(err)
	}
	data := envelope["data"].(map[string]any)
	data["total"] = total
	if change != nil {
		change(data)
	}
	raw, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestLivePopulationChangesDoNotInvalidateCompletePages(t *testing.T) {
	ctx := context.Background()
	s, clock, root := runtimeFixture(t)
	transfer(t, s, root)
	calls := 0
	// Reproduce the observed 9239 -> 9238 transition at page 10, and
	// exercise both directions of change without fabricating real data.
	send := fakeSender(t, &calls, func(page int) response {
		total := 9239
		if page >= 10 {
			total = 9238
		}
		if page >= 21 {
			total = 9240
		}
		return response{raw: changeRankingFixture(t, page, total, nil), status: http.StatusOK}
	})
	j, err := s.runRanking(ctx, "varying-total", send, fakeWait(clock), nil)
	if err != nil || j.State != "complete" || j.CommittedPages != Pages || j.IndexedRows != Top ||
		j.Used != Pages || calls != Pages || j.FirstTotal == nil || *j.FirstTotal != 9239 ||
		j.MinCommittedTotal == nil || *j.MinCommittedTotal != 9238 ||
		j.MaxCommittedTotal == nil || *j.MaxCommittedTotal != 9240 ||
		j.LastCommittedTotal == nil || *j.LastCommittedTotal != 9240 ||
		j.ChangedTotalPages != 25 {
		t.Fatalf("population changes: %+v calls=%d err=%v", j, calls, err)
	}
	status, err := s.Status(ctx)
	if err != nil || !status.RankingHealthy || status.EffectiveActivities["core"] != Deep ||
		status.LatestPublication == nil || *status.LatestPublication != j.ID {
		t.Fatalf("publication: %+v %v", status, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(ctx, s.path, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.runRanking(ctx, j.ID, send, fakeWait(clock), nil)
	if err != nil || got.State != "complete" || got.ChangedTotalPages != 25 || calls != Pages {
		t.Fatalf("idempotency after reopen: %+v calls=%d %v", got, calls, err)
	}
	pub, err := reopened.Latest(ctx, Top)
	if err != nil || !pub.Fresh || len(pub.Items) != Top {
		t.Fatalf("published row coverage: %d %v", len(pub.Items), err)
	}
}

func TestPopulationChangesNeverExcuseCoverageOrOrderingFailure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		page   int
		total  int
		change func(map[string]any)
		reason string
	}{
		{"below-top1000", 2, 999, nil, "invalid_ranking_response"},
		{"short-page", 2, 9238, func(d map[string]any) { d["list"] = d["list"].([]any)[:29] }, "invalid_ranking_response"},
		{"duplicate", 2, 9238, func(d map[string]any) { d["list"].([]any)[0].(map[string]any)["leadPortfolioId"] = "id-0001" }, "cross_page_identity_duplicate"},
		{"order-drift", 2, 9238, func(d map[string]any) { d["list"].([]any)[0].(map[string]any)["pnl"] = "99999.125" }, "cross_page_order_drift"},
		{"last-page-tail-duplicate", Pages, 9238, func(d map[string]any) { d["list"].([]any)[10].(map[string]any)["leadPortfolioId"] = "id-0001" }, "cross_page_identity_duplicate"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s, clock, root := runtimeFixture(t)
			transfer(t, s, root)
			calls := 0
			j, err := s.runRanking(ctx, "invalid-population", fakeSender(t, &calls, func(page int) response {
				if page == tc.page {
					return response{raw: changeRankingFixture(t, page, tc.total, tc.change), status: http.StatusOK}
				}
				return response{raw: changeRankingFixture(t, page, 9239, nil), status: http.StatusOK}
			}), fakeWait(clock), nil)
			if err == nil || j.State != "failed" || j.Reason != tc.reason || calls != tc.page || j.Used != calls ||
				j.CommittedPages != tc.page-1 || j.IndexedRows != (tc.page-1)*PageSize {
				t.Fatalf("failure evidence: %+v calls=%d err=%v", j, calls, err)
			}
			status, err := s.Status(ctx)
			if err != nil || status.LatestPublication != nil || status.RankingHealthy ||
				status.Qualifications["historical_verified"] != 2 || status.RequestsLastHour != calls+1 {
				t.Fatalf("bad page granted authorization or lost budget: %+v %v", status, err)
			}
		})
	}
}

func TestPopulationMetadataMustMatchOriginalPageAtPublication(t *testing.T) {
	ctx := context.Background()
	s, clock, root := runtimeFixture(t)
	transfer(t, s, root)
	calls := 0
	tampered := false
	j, err := s.runRanking(ctx, "tampered-total", fakeSender(t, &calls, nil), fakeWait(clock), func(j Job, stage string) {
		if stage != "response_committed" || j.NextPage != Pages || tampered {
			return
		}
		tampered = true
		if err := s.db.Write(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, "UPDATE m01_rank_page SET total=total+1 WHERE job_id=? AND page=10", j.ID)
			return err
		}); err != nil {
			t.Fatal(err)
		}
	})
	if err == nil || !tampered || j.State != "failed" || j.Reason != "batch_readback_failed" || calls != Pages {
		t.Fatalf("altered page metadata accepted: %+v calls=%d err=%v", j, calls, err)
	}
	status, err := s.Status(ctx)
	if err != nil || status.LatestPublication != nil || status.RankingHealthy {
		t.Fatalf("altered evidence published: %+v %v", status, err)
	}
}
