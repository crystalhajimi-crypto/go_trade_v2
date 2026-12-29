package m08

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

const token = "test-token-12345678901234567890"

type fakeRunner struct {
	mu      sync.Mutex
	calls   int
	version string
	fail    bool
	started chan struct{}
	release chan struct{}
}

func (f *fakeRunner) Run(ctx context.Context, a ...string) ([]byte, error) {
	f.mu.Lock()
	f.calls++
	version, fail := f.version, f.fail
	f.mu.Unlock()
	if fail {
		return nil, fmt.Errorf("fixture failure")
	}
	switch a[0] {
	case "status":
		return []byte(`{"Identities":2,"RankingHealthy":true,"HandoffReady":true,"Jobs":[{"ID":"r1","State":"running","Used":1,"Budget":40}]}`), nil
	case "latest":
		return []byte(fmt.Sprintf(`{"Batch":%q,"Fresh":true,"PublishedMS":1790000000000,"Scope":"fixture","Items":[{"Rank":1,"SourceID":"private-1","PNL":"0","Raw":{"private":"secret"}},{"Rank":2,"SourceID":"private-2","PNL":"1.25"}]}`, version)), nil
	case "deep-status":
		return []byte(fmt.Sprintf(`{"Source":%q,"HandoffReady":true}`, a[1])), nil
	case "deep-jobs":
		return []byte(`[]`), nil
	case "events":
		if a[1] == "0" {
			return []byte(`[{"ID":1,"Source":"binance_copy","SourceID":"private-1","Kind":"return","AtMS":1790000000000}]`), nil
		}
		return []byte("[]"), nil
	case "worker":
		if f.started != nil {
			close(f.started)
			select {
			case <-f.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return []byte("{}"), nil
	case "pause", "ranking":
		return []byte("{}"), nil
	}
	return nil, fmt.Errorf("unexpected command")
}
func (f *fakeRunner) count() int { f.mu.Lock(); defer f.mu.Unlock(); return f.calls }
func openTest(t *testing.T) *Store {
	t.Helper()
	s, e := OpenStore(context.Background(), filepath.Join(t.TempDir(), "m08.db"))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.Close() })
	return s
}
func req(s *Server, method, path, body string, auth bool) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if auth {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	s.Handler().ServeHTTP(w, r)
	return w
}
func TestAPIAndCollectorIsolation(t *testing.T) {
	ctx := context.Background()
	st := openTest(t)
	f := &fakeRunner{version: "pub-1"}
	c := NewCollector(f, st, "runtime-fixture")
	if e := c.Refresh(ctx); e != nil {
		t.Fatal(e)
	}
	s := NewServer(ctx, st, c, token, "", false)
	calls := f.count()
	if w := req(s, "GET", "/api/v1/rankings", "", false); w.Code != 401 {
		t.Fatal(w.Code)
	}
	w := req(s, "GET", "/api/v1/rankings?limit=1", "", true)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"pnl":"0"`) || strings.Contains(w.Body.String(), "private-1") || strings.Contains(w.Body.String(), "secret") {
		t.Fatal(w.Body.String())
	}
	if x := req(s, "GET", "/api/v1/rankings?offset=1&publication=pub-1", "", true); x.Code != 200 {
		t.Fatal(x.Body.String())
	}
	if x := req(s, "GET", "/api/v1/top10", "", true); x.Code != 503 || !strings.Contains(x.Body.String(), `"decision_eligible":false`) {
		t.Fatal(x.Body.String())
	}
	if x := req(s, "POST", "/api/v1/commands", `{"id":"id1","action":"start_worker","target":"binance_copy"}`, true); x.Code != 403 {
		t.Fatal(x.Body.String())
	}
	if f.count() != calls {
		t.Fatal("HTTP read caused upstream work")
	}
	f.mu.Lock()
	f.version = "pub-2"
	f.mu.Unlock()
	if e := c.Refresh(ctx); e != nil {
		t.Fatal(e)
	}
	if x := req(s, "GET", "/api/v1/rankings?offset=1&publication=pub-1", "", true); x.Code != 409 {
		t.Fatal(x.Body.String())
	}
	f.mu.Lock()
	f.fail = true
	f.mu.Unlock()
	if e := c.Refresh(ctx); e == nil {
		t.Fatal("expected failure")
	}
	if x := req(s, "GET", "/api/v1/rankings", "", true); x.Code != 200 || !strings.Contains(x.Body.String(), `"status":"stale"`) {
		t.Fatal(x.Body.String())
	}
	v, e := st.Events(ctx, 0, 100)
	if e != nil || len(v) != 1 || strings.Contains(string(v[0].Payload), "private-1") {
		t.Fatalf("%+v %v", v, e)
	}
	if x := req(s, "GET", "/api/v1/notifications?after=99", "", true); x.Code != 409 {
		t.Fatal(x.Body.String())
	}
}
func TestDurableSignalsAndRestart(t *testing.T) {
	ctx := context.Background()
	p := filepath.Join(t.TempDir(), "m08.db")
	st, e := OpenStore(ctx, p)
	if e != nil {
		t.Fatal(e)
	}
	now := time.Now().UTC()
	sig := TradeSignal{ID: "signal-1", Instrument: "TESTUSDT", Action: "open_long", EventAt: now.Add(-time.Minute), AvailableAt: now, ObservedAt: now, EvidenceIDs: []string{"fixture-evidence"}, ExpiresAt: now.Add(time.Minute), Version: "fixture", Live: true}
	if st.PublishTrade(ctx, sig, now) == nil {
		t.Fatal("unapproved signal accepted")
	}
	sig.DecisionEligible = true
	if e = st.PublishTrade(ctx, sig, now); e != nil {
		t.Fatal(e)
	}
	if e = st.PublishTrade(ctx, sig, now); e != nil {
		t.Fatal(e)
	}
	sig.Action = "close_long"
	if st.PublishTrade(ctx, sig, now) == nil {
		t.Fatal("conflicting event accepted")
	}
	_, _, e = st.Claim(ctx, "cmd", "start_worker", "binance_copy")
	if e != nil {
		t.Fatal(e)
	}
	if e = st.MarkRead(ctx, 1); e != nil {
		t.Fatal(e)
	}
	st.Close()
	st, e = OpenStore(ctx, p)
	if e != nil {
		t.Fatal(e)
	}
	defer st.Close()
	events, e := st.Events(ctx, 0, 100)
	if e != nil || len(events) != 1 || events[0].ReadAt == nil {
		t.Fatalf("%+v %v", events, e)
	}
	c, e := st.Command(ctx, "cmd")
	if e != nil || c.State != "interrupted" {
		t.Fatalf("%+v %v", c, e)
	}
}
func TestWorkerIndependentAndSSEReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st := openTest(t)
	f := &fakeRunner{version: "p", started: make(chan struct{}), release: make(chan struct{})}
	c := NewCollector(f, st, "rt")
	if e := c.Refresh(ctx); e != nil {
		t.Fatal(e)
	}
	s := NewServer(ctx, st, c, token, "", true)
	body := `{"id":"id1","action":"start_worker","target":"binance_copy"}`
	if w := req(s, "POST", "/api/v1/commands", body, true); w.Code != 202 {
		t.Fatal(w.Body.String())
	}
	select {
	case <-f.started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker not started")
	}
	if w := req(s, "POST", "/api/v1/commands", body, true); w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	close(f.release)
	s.Wait()
	v, e := st.Command(ctx, "id1")
	if e != nil || v.State != "succeeded" {
		t.Fatalf("%+v %v", v, e)
	}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	r, e := http.NewRequestWithContext(ctx, "GET", srv.URL+"/api/v1/events?after=1", nil)
	if e != nil {
		t.Fatal(e)
	}
	r.Header.Set("Authorization", "Bearer "+token)
	resp, e := srv.Client().Do(r)
	if e != nil {
		t.Fatal(e)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.StatusCode)
	}
	scan := bufio.NewScanner(resp.Body)
	found := false
	for scan.Scan() {
		line := scan.Text()
		if strings.HasPrefix(line, "data: ") {
			var ev Event
			if e = json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); e != nil {
				t.Fatal(e)
			}
			if ev.Seq != 2 || ev.Kind != "command_state" {
				t.Fatal(ev)
			}
			found = true
			break
		}
	}
	if !found {
		t.Fatal("missing replay")
	}
	cancel()
}
func TestRejectNonM08DB(t *testing.T) {
	p := filepath.Join(t.TempDir(), "not-m08.db")
	db, e := storage.Create(context.Background(), p)
	if e != nil {
		t.Fatal(e)
	}
	db.Close()
	if s, e := OpenStore(context.Background(), p); e == nil {
		s.Close()
		t.Fatal("accepted foreign database")
	}
}
