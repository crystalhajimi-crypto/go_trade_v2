package market

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

func aggFrame(sym string, id int64, at time.Time, maker bool, qty string) []byte {
	return frame(strings.ToLower(sym)+"@aggTrade", fmt.Sprintf(`{"e":"aggTrade","s":%q,"E":%d,"T":%d,"a":%d,"f":%d,"l":%d,"p":"100.01","q":%q,"m":%t,"st":1}`, sym, at.UnixMilli(), at.UnixMilli(), id, id*10, id*10+1, qty, maker))
}
func depthFrame(sym string, first, last, prev int64, at time.Time, bids, asks string) []byte {
	return frame(strings.ToLower(sym)+"@depth@100ms", fmt.Sprintf(`{"e":"depthUpdate","s":%q,"E":%d,"U":%d,"u":%d,"pu":%d,"b":%s,"a":%s}`, sym, at.UnixMilli(), first, last, prev, bids, asks))
}

const fixtureDepth = `{"lastUpdateId":100,"bids":[["99","2"],["98","4"]],"asks":[["101","3"],["102","5"]]}`

func setupL3(t *testing.T, d Dataset) (*Engine, *L3, *domain.ManualClock, domain.InstrumentKey, *L3Subscription, int) {
	t.Helper()
	e, c, k := testEngine(t)
	l, err := e.EnableL3(1)
	if err != nil {
		t.Fatal(err)
	}
	h, err := l.Subscribe(k, d)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	r := h.route
	l.routes[r].Connected = true
	l.routes[r].Generation = 1
	return e, l, c, k, h, r
}
func feedL3(t *testing.T, l *L3, r int, raw []byte) {
	t.Helper()
	if err := l.ingest(r, l.routes[r].epoch, l.routes[r].Generation, raw, l.engine.clock.Now()); err != nil {
		t.Fatal(err)
	}
}
func TestL3FlowExactSegmentStaleAndDuplicate(t *testing.T) {
	_, l, c, k, h, r := setupL3(t, AggregateFlow)
	a := aggFrame(k.Symbol, 7, c.Now(), false, "1.000000000000000001")
	feedL3(t, l, r, a)
	feedL3(t, l, r, a)
	_ = c.Advance(time.Second)
	feedL3(t, l, r, aggFrame(k.Symbol, 8, c.Now(), true, "0.3"))
	v := l.ReadFlow(k, c.Now())
	if v.Quality != domain.QualityKnown || v.CVD.String() != "0.700000000000000001" || !v.Partial || v.Last == nil || !v.Last.BuyerMaker || len(v.Buckets) != 1 || v.Buckets[0].Messages != 2 || v.Buckets[0].BuyQuote.String() != "100.01000000000000010001" || v.Buckets[0].SellQuote.String() != "30.003" {
		t.Fatal(v)
	}
	if x := l.ReadFlow(k, c.Now().Add(-time.Millisecond)); x.Quality == domain.QualityKnown {
		t.Fatal("retroactive mutable read", x)
	}
	v.Last.ID = 99
	v.Buckets[0].Messages = 99
	if x := l.ReadFlow(k, c.Now()); x.Last.ID != 8 || x.Buckets[0].Messages != 2 {
		t.Fatal("cache alias", x)
	}
	_ = c.Advance(time.Second)
	feedL3(t, l, r, aggFrame(k.Symbol, 10, c.Now(), true, "2"))
	v = l.ReadFlow(k, c.Now())
	if v.CVD.String() != "-2" || v.Segment != 2 || l.Status().Targets[0].FlowGaps != 1 {
		t.Fatal(v, l.Status())
	}
	feedL3(t, l, r, aggFrame(k.Symbol, 10, c.Now(), false, "2"))
	if v = l.ReadFlow(k, c.Now()); v.Quality == domain.QualityKnown || v.CVD.Known() {
		t.Fatal("conflicting duplicate", v)
	}
	feedL3(t, l, r, aggFrame(k.Symbol, 11, c.Now(), false, "0.2"))
	_ = c.Advance(11 * time.Second)
	if v = l.ReadFlow(k, c.Now()); v.Quality != domain.QualityStale || v.CVD.Known() {
		t.Fatal(v)
	}
	h.Close()
	if l.Status().TargetCount != 0 {
		t.Fatal(l.Status())
	}
}
func TestL3DepthBridgeSequenceAndCoverage(t *testing.T) {
	_, l, c, k, _, r := setupL3(t, DepthBook)
	feedL3(t, l, r, depthFrame(k.Symbol, 95, 99, 94, c.Now(), `[["99","90"]]`, "[]"))
	feedL3(t, l, r, depthFrame(k.Symbol, 100, 101, 99, c.Now(), `[["99.0","0"],["97","9"]]`, `[["101","2"]]`))
	if x := l.ReadDepth(k, 1, c.Now()); x.Quality == domain.QualityKnown {
		t.Fatal("pre snapshot", x)
	}
	j := l.nextDepthJob()
	if j == nil {
		t.Fatal("no job")
	}
	b, err := parseDepthSnapshot([]byte(fixtureDepth), k.Symbol)
	if err != nil {
		t.Fatal(err)
	}
	d := j.cache
	d.inflight = false
	d.pending = b
	if !d.bridge(c.Now()) {
		t.Fatal("bridge failed")
	}
	v := l.ReadDepth(k, 2, c.Now())
	if v.Quality != domain.QualityKnown || !v.Partial || v.LastUpdateID != 101 || len(v.Bids) != 1 || v.Bids[0].Price.String() != "98" || v.Asks[0].Quantity.String() != "2" || v.Reason != "insufficient_known_price_coverage" {
		t.Fatal(v)
	}
	v.Bids[0].Price = domain.Decimal{}
	_ = c.Advance(time.Second)
	feedL3(t, l, r, depthFrame(k.Symbol, 102, 103, 101, c.Now(), `[["99","7"],["98","0"]]`, "[]"))
	feedL3(t, l, r, depthFrame(k.Symbol, 102, 103, 101, c.Now(), `[["99","7"],["98","0"]]`, "[]"))
	if v = l.ReadDepth(k, 1, c.Now()); v.LastUpdateID != 103 || v.Bids[0].Price.String() != "99" {
		t.Fatal(v)
	}
	feedL3(t, l, r, depthFrame(k.Symbol, 106, 107, 105, c.Now(), `[["99","9"]]`, "[]"))
	if v = l.ReadDepth(k, 1, c.Now()); v.Quality == domain.QualityKnown || len(v.Bids) != 0 || l.jobCurrent(j) {
		t.Fatal("gap/stale job", v)
	}
	if l.nextDepthJob() != nil {
		t.Fatal("repair too soon")
	}
	_ = c.Advance(30 * time.Second)
	j = l.nextDepthJob()
	if j == nil {
		t.Fatal("repair not scheduled")
	}
	b, err = parseDepthSnapshot([]byte(strings.Replace(fixtureDepth, "100", "106", 1)), k.Symbol)
	if err != nil {
		t.Fatal(err)
	}
	j.cache.pending = b
	if !j.cache.bridge(c.Now()) {
		t.Fatal("rebridge")
	}
	// Buffered diff is old: it can establish sequence, not current freshness.
	if v = l.ReadDepth(k, 1, c.Now()); v.Quality != domain.QualityStale {
		t.Fatal(v)
	}
	feedL3(t, l, r, depthFrame(k.Symbol, 108, 109, 107, c.Now(), `[["101","1"]]`, "[]"))
	if v = l.ReadDepth(k, 1, c.Now()); v.Quality == domain.QualityKnown || len(v.Bids) != 0 {
		t.Fatal("crossed book", v)
	}
}
func TestL3BoundariesAndBudget(t *testing.T) {
	e, c, k := testEngine(t)
	l, err := e.EnableL3(1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.EnableL2(1); err != nil {
		t.Fatal(err)
	}
	if e.Status().ReservedBytes != int64((12+1+8+1)*1<<20+2*symbolReserve) {
		t.Fatal(e.Status())
	}
	a, err := l.Subscribe(k, DepthBook)
	if err != nil {
		t.Fatal(err)
	}
	b, err := l.Subscribe(k, DepthBook)
	if err != nil {
		t.Fatal(err)
	}
	if l.Status().Subscriptions != 2 || len(l.streams(1)) != 1 {
		t.Fatal(l.Status())
	}
	if _, err = l.Subscribe(e.Instruments()[1], AggregateFlow); err == nil {
		t.Fatal("target cap")
	}
	a.Close()
	if len(l.streams(1)) != 1 {
		t.Fatal("premature removal")
	}
	d := l.targets[k.Symbol].depth
	for i := 0; i < depthBufferEvents; i++ {
		if !d.queue(depthDiff{}) {
			t.Fatal(i)
		}
	}
	if d.queue(depthDiff{}) || len(d.buffer) != 0 || d.reason != "depth_buffer_overflow" {
		t.Fatal("buffer cap")
	}
	if x := l.ReadDepth(k, 0, c.Now()); x.Quality == domain.QualityKnown {
		t.Fatal(x)
	}
	b.Close()
	if l.Status().TargetCount != 0 {
		t.Fatal(l.Status())
	}
	small, _ := NewEngine(c, 14)
	if _, err := small.EnableL3(1); err == nil {
		t.Fatal("L3 budget should fail")
	}
}
func TestL3SnapshotPendingAndInvalidInputs(t *testing.T) {
	_, l, c, k, _, r := setupL3(t, DepthBook)
	for _, raw := range []string{`{"lastUpdateId":100,"bids":[["99","2"],["99.0","1"]],"asks":[["101","3"]]}`, `{"lastUpdateId":100,"bids":[["102","1"]],"asks":[["101","1"]]}`, `{"lastUpdateId":100,"bids":[["99","0"]],"asks":[["101","1"]]}`} {
		if _, err := parseDepthSnapshot([]byte(raw), k.Symbol); err == nil {
			t.Fatal(raw)
		}
	}
	d := l.targets[k.Symbol].depth
	b, _ := parseDepthSnapshot([]byte(fixtureDepth), k.Symbol)
	d.pending = b
	feedL3(t, l, r, depthFrame(k.Symbol, 95, 99, 94, c.Now(), "[]", "[]"))
	if d.book != nil || d.pending == nil {
		t.Fatal("published before bridge")
	}
	feedL3(t, l, r, depthFrame(k.Symbol, 101, 102, 99, c.Now(), "[]", "[]"))
	if d.book != nil || d.pending != nil || d.reason != "snapshot_bridge_gap" {
		t.Fatal(d)
	}
	feedL3(t, l, r, depthFrame(k.Symbol, 103, 104, 102, c.Now(), `[["99","-1"]]`, "[]"))
	if d.reason != "invalid_depth_update" {
		t.Fatal(d)
	}
}
func TestL3LiveMockSharedProtection(t *testing.T) {
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/catalog":
			_, _ = w.Write(fixtureCatalog("BTCUSDT"))
		case "/market", "/public", "/flow", "/depth":
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			if r.URL.Path == "/flow" {
				_ = c.WriteMessage(websocket.TextMessage, aggFrame("BTCUSDT", 1, time.Now().UTC(), false, "1"))
			}
			if r.URL.Path == "/depth" {
				_ = c.WriteMessage(websocket.TextMessage, depthFrame("BTCUSDT", 100, 101, 99, time.Now().UTC(), "[]", "[]"))
			}
			for {
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
			}
		case "/fapi/v1/depth":
			if r.URL.Query().Get("symbol") != "BTCUSDT" || r.URL.Query().Get("limit") != "1000" {
				w.WriteHeader(400)
				return
			}
			w.Header().Set("X-MBX-USED-WEIGHT-1M", "300")
			_, _ = w.Write([]byte(fixtureDepth))
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	e, _ := NewEngine(domain.RealClock{}, 512)
	l, _ := e.EnableL3(1)
	s := binanceLiveSource()
	ws := "ws" + strings.TrimPrefix(srv.URL, "http")
	s.catalogURL = srv.URL + "/catalog"
	s.l2RESTBase = srv.URL
	s.urls = [2]string{ws + "/market", ws + "/public"}
	s.l3WSBases = [2]string{ws + "/flow?streams=", ws + "/depth?streams="}
	s.spacing = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.run(ctx, s) }()
	waitL2(t, func() bool { x := e.Status(); return x.Market.Connected && x.Public.Connected })
	k := e.Instruments()[0]
	f, err := l.Subscribe(k, AggregateFlow)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	waitL2(t, func() bool {
		return l.ReadFlow(k, time.Now().UTC().Add(-time.Millisecond)).Quality == domain.QualityKnown
	})
	d, err := l.Subscribe(k, DepthBook)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	select {
	case err := <-done:
		if !errors.Is(err, domain.ErrRateLimited) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("protection did not stop engine")
	}
	if x := l.Status(); x.ProtectionStops != 1 || x.RESTRequests != 1 || x.Flow.Connected || x.Depth.Connected {
		t.Fatal(x)
	}
	if x := e.Status(); x.Running || x.Market.Connected || x.Public.Connected {
		t.Fatal(x)
	}
}

func TestL3SnapshotHTTPAndLeaseFence(t *testing.T) {
	_, l, c, k, h, r := setupL3(t, DepthBook)
	feedL3(t, l, r, depthFrame(k.Symbol, 100, 101, 99, c.Now(), `[["99","7"]]`, "[]"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/fapi/v1/depth" || req.URL.Query().Get("limit") != "1000" || req.URL.Query().Get("symbol") != k.Symbol {
			w.WriteHeader(400)
			return
		}
		_, _ = w.Write([]byte(fixtureDepth))
	}))
	defer srv.Close()
	s := binanceLiveSource()
	s.l2RESTBase = srv.URL
	s.spacing = time.Millisecond
	j := l.nextDepthJob()
	if j == nil {
		t.Fatal("no job")
	}
	if err := l.snapshot(context.Background(), s, j); err != nil {
		t.Fatal(err)
	}
	if v := l.ReadDepth(k, 1, c.Now()); v.Quality != domain.QualityKnown || v.LastUpdateID != 101 || v.Bids[0].Quantity.String() != "7" {
		t.Fatal(v)
	}
	if st := l.Status(); st.RESTRequests != 1 || st.RESTFailures != 0 {
		t.Fatal(st)
	}
	feedL3(t, l, r, depthFrame(k.Symbol, 100, 101, 99, c.Now(), `[["99","8"]]`, "[]"))
	if v := l.ReadDepth(k, 1, c.Now()); v.Quality == domain.QualityKnown {
		t.Fatal("conflicting same ID", v)
	}
	_ = c.Advance(30 * time.Second)
	feedL3(t, l, r, depthFrame(k.Symbol, 102, 103, 101, c.Now(), "[]", "[]"))
	j = l.nextDepthJob()
	if j == nil {
		t.Fatal("no retry")
	}
	h.Close()
	if l.jobCurrent(j) {
		t.Fatal("released lease accepted")
	}
	if err := l.snapshot(context.Background(), s, j); err != nil {
		t.Fatal(err)
	}
	if st := l.Status(); st.RESTRequests != 1 || st.TargetCount != 0 {
		t.Fatal(st)
	}
}
