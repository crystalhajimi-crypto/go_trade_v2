package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

func fixtureBar(at time.Time, volume string) string {
	return fmt.Sprintf(`[%d,"100","103","99","101",%q,%d,"100.01",3,"0.5","50.005","0"]`, at.UnixMilli(), volume, at.Add(time.Minute-time.Millisecond).UnixMilli())
}
func wsBar(symbol string, at, event time.Time, closed bool, volume string) []byte {
	return frame(strings.ToLower(symbol)+"@kline_1m", fmt.Sprintf(`{"e":"kline","E":%d,"s":%q,"k":{"s":%q,"i":"1m","t":%d,"T":%d,"o":"100","h":"103","l":"99","c":"101","v":%q,"q":"100.01","n":3,"V":"0.5","Q":"50.005","x":%t}}`, event.UnixMilli(), symbol, symbol, at.UnixMilli(), at.Add(time.Minute-time.Millisecond).UnixMilli(), volume, closed))
}
func setupL2(t *testing.T, datasets ...Dataset) (*Engine, *L2, *domain.ManualClock, domain.InstrumentKey, *L2Subscription) {
	t.Helper()
	e, c, k := testEngine(t)
	l, err := e.EnableL2(1)
	if err != nil {
		t.Fatal(err)
	}
	h, err := l.Subscribe(k, datasets...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	return e, l, c, k, h
}
func TestL2ClosedWindowExactAggregateAndAvailability(t *testing.T) {
	_, l, c, k, _ := setupL2(t, Candles)
	before := c.Now()
	_ = c.Advance(time.Second)
	end := c.Now().Truncate(5 * time.Minute)
	start := end.Add(-10 * time.Minute)
	var rows []string
	for i := 0; i < 10; i++ {
		rows = append(rows, fixtureBar(start.Add(time.Duration(i)*time.Minute), "1.000000000000000001"))
	}
	bs, err := parseBackfill([]byte("["+strings.Join(rows, ",")+"]"), start, end.Add(-time.Millisecond), c.Now(), c.Now())
	if err != nil {
		t.Fatal(err)
	}
	target := l.targets[k.Symbol]
	for _, b := range bs {
		target.bars.put(b, c.Now())
	}
	w := l.ReadCandles(k, 5*time.Minute, 2, c.Now())
	if w.Quality != domain.QualityKnown || w.Available != 2 || len(w.Points) != 2 || w.Points[0].Candle.Data.BaseVolume.String() != "5.000000000000000005" || w.Points[0].Candle.Data.Trades != 15 || w.Points[0].Candle.Data.QuoteVolume.String() != "500.05" {
		t.Fatal(w)
	}
	if x := l.ReadCandles(k, 5*time.Minute, 2, before); x.Available != 0 || x.Quality == domain.QualityKnown {
		t.Fatal("backdated REST", x)
	}
	if x := l.ReadCandles(k, 5*time.Minute, 1, c.Now().Add(time.Second)); x.Quality == domain.QualityKnown {
		t.Fatal("future asOf")
	}
	// Identical repair cannot replace earliest availability.
	_ = c.Advance(time.Second)
	again := bs[0]
	again.Times = evidence(again.CloseTime, time.Time{}, c.Now(), c.Now())
	target.bars.put(again, c.Now())
	if a, _ := target.bars.slot(start).bar.Times.AvailableAt.Time(); !a.Equal(before.Add(time.Second)) {
		t.Fatal(a)
	}
	target.bars.slots[minuteSlot(start.Add(time.Minute))] = barSlot{}
	w = l.ReadCandles(k, 5*time.Minute, 2, c.Now())
	if w.Available != 1 || w.Points[0].Candle != nil || w.Points[0].Quality != domain.QualityMissing {
		t.Fatal(w)
	}
	// A divergent finalized publication invalidates that constituent.
	changed := bs[5]
	changed.Data.BaseVolume, _ = domain.ParseDecimal("2")
	target.bars.put(changed, c.Now())
	w = l.ReadCandles(k, 5*time.Minute, 2, c.Now())
	if w.Available != 0 || w.Points[1].Quality != domain.QualityConflict || w.Points[1].Candle != nil {
		t.Fatal(w)
	}
	if _, err := parseBackfill([]byte("["+rows[0]+","+rows[0]+"]"), start, end, c.Now(), c.Now()); err == nil {
		t.Fatal("duplicate backfill accepted")
	}
	if _, err := parseBackfill([]byte("["+fixtureBar(c.Now().Truncate(time.Minute), "1")+"]"), start, c.Now().Add(time.Minute), c.Now(), c.Now()); err == nil {
		t.Fatal("unfinished REST bar")
	}
}
func TestL2OpenFinalGapAndGeneration(t *testing.T) {
	_, l, c, k, _ := setupL2(t, Candles)
	l.connected = true
	l.generation = 1
	ep := l.streamEpoch
	start := c.Now().Truncate(time.Minute)
	valid := wsBar(k.Symbol, start, c.Now(), false, "1")
	if err := l.ingestKline(valid, ep, 1, c.Now()); err != nil {
		t.Fatal(err)
	}
	if p := l.ReadOpenCandle(k, c.Now()); p.Quality != domain.QualityKnown || p.Candle.Closed {
		t.Fatal(p)
	}
	if p := l.ReadCandles(k, time.Minute, 1, c.Now()); p.Available != 0 {
		t.Fatal("open candle used as final", p)
	}
	if err := l.ingestKline(wsBar(k.Symbol, start, c.Now(), true, "1"), ep, 1, c.Now()); err != nil {
		t.Fatal(err)
	}
	if l.rejected != 1 {
		t.Fatal("premature close accepted")
	}
	_ = c.Advance(start.Add(time.Minute).Sub(c.Now()) + time.Second)
	if err := l.ingestKline(wsBar(k.Symbol, start, c.Now(), true, "1"), ep, 1, c.Now()); err != nil {
		t.Fatal(err)
	}
	if p := l.ReadCandles(k, time.Minute, 1, c.Now()); p.Available != 1 || !p.Points[0].Candle.Closed {
		t.Fatal(p)
	}
	if p := l.ReadOpenCandle(k, c.Now()); p.Candle != nil {
		t.Fatal("final still marked open")
	}
	next := start.Add(time.Minute)
	_ = c.Advance(time.Second)
	if err := l.ingestKline(wsBar(k.Symbol, next, c.Now(), false, "1"), ep, 1, c.Now()); err != nil {
		t.Fatal(err)
	}
	l.connected = false
	l.generation++
	if p := l.ReadOpenCandle(k, c.Now()); p.Quality == domain.QualityKnown {
		t.Fatal("old generation open")
	}
	if err := l.ingestKline(valid, ep, 1, c.Now()); !errors.Is(err, domain.ErrGap) {
		t.Fatal(err)
	}
	// Previously finalized bars remain evidence, but missing elapsed minute
	// is not supplied by that old final record.
	_ = c.Advance(time.Minute)
	if w := l.ReadCandles(k, time.Minute, 2, c.Now()); w.Available != 1 || w.Points[1].Candle != nil {
		t.Fatal(w)
	}
	if err := l.ingestKline([]byte(`{"code":-1003}`), ep, 2, c.Now()); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatal(err)
	}
}
func TestL2SharingReleaseBudgetAndCatalogChange(t *testing.T) {
	e, l, c, k, a := setupL2(t, Candles)
	firstEpoch := l.streamEpoch
	b, err := l.Subscribe(k, Candles, OpenInterest)
	if err != nil {
		t.Fatal(err)
	}
	if l.streamEpoch != firstEpoch || l.Status().TargetCount != 1 || l.Status().Subscriptions != 2 || l.targets[k.Symbol].refs[Candles] != 2 {
		t.Fatal("duplicate upstream subscription", l.Status())
	}
	if _, err = l.Subscribe(e.Instruments()[1], Candles); err == nil {
		t.Fatal("target capacity bypass")
	}
	a.Close()
	a.Close()
	if l.targets[k.Symbol].bars == nil || l.streamEpoch != firstEpoch {
		t.Fatal("first release closed shared feed")
	}
	// Releasing last reader closes target, zeros caches, cancels its jobs.
	tgt := l.targets[k.Symbol]
	b.Close()
	if l.Status().TargetCount != 0 || l.Status().Subscriptions != 0 || tgt.bars != nil || tgt.ctx.Err() == nil || l.streamEpoch == firstEpoch {
		t.Fatal(l.Status())
	}
	if e.Status().ReservedBytes > e.Status().CacheBudgetBytes {
		t.Fatal("combined reserve exceeds budget")
	}
	small, _ := NewEngine(c, 2)
	if _, err := small.EnableL2(1); err == nil {
		t.Fatal("budget overcommit")
	}
	h, err := l.Subscribe(k, Candles)
	if err != nil {
		t.Fatal(err)
	}
	e.mu.Lock()
	e.entries[k.Symbol].quarantined = true
	e.mu.Unlock()
	if w := l.ReadCandles(k, time.Minute, 1, c.Now()); w.Quality == domain.QualityKnown {
		t.Fatal("quarantined contract used")
	}
	l.mu.Lock()
	l.dropInvalid()
	l.mu.Unlock()
	if l.Status().TargetCount != 0 {
		t.Fatal(l.Status())
	}
	h.Close()
}
func fixtureStat(d Dataset, symbol string, at time.Time) []byte {
	n := at.UnixMilli()
	switch d {
	case OpenInterest:
		return []byte(fmt.Sprintf(`{"symbol":%q,"openInterest":"12.345","time":%d}`, symbol, n))
	case OIHistory:
		return []byte(fmt.Sprintf(`[{"symbol":%q,"sumOpenInterest":"12.345","sumOpenInterestValue":"1234.5","timestamp":%d}]`, symbol, n))
	case GlobalRatio, TopAccountRatio, TopPositionRatio:
		return []byte(fmt.Sprintf(`[{"symbol":%q,"longShortRatio":"1.5","longAccount":"0.6","shortAccount":"0.4","timestamp":%d}]`, symbol, n))
	case TakerRatio:
		return []byte(fmt.Sprintf(`[{"buySellRatio":"0.5","buyVol":"1","sellVol":"2","timestamp":%d}]`, n))
	case Basis:
		return []byte(fmt.Sprintf(`[{"pair":%q,"contractType":"PERPETUAL","basis":"-1.25","basisRate":"-0.001","futuresPrice":"100","indexPrice":"101.25","timestamp":%d}]`, symbol, n))
	case SettledFunding:
		return []byte(fmt.Sprintf(`[{"symbol":%q,"fundingRate":"-0.0001","fundingTime":%d}]`, symbol, n))
	}
	return nil
}
func TestL2StatisticsIdentityQualityFreshnessAndGap(t *testing.T) {
	_, l, c, k, _ := setupL2(t, l2Stats...)
	before := c.Now()
	_ = c.Advance(time.Second)
	at := c.Now().Truncate(5 * time.Minute)
	target := l.targets[k.Symbol]
	for _, d := range l2Stats {
		sourceAt := at
		if d == OpenInterest {
			sourceAt = c.Now().Add(-time.Millisecond)
		}
		r, err := parseStats(d, target.token.contract, fixtureStat(d, k.Symbol, sourceAt), c.Now(), c.Now())
		if err != nil {
			t.Fatalf("%s %v", d, err)
		}
		target.stats[d] = mergeStats(nil, r)
		if w := l.ReadStatistics(k, d, 1, c.Now()); w.Quality != domain.QualityKnown || w.Available != 1 {
			t.Fatal(d, w)
		}
		if w := l.ReadStatistics(k, d, 1, before); w.Quality == domain.QualityKnown {
			t.Fatal("stat lookahead", d, w)
		}
	}
	if w := l.ReadStatistics(k, Basis, 1, c.Now()); w.Rows[0].Fields[0].Value.(domain.Decimal).String() != "-1.25" {
		t.Fatal(w)
	}
	if w := l.ReadStatistics(k, SettledFunding, 1, c.Now()); w.Rows[0].Fields[1].Quality != domain.QualityMissing || w.Rows[0].Fields[1].Value != nil {
		t.Fatal(w)
	}
	if _, err := parseStats(OIHistory, target.token.contract, fixtureStat(OIHistory, "ETHUSDT", at), c.Now(), c.Now()); err == nil {
		t.Fatal("wrong symbol")
	}
	if _, err := parseStats(Basis, target.token.contract, fixtureStat(Basis, "ETHUSDT", at), c.Now(), c.Now()); err == nil {
		t.Fatal("wrong basis pair")
	}
	if _, err := parseStats(OpenInterest, target.token.contract, fixtureStat(OpenInterest, k.Symbol, c.Now().Add(time.Second)), c.Now(), c.Now()); err == nil {
		t.Fatal("future statistic")
	}
	r, _ := parseStats(OIHistory, target.token.contract, fixtureStat(OIHistory, k.Symbol, at.Add(-10*time.Minute)), c.Now(), c.Now())
	target.stats[OIHistory] = mergeStats(target.stats[OIHistory], r)
	if w := l.ReadStatistics(k, OIHistory, 2, c.Now()); w.Quality != domain.QualityMissing || w.Rows != nil {
		t.Fatal("gap filled", w)
	}
	one := target.stats[GlobalRatio][0].row
	one.Fields = append([]Value(nil), one.Fields...)
	one.Fields[0].Value, _ = domain.ParseDecimal("2")
	target.stats[GlobalRatio] = mergeStats(target.stats[GlobalRatio], []Statistic{one})
	if w := l.ReadStatistics(k, GlobalRatio, 1, c.Now()); w.Quality != domain.QualityConflict || w.Rows != nil {
		t.Fatal(w)
	}
	_ = c.Advance(3 * time.Minute)
	if w := l.ReadStatistics(k, OpenInterest, 1, c.Now()); w.Quality != domain.QualityStale || w.Rows != nil {
		t.Fatal(w)
	}
	// Capacity is by source timestamp, not by number of updates/requests.
	var many []Statistic
	for i := 0; i < l2StatCount; i++ {
		s := one
		s.SourceTime = at.Add(time.Duration(i) * 5 * time.Minute)
		many = append(many, s)
	}
	if got := mergeStats(manyToSlots(many), []Statistic{{SourceTime: at.Add(24 * time.Hour)}}); len(got) != l2StatCount {
		t.Fatal(len(got))
	}
}
func manyToSlots(rs []Statistic) []statSlot {
	out := make([]statSlot, len(rs))
	for i, r := range rs {
		out[i] = statSlot{row: r}
	}
	return out
}

func waitL2(t *testing.T, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for mock L2 condition")
}

// Pin the mock feed and engine to the same mid-minute UTC origin while
// allowing real elapsed time for the clock gate, network and timeout tests.
type liveFixtureClock struct {
	start time.Time
}

func newLiveFixtureClock() liveFixtureClock { return liveFixtureClock{start: time.Now()} }

func (c liveFixtureClock) Now() time.Time {
	return time.Date(2025, 1, 2, 12, 0, 15, 0, time.UTC).Add(time.Since(c.start))
}

func TestL2LiveSharedStreamBackfillAndRESTRelease(t *testing.T) {
	clock := newLiveFixtureClock()
	var targeted, backfills, oiCalls atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/catalog":
			_, _ = w.Write(fixtureCatalog("BTCUSDT"))
		case "/market", "/public":
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			for {
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
			}
		case "/target":
			if r.URL.Query().Get("streams") != "btcusdt@kline_1m" {
				t.Error(r.URL.String())
			}
			targeted.Add(1)
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			now := clock.Now()
			if err = c.WriteMessage(websocket.TextMessage, wsBar("BTCUSDT", now.Truncate(time.Minute), now, false, "1")); err != nil {
				return
			}
			for {
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
			}
		case "/fapi/v1/klines":
			backfills.Add(1)
			end, err := strconv.ParseInt(r.URL.Query().Get("endTime"), 10, 64)
			if err != nil {
				t.Error(err)
				return
			}
			at := time.UnixMilli(end + 1).Add(-time.Minute)
			_, _ = w.Write([]byte("[" + fixtureBar(at, "1") + "]"))
		case "/fapi/v1/openInterest":
			oiCalls.Add(1)
			_, _ = w.Write(fixtureStat(OpenInterest, "BTCUSDT", clock.Now().Add(578*time.Millisecond)))
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	e, _ := NewEngine(clock, 512)
	l, _ := e.EnableL2(1)
	s := binanceLiveSource()
	s.catalogURL = srv.URL + "/catalog"
	s.l2RESTBase = srv.URL
	ws := "ws" + strings.TrimPrefix(srv.URL, "http")
	s.urls = [2]string{ws + "/market", ws + "/public"}
	s.l2WSBase = ws + "/target?streams="
	s.spacing = time.Millisecond
	s.initialBackoff = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.run(ctx, s) }()
	waitL2(t, func() bool { return e.Status().CatalogReady })
	k := e.Instruments()[0]
	a, err := l.Subscribe(k, Candles, OpenInterest)
	if err != nil {
		t.Fatal(err)
	}
	b, err := l.Subscribe(k, Candles)
	if err != nil {
		t.Fatal(err)
	}
	waitL2(t, func() bool {
		return l.Status().Connected && l.ReadCandles(k, time.Minute, 1, e.clock.Now()).Available == 1 && l.ReadStatistics(k, OpenInterest, 1, e.clock.Now()).Quality == domain.QualityKnown
	})
	stats := l.ReadStatistics(k, OpenInterest, 1, e.clock.Now())
	o, _ := stats.Rows[0].Times.ObservedAt.Time()
	available, _ := stats.Rows[0].Times.AvailableAt.Time()
	if !stats.Rows[0].SourceTime.After(o) || available.Before(stats.Rows[0].SourceTime) || e.Status().ClockGate.DelayedBatches == 0 {
		t.Fatal("REST clock gate failed", stats, e.Status())
	}
	if targeted.Load() != 1 || backfills.Load() != 1 || oiCalls.Load() != 1 {
		t.Fatal(targeted.Load(), backfills.Load(), oiCalls.Load(), l.Status())
	}
	b.Close()
	if !l.Status().Connected {
		t.Fatal("shared feed disconnected prematurely")
	}
	a.Close()
	waitL2(t, func() bool { return l.Status().Disconnects == 1 && l.Status().TargetCount == 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if l.Status().Connected || e.Status().Market.Connected || e.Status().Public.Connected {
		t.Fatal("shutdown leak")
	}
}
func TestL2ConcurrentSubscriptionsAndRESTProtection(t *testing.T) {
	_, l, _, k, h := setupL2(t, Candles)
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 30; j++ {
				a, err := l.Subscribe(k, Candles)
				if err != nil {
					t.Error(err)
					return
				}
				_ = l.Status()
				a.Close()
			}
		}()
	}
	wg.Wait()
	if l.Status().Subscriptions != 1 {
		t.Fatal(l.Status())
	}
	h.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(429) }))
	defer srv.Close()
	s := binanceLiveSource()
	s.l2RESTBase = srv.URL
	if _, _, err := s.l2Get(context.Background(), "/fapi/v1/klines", nil, domain.RealClock{}); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatal(err)
	}
	// Verify default serialization does not turn unknown candles into prices.
	raw, _ := json.Marshal(l.ReadCandles(k, time.Minute, 1, time.Now()))
	if strings.Contains(string(raw), "\"candle\"") {
		t.Fatal(string(raw))
	}
}

func TestL2TargetSetRebuildAndFreshGeneration(t *testing.T) {
	e, c, k := testEngine(t)
	l, err := e.EnableL2(2)
	if err != nil {
		t.Fatal(err)
	}
	other := e.Instruments()[1]
	a, err := l.Subscribe(k, Candles)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	sets := make(chan string, 8)
	var count atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer cn.Close()
		set := r.URL.Query().Get("streams")
		count.Add(1)
		sets <- set
		for _, stream := range strings.Split(set, "/") {
			sym := strings.ToUpper(strings.Split(stream, "@")[0])
			if err := cn.WriteMessage(websocket.TextMessage, wsBar(sym, c.Now().Truncate(time.Minute), c.Now(), false, "1")); err != nil {
				return
			}
		}
		for {
			if _, _, err := cn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	s := binanceLiveSource()
	s.l2WSBase = "ws" + strings.TrimPrefix(srv.URL, "http") + "?streams="
	s.spacing = time.Millisecond
	s.initialBackoff = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- l.streamLoop(ctx, s) }()
	expect := func(want string) {
		t.Helper()
		select {
		case set := <-sets:
			if set != want {
				t.Fatalf("got %s want %s", set, want)
			}
		case <-ctx.Done():
			t.Fatal("no targeted set")
		}
	}
	expect("btcusdt@kline_1m")
	waitL2(t, func() bool { return l.ReadOpenCandle(k, c.Now()).Quality == domain.QualityKnown })
	b, err := l.Subscribe(other, Candles)
	if err != nil {
		t.Fatal(err)
	}
	if v := l.ReadOpenCandle(k, c.Now()); v.Quality == domain.QualityKnown && l.Status().Generation == 1 {
		t.Fatal("old open used during reconfiguration")
	}
	expect("btcusdt@kline_1m/ethusdt@kline_1m")
	waitL2(t, func() bool {
		return l.ReadOpenCandle(other, c.Now()).Quality == domain.QualityKnown && l.Status().Generation == 2
	})
	b.Close()
	expect("btcusdt@kline_1m")
	waitL2(t, func() bool {
		return l.Status().Generation == 3 && l.ReadOpenCandle(k, c.Now()).Quality == domain.QualityKnown
	})
	a.Close()
	waitL2(t, func() bool { return l.Status().Disconnects == 3 && !l.Status().Connected })
	cancel()
	<-done
	if count.Load() != 3 || l.Status().TargetCount != 0 {
		t.Fatal(l.Status())
	}
}

func TestL2ProtectionStopsWholeEngine(t *testing.T) {
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/catalog":
			_, _ = w.Write(fixtureCatalog("BTCUSDT"))
		case "/market", "/public":
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			for {
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
			}
		case "/fapi/v1/openInterest":
			w.Header().Set("X-MBX-USED-WEIGHT-1M", "300")
			_, _ = w.Write(fixtureStat(OpenInterest, "BTCUSDT", time.Now().UTC()))
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	e, _ := NewEngine(domain.RealClock{}, 512)
	l, _ := e.EnableL2(1)
	s := binanceLiveSource()
	s.catalogURL = srv.URL + "/catalog"
	s.l2RESTBase = srv.URL
	ws := "ws" + strings.TrimPrefix(srv.URL, "http")
	s.urls = [2]string{ws + "/market", ws + "/public"}
	s.spacing = time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.run(ctx, s) }()
	waitL2(t, func() bool { x := e.Status(); return x.Market.Connected && x.Public.Connected })
	a, err := l.Subscribe(e.Instruments()[0], OpenInterest)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	select {
	case err := <-done:
		if !errors.Is(err, domain.ErrRateLimited) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("engine did not stop on L2 protection")
	}
	if x := e.Status(); x.Market.Connected || x.Public.Connected || x.Running {
		t.Fatal(x)
	}
	if s := l.Status(); s.ProtectionStops != 1 || s.RestRequests != 1 {
		t.Fatal(s)
	}
}

func TestL2ReleaseCancelsInflightREST(t *testing.T) {
	_, l, c, k, a := setupL2(t, OpenInterest)
	started := make(chan struct{})
	canceled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(canceled)
	}))
	defer srv.Close()
	s := binanceLiveSource()
	s.l2RESTBase = srv.URL
	s.spacing = time.Millisecond
	j, ok := l.nextJob()
	if !ok {
		t.Fatal("no job")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- l.executeJob(ctx, s, j) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("not started")
	}
	a.Close()
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal("request did not cancel")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("job still running")
	}
	if w := l.ReadStatistics(k, OpenInterest, 1, c.Now()); w.Quality == domain.QualityKnown {
		t.Fatal("released stats exposed")
	}
	if l.Status().TargetCount != 0 {
		t.Fatal(l.Status())
	}
}
