package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

const testEpoch int64 = 1797530000000

func fixtureCatalog(symbols ...string) []byte {
	var items []string
	for _, s := range symbols {
		items = append(items, fmt.Sprintf(`{"symbol":%q,"pair":"BTCUSDT","status":"TRADING","contractType":"PERPETUAL","baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT","onboardDate":1600000000000,"deliveryDate":4133404800000,"filters":[{"filterType":"LOT_SIZE","stepSize":"0.001"},{"filterType":"PRICE_FILTER","tickSize":"0.10"}]}`, s))
	}
	return []byte(`{"symbols":[` + strings.Join(items, ",") + `]}`)
}
func testEngine(t *testing.T) (*Engine, *domain.ManualClock, domain.InstrumentKey) {
	t.Helper()
	clock, err := domain.NewManualClock(time.UnixMilli(testEpoch))
	if err != nil {
		t.Fatal(err)
	}
	e, err := NewEngine(clock, 512)
	if err != nil {
		t.Fatal(err)
	}
	if err = e.replaceCatalog(fixtureCatalog("BTCUSDT", "ETHUSDT"), clock.Now(), 0); err != nil {
		t.Fatal(err)
	}
	return e, clock, e.Instruments()[0]
}
func markRow(s string, ms int64, st string, mark string) string {
	return fmt.Sprintf(`{"e":"markPriceUpdate","s":%q,"E":%d,"st":%s,"p":%q,"i":"100.1","r":"0","T":0}`, s, ms, st, mark)
}
func frame(stream, data string) []byte {
	return []byte(fmt.Sprintf(`{"stream":%q,"data":%s}`, stream, data))
}
func feed(t *testing.T, e *Engine, route int, g uint64, stream, data string) {
	t.Helper()
	if err := e.ingest(route, g, frame(stream, data), e.clock.Now()); err != nil {
		t.Fatal(err)
	}
}
func fieldValue(t *testing.T, v View, path string) Value {
	t.Helper()
	for _, f := range v.Fields {
		if f.SourceField == path {
			return f
		}
	}
	t.Fatalf("missing field %s: %+v", path, v)
	return Value{}
}
func TestL1MarketQualityAndGenerations(t *testing.T) {
	e, c, k := testEngine(t)
	if v := e.Read(k, Mark, c.Now()); v.Quality != domain.QualityUnknown || len(v.Fields) > 0 {
		t.Fatal(v)
	}
	meta := e.Read(k, Metadata, c.Now())
	if meta.Contract == nil || meta.Contract.TickSize.String() != "0.1" {
		t.Fatal(meta)
	}
	g := e.setConnected(0)
	s1, err := e.Subscribe(k, Mark)
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	s2, err := e.Subscribe(k, Mark)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	<-s1.Updates()
	<-s2.Updates()
	feed(t, e, 0, g, "!markPrice@arr@1s", "["+markRow(k.Symbol, testEpoch-1, "1", "100.123456789123456789")+","+markRow("ETHUSDT", testEpoch-1, "2", "999")+","+markRow("UNKNOWNUSDT", testEpoch-1, "1", "999")+"]")
	v := e.Read(k, Mark, c.Now())
	if v.Quality != domain.QualityKnown || fieldValue(t, v, "p").Value.(domain.Decimal).String() != "100.123456789123456789" {
		t.Fatal(v)
	}
	if fieldValue(t, v, "T").Quality != domain.QualityMissing || fieldValue(t, v, "T").Value != nil || fieldValue(t, v, "r").Value.(domain.Decimal).String() != "0" {
		t.Fatal(v)
	}
	<-s1.Updates()
	<-s2.Updates()
	v.Fields[0].Value = "caller mutation"
	if e.Read(k, Mark, c.Now()).Fields[0].Value == "caller mutation" {
		t.Fatal("cache alias")
	}
	if v := e.Read(k, Mark, c.Now().Add(-time.Millisecond)); v.Quality == domain.QualityKnown {
		t.Fatal("lookahead", v)
	}
	feed(t, e, 0, g, "!markPrice@arr@1s", markRow(k.Symbol, testEpoch-2, "1", "2"))
	feed(t, e, 0, g, "!markPrice@arr@1s", markRow(k.Symbol, testEpoch-1, "1", "100.123456789123456789"))
	if s := e.Status(); s.Market.Accepted != 1 || s.Market.ExcludedCM != 1 || s.Market.Unlisted != 1 || s.Market.OlderOrDuplicate != 2 || s.Market.Connections != 1 {
		t.Fatal(s)
	}
	feed(t, e, 0, g, "!markPrice@arr@1s", markRow(k.Symbol, testEpoch-1, "1", "101"))
	if v := e.Read(k, Mark, c.Now()); v.Quality != domain.QualityConflict || len(v.Fields) != 0 {
		t.Fatal(v)
	}
	c.Advance(time.Second)
	feed(t, e, 0, g, "!markPrice@arr@1s", markRow(k.Symbol, c.Now().UnixMilli()-1, "1", "102"))
	if v := e.Read(k, Mark, c.Now()); v.Quality != domain.QualityKnown {
		t.Fatal(v)
	}
	c.Advance(6 * time.Second)
	if v := e.Read(k, Mark, c.Now()); v.Quality != domain.QualityStale || len(v.Fields) != 0 {
		t.Fatal(v)
	}
	e.setDisconnected(0, g)
	g2 := e.setConnected(0)
	if v := e.Read(k, Mark, c.Now()); v.Quality == domain.QualityKnown {
		t.Fatal("old generation exposed")
	}
	if err := e.ingest(0, g, frame("!markPrice@arr@1s", markRow(k.Symbol, c.Now().UnixMilli()-1, "1", "104")), c.Now()); !errors.Is(err, domain.ErrGap) {
		t.Fatal(err)
	}
	feed(t, e, 0, g2, "!markPrice@arr@1s", markRow(k.Symbol, c.Now().UnixMilli()-1, "1", "103"))
	if v := e.Read(k, Mark, c.Now()); v.Generation != g2 || v.Quality != domain.QualityKnown {
		t.Fatal(v)
	}
	s1.Close()
	s1.Close()
	s2.Close()
	if e.Status().Subscriptions != 0 || !e.Status().Market.Connected {
		t.Fatal("release altered L1 connection")
	}
}
func TestL1CatalogQuarantineAndBudget(t *testing.T) {
	e, c, k := testEngine(t)
	g := e.setConnected(0)
	feed(t, e, 0, g, "!contractInfo", fmt.Sprintf(`{"e":"contractInfo","s":%q,"E":%d,"st":1,"ct":"PERPETUAL","cs":"SETTLING"}`, k.Symbol, testEpoch-1))
	if v := e.Read(k, Metadata, c.Now()); v.Quality == domain.QualityKnown {
		t.Fatal(v)
	}
	if err := e.replaceCatalog(fixtureCatalog(k.Symbol), c.Now(), 0); !errors.Is(err, domain.ErrConflict) {
		t.Fatal("racing REST cleared quarantine", err)
	}
	if err := e.replaceCatalog(fixtureCatalog(k.Symbol, k.Symbol), c.Now(), 1); err == nil {
		t.Fatal("duplicate catalog accepted")
	}
	if e.Status().Symbols != 2 || e.Status().Quarantined != 1 {
		t.Fatal(e.Status())
	}
	c.Advance(time.Second)
	if err := e.replaceCatalog(fixtureCatalog("ETHUSDT"), c.Now(), 1); err != nil {
		t.Fatal(err)
	}
	if v := e.Read(k, Metadata, c.Now()); v.Quality != domain.QualityMissing {
		t.Fatal(v)
	}
	c.Advance(31 * time.Minute)
	if e.Status().CatalogReady {
		t.Fatal("stale catalog")
	}
	small, _ := NewEngine(c, 2)
	var syms []string
	for i := 0; i < small.maxSymbols+1; i++ {
		syms = append(syms, fmt.Sprintf("S%d", i))
	}
	if err := small.replaceCatalog(fixtureCatalog(syms...), c.Now(), 0); err == nil || small.Status().Symbols != 0 {
		t.Fatal("partial oversized catalog", err)
	}
}
func TestL1BookTickerLiquidationAndReaderCap(t *testing.T) {
	e, c, k := testEngine(t)
	g := e.setConnected(0)
	b := e.setConnected(1)
	book := func(seq int, price string) string {
		return fmt.Sprintf(`{"e":"bookTicker","s":%q,"E":%d,"T":%d,"u":%d,"b":%q,"B":"2","a":"101","A":"3"}`, k.Symbol, c.Now().UnixMilli()-1, c.Now().UnixMilli()-2, seq, price)
	}
	feed(t, e, 1, b, "!bookTicker", book(10, "100"))
	c.Advance(time.Millisecond)
	feed(t, e, 1, b, "!bookTicker", book(9, "99"))
	if fieldValue(t, e.Read(k, Book, c.Now()), "b").Value.(domain.Decimal).String() != "100" {
		t.Fatal("older sequence")
	}
	c.Advance(time.Millisecond)
	feed(t, e, 1, b, "!bookTicker", book(11, "102"))
	if e.Read(k, Book, c.Now()).Quality != domain.QualityConflict {
		t.Fatal("crossed quote accepted")
	}
	ticker := fmt.Sprintf(`{"e":"24hrTicker","s":%q,"E":%d,"c":"100","P":"-1.2","h":"102","l":"98","v":"0","q":"0","n":0}`, k.Symbol, c.Now().UnixMilli()-1)
	feed(t, e, 0, g, "!ticker@arr", ticker)
	if e.Read(k, Ticker, c.Now()).Quality != domain.QualityKnown {
		t.Fatal("ticker rejected")
	}
	if e.Read(k, Liquidation, c.Now()).Quality == domain.QualityKnown {
		t.Fatal("silence became zero")
	}
	liq := func() string {
		return fmt.Sprintf(`{"e":"forceOrder","E":%d,"o":{"s":%q,"S":"SELL","q":"1","z":"1","ap":"100","T":%d}}`, c.Now().UnixMilli()-1, k.Symbol, c.Now().UnixMilli()-2)
	}
	feed(t, e, 0, g, "!forceOrder@arr", liq())
	feed(t, e, 0, g, "!forceOrder@arr", liq())
	v := e.Read(k, Liquidation, c.Now())
	if !v.Partial || len(v.Buckets) != 1 || v.Buckets[0].SellMessages != 1 {
		t.Fatal(v)
	}
	for i := 0; i < 20; i++ {
		c.Advance(time.Minute)
		feed(t, e, 0, g, "!forceOrder@arr", liq())
	}
	if v := e.Read(k, Liquidation, c.Now()); len(v.Buckets) != bucketCount {
		t.Fatal(v)
	}
	e.setDisconnected(0, g)
	g = e.setConnected(0)
	c.Advance(time.Second)
	feed(t, e, 0, g, "!forceOrder@arr", liq())
	if v := e.Read(k, Liquidation, c.Now()); len(v.Buckets) != 1 {
		t.Fatal("gap buckets reused", v)
	}
	var subs []*Subscription
	for i := 0; i < readerLimit; i++ {
		s, err := e.Subscribe(k, Mark)
		if err != nil {
			t.Fatal(err)
		}
		subs = append(subs, s)
	}
	if _, err := e.Subscribe(k, Mark); err == nil {
		t.Fatal("reader cap not enforced")
	}
	for _, s := range subs {
		s.Close()
	}
}
func TestL1ConcurrentReadersAndUpdates(t *testing.T) {
	e, c, k := testEngine(t)
	g := e.setConnected(0)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				s, err := e.Subscribe(k, Mark)
				if err != nil {
					t.Error(err)
					return
				}
				_ = e.Read(k, Mark, c.Now())
				s.Close()
			}
		}()
	}
	for j := 0; j < 100; j++ {
		c.Advance(time.Millisecond)
		feed(t, e, 0, g, "!markPrice@arr@1s", markRow(k.Symbol, c.Now().UnixMilli()-1, "1", "100"))
	}
	wg.Wait()
	if e.Status().Subscriptions != 0 {
		t.Fatal("subscription leak")
	}
}
func TestLiveSourceSharedConnectionsAndProtection(t *testing.T) {
	var marketConnections, publicConnections, restCalls atomic.Int32
	up := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/catalog":
			restCalls.Add(1)
			w.Write(fixtureCatalog("BTCUSDT"))
		case "/market":
			marketConnections.Add(1)
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			now := time.Now().UnixMilli()
			_ = c.WriteMessage(websocket.TextMessage, frame("!markPrice@arr@1s", markRow("BTCUSDT", now-10, "1", "100")))
			for {
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
			}
		case "/public":
			publicConnections.Add(1)
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer c.Close()
			now := time.Now().UnixMilli()
			_ = c.WriteMessage(websocket.TextMessage, frame("!bookTicker", fmt.Sprintf(`{"e":"bookTicker","s":"BTCUSDT","E":%d,"u":7,"b":"100","B":"1","a":"101","A":"1"}`, now-10)))
			for {
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
			}
		case "/blocked":
			w.Header().Set("Retry-After", "300")
			w.WriteHeader(429)
		}
	}))
	defer server.Close()
	s := binanceLiveSource()
	s.catalogURL = server.URL + "/catalog"
	s.urls = [2]string{"ws" + strings.TrimPrefix(server.URL, "http") + "/market", "ws" + strings.TrimPrefix(server.URL, "http") + "/public"}
	s.spacing = time.Millisecond
	e, _ := NewEngine(domain.RealClock{}, 512)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.run(ctx, s) }()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := e.Status()
		if st.Fresh[Mark] == 1 && st.Fresh[Book] == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st := e.Status(); st.Fresh[Mark] != 1 || st.Fresh[Book] != 1 {
		t.Fatal(st)
	}
	k := e.Instruments()[0]
	a, _ := e.Subscribe(k, Mark)
	b, _ := e.Subscribe(k, Mark)
	a.Close()
	b.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if marketConnections.Load() != 1 || publicConnections.Load() != 1 || restCalls.Load() != 1 || e.Status().Market.Connected || e.Status().Public.Connected {
		t.Fatal(e.Status())
	}
	s2 := binanceLiveSource()
	s2.catalogURL = server.URL + "/blocked"
	e2, _ := NewEngine(domain.RealClock{}, 512)
	if err := e2.run(context.Background(), s2); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatal(err)
	}
	if e2.Status().Market.Connections != 0 {
		t.Fatal("connected despite catalog protection")
	}
}
func TestL1JSONUnknownAndNoFuture(t *testing.T) {
	e, c, k := testEngine(t)
	g := e.setConnected(0)
	feed(t, e, 0, g, "!markPrice@arr@1s", markRow(k.Symbol, c.Now().Add(time.Second).UnixMilli(), "1", "100"))
	if v := e.Read(k, Mark, c.Now()); v.Quality == domain.QualityKnown {
		t.Fatal(v)
	}
	raw, _ := json.Marshal(e.Read(k, Mark, c.Now()))
	if strings.Contains(string(raw), "\"fields\"") {
		t.Fatal(string(raw))
	}
}

func TestLiveReconnectNewGeneration(t *testing.T) {
	e, err := NewEngine(domain.RealClock{}, 512)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.replaceCatalog(fixtureCatalog("BTCUSDT"), e.clock.Now(), 0); err != nil {
		t.Fatal(err)
	}
	var connections atomic.Int32
	up := websocket.Upgrader{}
	secondReady := make(chan struct{})
	sendSecond := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		n := connections.Add(1)
		if n == 1 {
			_ = c.WriteMessage(websocket.TextMessage, frame("!markPrice@arr@1s", markRow("BTCUSDT", time.Now().UnixMilli()-5, "1", "100")))
			return
		}
		if n == 2 {
			close(secondReady)
			<-sendSecond
		}
		_ = c.WriteMessage(websocket.TextMessage, frame("!markPrice@arr@1s", markRow("BTCUSDT", time.Now().UnixMilli()-5, "1", "101")))
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	s := binanceLiveSource()
	s.urls[0] = "ws" + strings.TrimPrefix(server.URL, "http")
	s.spacing = time.Millisecond
	s.initialBackoff = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.streamLoop(ctx, e, 0) }()
	select {
	case <-secondReady:
	case <-ctx.Done():
		t.Fatal("no reconnect")
	}
	k := e.Instruments()[0]
	if v := e.Read(k, Mark, e.clock.Now()); v.Quality == domain.QualityKnown {
		close(sendSecond)
		t.Fatal("previous generation visible", v)
	}
	close(sendSecond)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		v := e.Read(k, Mark, e.clock.Now())
		if v.Quality == domain.QualityKnown && v.Generation == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	v := e.Read(k, Mark, e.clock.Now())
	if v.Quality != domain.QualityKnown || v.Generation != 2 || fieldValue(t, v, "p").Value.(domain.Decimal).String() != "101" {
		t.Fatal(v)
	}
	cancel()
	<-done
	if st := e.Status(); st.Market.Connected || st.Market.Connections != 2 || st.Market.Disconnects != 2 {
		t.Fatal(st)
	}
}

func TestL1ProtectionFrameAndHTTP200Error(t *testing.T) {
	e, c, _ := testEngine(t)
	g := e.setConnected(0)
	if err := e.ingest(0, g, []byte(`{"code":-1003,"msg":"limited"}`), c.Now()); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"code":-1008}`)) }))
	defer srv.Close()
	s := binanceLiveSource()
	s.catalogURL = srv.URL
	if err := s.catalog(context.Background(), e); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatal(err)
	}
}
