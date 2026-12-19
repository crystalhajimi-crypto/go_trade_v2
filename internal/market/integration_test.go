package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

func TestIntegratedSharedRoutesRecoveryAndGlobalProtection(t *testing.T) {
	for _, lead := range []time.Duration{0, 578 * time.Millisecond} {
		t.Run(fmt.Sprintf("lead_%dms", lead.Milliseconds()), func(t *testing.T) { testIntegratedSharedRoutes(t, lead) })
	}
}

func testIntegratedSharedRoutes(t *testing.T, sourceLead time.Duration) {
	var connections [5]atomic.Int32
	var backfills, snapshots, protections atomic.Int32
	flowSockets := make(chan *websocket.Conn, 4)
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/catalog":
			_, _ = w.Write(fixtureCatalog("BTCUSDT", "ETHUSDT"))
			return
		case "/fapi/v1/klines":
			backfills.Add(1)
			end, err := strconv.ParseInt(r.URL.Query().Get("endTime"), 10, 64)
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			_, _ = w.Write([]byte("[" + fixtureBar(time.UnixMilli(end+1).Add(-time.Minute), "1") + "]"))
			return
		case "/fapi/v1/depth":
			snapshots.Add(1)
			_, _ = w.Write([]byte(fixtureDepth))
			return
		case "/fapi/v1/openInterest":
			protections.Add(1)
			w.Header().Set("X-MBX-USED-WEIGHT-1M", "300")
			_, _ = w.Write(fixtureStat(OpenInterest, "BTCUSDT", time.Now().UTC()))
			return
		}
		route, ok := map[string]int{"/market": 0, "/public": 1, "/target": 2, "/flow": 3, "/depth": 4}[r.URL.Path]
		if !ok {
			w.WriteHeader(404)
			return
		}
		connections[route].Add(1)
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		now := time.Now().UTC().Add(sourceLead)
		send := func(raw []byte) {
			if err := c.WriteMessage(websocket.TextMessage, raw); err != nil {
				t.Error(err)
			}
		}
		switch route {
		case 0:
			send(frame("!markPrice@arr@1s", markRow("BTCUSDT", now.UnixMilli()-1, "1", "100")))
			send(frame("!ticker@arr", fmt.Sprintf(`{"e":"24hrTicker","s":"BTCUSDT","E":%d,"c":"100","P":"-1.2","h":"102","l":"98","v":"0","q":"0","n":0}`, now.UnixMilli()-1)))
		case 1:
			send(frame("!bookTicker", fmt.Sprintf(`{"e":"bookTicker","s":"BTCUSDT","E":%d,"u":7,"b":"100","B":"1","a":"101","A":"1"}`, now.UnixMilli()-1)))
		case 2:
			send(wsBar("BTCUSDT", now.Truncate(time.Minute), now, false, "1"))
		case 3:
			// Test owns writes to this socket, so it controls reconnect evidence.
			select {
			case flowSockets <- c:
			default:
				t.Error("unexpected flow connection")
				return
			}
		case 4:
			send(depthFrame("BTCUSDT", 100, 101, 99, now, "[]", "[]"))
		}
		for {
			if _, _, err = c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()
	e, err := NewEngine(domain.RealClock{}, 512)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := e.EnableL2(1)
	if err != nil {
		t.Fatal(err)
	}
	l3, err := e.EnableL3(1)
	if err != nil {
		t.Fatal(err)
	}
	s := binanceLiveSource()
	ws := "ws" + strings.TrimPrefix(srv.URL, "http")
	s.catalogURL = srv.URL + "/catalog"
	s.l2RESTBase = srv.URL
	s.urls = [2]string{ws + "/market", ws + "/public"}
	s.l2WSBase = ws + "/target?streams="
	s.l3WSBases = [2]string{ws + "/flow?streams=", ws + "/depth?streams="}
	s.spacing, s.initialBackoff = time.Millisecond, 20*time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- e.run(ctx, s) }()
	// Ensure the mock engine is joined even on a failed assertion.
	joined := false
	defer func() {
		cancel()
		if !joined {
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Error("mock engine did not join")
			}
		}
	}()
	waitL2(t, func() bool { x := e.Status(); return x.Fresh[Mark] == 1 && x.Fresh[Ticker] == 1 && x.Fresh[Book] == 1 })
	var k domain.InstrumentKey
	for _, candidate := range e.Instruments() {
		if candidate.Symbol == "BTCUSDT" {
			k = candidate
		}
	}
	candle, err := l2.Subscribe(k, Candles)
	if err != nil {
		t.Fatal(err)
	}
	defer candle.Close()
	candle2, err := l2.Subscribe(k, Candles)
	if err != nil {
		t.Fatal(err)
	}
	defer candle2.Close()
	flow, err := l3.Subscribe(k, AggregateFlow)
	if err != nil {
		t.Fatal(err)
	}
	defer flow.Close()
	flow2, err := l3.Subscribe(k, AggregateFlow)
	if err != nil {
		t.Fatal(err)
	}
	defer flow2.Close()
	depth, err := l3.Subscribe(k, DepthBook)
	if err != nil {
		t.Fatal(err)
	}
	defer depth.Close()
	receiveFlow := func() *websocket.Conn {
		select {
		case c := <-flowSockets:
			return c
		case <-ctx.Done():
			t.Fatal("flow connection timeout")
			return nil
		}
	}
	fc := receiveFlow()
	if err := fc.WriteMessage(websocket.TextMessage, aggFrame(k.Symbol, 1, time.Now().UTC().Add(sourceLead), false, "1")); err != nil {
		t.Fatal(err)
	}
	waitL2(t, func() bool {
		now := e.clock.Now()
		return l2.Status().Connected && l2.ReadCandles(k, time.Minute, 1, now).Quality == domain.QualityKnown && l3.ReadFlow(k, now).Quality == domain.QualityKnown && l3.ReadDepth(k, 1, now).Quality == domain.QualityKnown
	})
	for i := range connections {
		if connections[i].Load() != 1 {
			t.Fatal("duplicated shared connection", i, connections[i].Load())
		}
	}
	if backfills.Load() != 1 || snapshots.Load() != 1 || e.Status().ReservedBytes != l2.Status().LogicalReservedBytes+l3.Status().LogicalReservedBytes+2*symbolReserve+5*clockRouteReserve || e.Status().ReservedBytes > e.Status().CacheBudgetBytes {
		t.Fatal("reservation/request counts", e.Status(), backfills.Load(), snapshots.Load())
	}
	if sourceLead > 0 {
		x := e.Status().ClockGate
		if x.DelayedBatches < 5 || x.MaxLeadMS < 500 || x.QueueOverflows != 0 || x.ExcessLeadRows != 0 {
			t.Fatal("five routes did not exercise bounded lead", x)
		}
	}
	candle2.Close()
	flow2.Close()
	if !l2.Status().Connected || !l3.Status().Flow.Connected {
		t.Fatal("reader release disconnected shared route")
	}
	oldGen := l3.Status().Flow.Generation
	_ = fc.Close()
	fc2 := receiveFlow()
	waitL2(t, func() bool { return l3.Status().Flow.Generation > oldGen })
	if l3.ReadFlow(k, e.clock.Now()).Quality == domain.QualityKnown {
		t.Fatal("old generation flow exposed")
	}
	if err := fc2.WriteMessage(websocket.TextMessage, aggFrame(k.Symbol, 4, time.Now().UTC().Add(sourceLead), false, "2")); err != nil {
		t.Fatal(err)
	}
	waitL2(t, func() bool { return l3.ReadFlow(k, e.clock.Now()).Quality == domain.QualityKnown })
	oi, err := l2.Subscribe(k, OpenInterest)
	if err != nil {
		t.Fatal(err)
	}
	defer oi.Close()
	select {
	case err := <-done:
		joined = true
		if !errors.Is(err, domain.ErrRateLimited) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("whole engine did not stop on statistics protection")
	}
	candle.Close()
	flow.Close()
	depth.Close()
	oi.Close()
	x, y, z := e.Status(), l2.Status(), l3.Status()
	if x.ClockQueueReservedBytes != 0 || x.Running || x.Market.Connected || x.Public.Connected || y.Connected || z.Flow.Connected || z.Depth.Connected || y.TargetCount != 0 || z.TargetCount != 0 || y.Subscriptions != 0 || z.Subscriptions != 0 || y.ProtectionStops != 1 || protections.Load() != 1 || x.Fresh[Mark] != 0 || x.Fresh[Book] != 0 {
		t.Fatal("unclean protection stop", x, y, z)
	}
}

// Use the same closed minute through independent JSON REST and CSV archive
// parsing. Evidence availability stays source-specific and is never backdated.
func TestIntegratedHistoricalAndLiveClosedCandleAgreement(t *testing.T) {
	at := histDay
	observed := at.Add(2 * time.Minute)
	raw := fixtureBar(at, "1")
	live, err := parseBackfill([]byte("["+raw+"]"), at, at.Add(time.Minute-time.Millisecond), observed, observed)
	if err != nil || len(live) != 1 {
		t.Fatal(err, live)
	}

	q := histRequest(HistoryTradeKlines)
	var csv strings.Builder
	csv.WriteString(histHeader)
	for i := 0; i < 1440; i++ {
		var v []any
		dec := json.NewDecoder(strings.NewReader(fixtureBar(at.Add(time.Duration(i)*time.Minute), "1")))
		dec.UseNumber()
		if err := dec.Decode(&v); err != nil {
			t.Fatal(err)
		}
		fields := make([]string, len(v))
		for j, x := range v {
			fields[j] = fmt.Sprint(x)
		}
		csv.WriteString(strings.Join(fields, ",") + "\n")
	}
	h, _, _ := histServe(t, q, histFile(t, q, csv.String()), nil)
	compared := false
	report, err := h.Read(context.Background(), q, func(_ context.Context, c HistoryChunk) error {
		for _, row := range c.Rows {
			hist := row.TradeCandle
			if hist == nil || !hist.OpenTime.Equal(at) {
				continue
			}
			compared = true
			if !reflect.DeepEqual(live[0].Data, hist.Data) || !live[0].CloseTime.Equal(hist.CloseTime) || !live[0].Closed || !hist.Closed || live[0].Source == hist.Source {
				t.Fatal(live[0], hist)
			}
			if row.Times.AvailableBy(observed) || !row.Times.AvailableBy(h.clock.Now()) || !live[0].Times.AvailableBy(observed) {
				t.Fatal("backdated evidence", live[0].Times, row.Times)
			}
		}
		return nil
	})
	if err != nil || !compared || report.Status != "complete" || !report.TempClean {
		t.Fatal(err, compared, report)
	}

}

func TestNetworkLeaseExclusiveAndNonDestructive(t *testing.T) {
	parent := t.TempDir()
	a, err := AcquireNetworkLease(parent)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if b, err := AcquireNetworkLease(parent); !errors.Is(err, domain.ErrNotReady) {
		if b != nil {
			b.Close()
		}
		t.Fatal("second owner", err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	b, err := AcquireNetworkLease(parent)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(parent, networkWorkspace, "owner.lock")
	if err := os.WriteFile(file, []byte("not owned"), 0600); err != nil {
		t.Fatal(err)
	}
	if c, err := AcquireNetworkLease(parent); err == nil {
		c.Close()
		t.Fatal("accepted unrelated file")
	}
	if x, err := os.ReadFile(file); err != nil || string(x) != "not owned" {
		t.Fatal(string(x), err)
	}
}

// A bounded synthetic update sweep is not a 24h network/resource soak.
// Check retained cardinality and logical reservation independently of heap.
func TestIntegratedBoundedUniverseSweep(t *testing.T) {
	clock, err := domain.NewManualClock(time.UnixMilli(testEpoch))
	if err != nil {
		t.Fatal(err)
	}
	e, err := NewEngine(clock, 512)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := e.EnableL2(4)
	if err != nil {
		t.Fatal(err)
	}
	l3, err := e.EnableL3(4)
	if err != nil {
		t.Fatal(err)
	}
	symbols := make([]string, 825)
	for i := range symbols {
		symbols[i] = fmt.Sprintf("TEST%04dUSDT", i)
	}
	if err := e.replaceCatalog(fixtureCatalog(symbols...), clock.Now(), 0); err != nil {
		t.Fatal(err)
	}
	base := e.Status().ReservedBytes
	g := e.setConnected(0)
	var candles []*L2Subscription
	var flows []*L3Subscription
	for _, k := range e.Instruments()[:4] {
		b, err := l2.Subscribe(k, Candles)
		if err != nil {
			t.Fatal(err)
		}
		candles = append(candles, b)
		defer b.Close()
		f, err := l3.Subscribe(k, AggregateFlow)
		if err != nil {
			t.Fatal(err)
		}
		flows = append(flows, f)
		defer f.Close()
	}
	for sweep := 0; sweep < 40; sweep++ {
		_ = clock.Advance(time.Second)
		rows := make([]string, len(symbols))
		for i, sym := range symbols {
			rows[i] = markRow(sym, clock.Now().UnixMilli()-1, "1", "100")
		}
		feed(t, e, 0, g, "!markPrice@arr@1s", "["+strings.Join(rows, ",")+"]")
		if st := e.Status(); st.Symbols != 825 || st.Fresh[Mark] != 825 || st.ReservedBytes != base || st.ReservedBytes > st.CacheBudgetBytes || st.AcceptedByDataset[Mark] != uint64((sweep+1)*825) {
			t.Fatal(sweep, st)
		}
	}
	for _, b := range candles {
		b.Close()
	}
	for _, f := range flows {
		f.Close()
	}
	e.setDisconnected(0, g)
	if e.Status().Fresh[Mark] != 0 || l2.Status().TargetCount != 0 || l3.Status().TargetCount != 0 || e.Status().ReservedBytes != base {
		t.Fatal(e.Status(), l2.Status(), l3.Status())
	}
	t.Logf("33000 synthetic mark rows, 825 retained symbols, %d logical bytes including four L2/L3 target reservations", base)
}

// Run the same test binary as a second OS process to exercise the actual
// kernel lock, not a process-local mutex.
func TestNetworkLeaseProcess(t *testing.T) {
	if parent := os.Getenv("GOTRADE_TEST_NETWORK_LEASE_CHILD"); parent != "" {
		l, err := AcquireNetworkLease(parent)
		if l != nil {
			l.Close()
		}
		if !errors.Is(err, domain.ErrNotReady) {
			t.Fatal("child acquired held lease", err)
		}
		return
	}
	parent := t.TempDir()
	l, err := AcquireNetworkLease(parent)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNetworkLeaseProcess$")
	cmd.Env = append(os.Environ(), "GOTRADE_TEST_NETWORK_LEASE_CHILD="+parent)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatal(err, string(output))
	}
}
