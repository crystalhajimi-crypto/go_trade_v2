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

func TestClockGateSourceTimes(t *testing.T) {
	var g clockGate
	at := time.UnixMilli(testEpoch)
	future := at.Add(578 * time.Millisecond)
	far := at.Add(3 * time.Second)
	// A planned next funding timestamp is not a source event.
	mark := strings.Replace(markRow("BTCUSDT", future.UnixMilli(), "1", "100"), `"T":0`, fmt.Sprintf(`"T":%d`, at.Add(8*time.Hour).UnixMilli()), 1)
	raw := frame("!markPrice@arr@1s", "["+mark+","+markRow("ETHUSDT", far.UnixMilli(), "1", "100")+","+markRow("CM", far.UnixMilli(), "2", "100")+"]")
	due, err := g.frameDue(raw, at)
	if err != nil || !due.Equal(future) || g.status().ExcessLeadRows != 1 || g.status().MaxLeadMS != 3000 {
		t.Fatal(due, err, g.status())
	}
	// Book transaction time (also E fallback) and ticker window boundary.
	for _, raw := range [][]byte{
		frame("!bookTicker", fmt.Sprintf(`{"E":%d,"T":%d}`, at.UnixMilli(), future.UnixMilli())),
		frame("!ticker@arr", fmt.Sprintf(`[{"E":%d,"C":%d}]`, at.UnixMilli(), future.UnixMilli())),
		wsBar("BTCUSDT", at.Truncate(time.Minute), future, false, "1"),
		aggFrame("BTCUSDT", 1, future, false, "1"),
		depthFrame("BTCUSDT", 100, 101, 99, future, "[]", "[]"),
	} {
		due, err := g.frameDue(raw, at)
		if err != nil || !due.Equal(future) {
			t.Fatal(string(raw), due, err)
		}
	}
	normal := wsBar("BTCUSDT", at.Truncate(time.Minute), at, false, "1")
	if due, err := g.frameDue(normal, at); err != nil || !due.Equal(at) {
		t.Fatal("scheduled open candle end caused delay", due, err)
	}
	if _, err := g.frameDue([]byte(`{"code":-1003}`), at); !errors.Is(err, domain.ErrRateLimited) {
		t.Fatal("protection hidden by clock gate", err)
	}
	if due := g.statisticsDue(OpenInterest, fixtureStat(OpenInterest, "BTCUSDT", future), at); !due.Equal(future) {
		t.Fatal(due)
	}
}

func TestClockGateL1NoPrematureOrBackdatedPublication(t *testing.T) {
	e, c, k := testEngine(t)
	g := e.setConnected(0)
	received := c.Now()
	event := received.Add(578 * time.Millisecond)
	raw := frame("!markPrice@arr@1s", markRow(k.Symbol, event.UnixMilli(), "1", "100"))
	if err := e.ingest(0, g, raw, received); err != nil {
		t.Fatal(err)
	}
	if v := e.Read(k, Mark, c.Now()); v.Quality == domain.QualityKnown {
		t.Fatal("published before source time", v)
	}
	_ = c.Advance(time.Second)
	if err := e.ingest(0, g, raw, received); err != nil {
		t.Fatal(err)
	}
	v := e.Read(k, Mark, c.Now())
	o, _ := v.Times.ObservedAt.Time()
	a, _ := v.Times.AvailableAt.Time()
	s, _ := v.Times.SourceTime.Time()
	if v.Quality != domain.QualityKnown || !o.Equal(received) || !s.Equal(event) || !a.Equal(c.Now()) || a.Before(s) {
		t.Fatal("raw evidence or actual availability lost", v)
	}
	if e.Read(k, Mark, event).Quality == domain.QualityKnown {
		t.Fatal("retroactive publication before processing")
	}
	// Waiting arbitrarily long must not validate an excessive lead at receipt.
	bad := frame("!markPrice@arr@1s", markRow(k.Symbol, received.Add(3*time.Second).UnixMilli(), "1", "101"))
	_ = c.Advance(3 * time.Second)
	if err := e.ingest(0, g, bad, received); err != nil {
		t.Fatal(err)
	}
	if e.Read(k, Mark, c.Now()).Quality == domain.QualityKnown {
		t.Fatal("excess lead admitted")
	}
}

func TestClockGateL2AndStatisticsPreserveActualReceipt(t *testing.T) {
	_, l, c, k, _ := setupL2(t, Candles, OpenInterest)
	l.connected, l.generation = true, 1
	received := c.Now()
	event := received.Add(578 * time.Millisecond)
	raw := wsBar(k.Symbol, received.Truncate(time.Minute), event, false, "1")
	_ = c.Advance(time.Second)
	if err := l.ingestKline(raw, l.streamEpoch, l.generation, received); err != nil {
		t.Fatal(err)
	}
	v := l.ReadOpenCandle(k, c.Now())
	if v.Quality != domain.QualityKnown || v.Candle == nil {
		t.Fatal(v)
	}
	o, _ := v.Candle.Times.ObservedAt.Time()
	a, _ := v.Candle.Times.AvailableAt.Time()
	if !o.Equal(received) || !a.Equal(c.Now()) || l.ReadOpenCandle(k, event).Quality == domain.QualityKnown {
		t.Fatal(v)
	}
	statRaw := fixtureStat(OpenInterest, k.Symbol, event)
	rows, err := parseStats(OpenInterest, l.targets[k.Symbol].token.contract, statRaw, received, c.Now())
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	o, _ = rows[0].Times.ObservedAt.Time()
	a, _ = rows[0].Times.AvailableAt.Time()
	if !o.Equal(received) || !a.Equal(c.Now()) {
		t.Fatal(rows)
	}
	if _, err := parseStats(OpenInterest, l.targets[k.Symbol].token.contract, statRaw, received, received); err == nil {
		t.Fatal("future REST stats")
	}
	// Future Kline closure remains invalid even if received source lead is tolerated.
	if err := l.ingestKline(wsBar(k.Symbol, received.Truncate(time.Minute), event, true, "1"), l.streamEpoch, l.generation, received); err != nil {
		t.Fatal(err)
	}
	if l.rejected != 1 {
		t.Fatal("premature candle closed", l.Status())
	}
}

func TestClockGateL3PreservesSequenceAndReceipt(t *testing.T) {
	for _, d := range []Dataset{AggregateFlow, DepthBook} {
		t.Run(string(d), func(t *testing.T) {
			_, l, c, k, _, r := setupL3(t, d)
			received := c.Now()
			event := received.Add(578 * time.Millisecond)
			_ = c.Advance(time.Second)
			raw := aggFrame(k.Symbol, 7, event, false, "1")
			if d == DepthBook {
				raw = depthFrame(k.Symbol, 100, 101, 99, event, "[]", "[]")
			}
			if err := l.ingest(r, l.routes[r].epoch, l.routes[r].Generation, raw, received); err != nil {
				t.Fatal(err)
			}
			var o, a domain.Timestamp
			if d == AggregateFlow {
				v := l.ReadFlow(k, c.Now())
				if v.Quality != domain.QualityKnown || l.ReadFlow(k, event).Quality == domain.QualityKnown {
					t.Fatal(v)
				}
				o, a = v.ObservedAt, v.AvailableAt
			} else {
				j := l.nextDepthJob()
				if j == nil {
					t.Fatal("no depth repair scheduled")
				}
				b, err := parseDepthSnapshot([]byte(fixtureDepth), k.Symbol)
				if err != nil {
					t.Fatal(err)
				}
				j.cache.pending = b
				if !j.cache.bridge(c.Now()) {
					t.Fatal("bridge")
				}
				v := l.ReadDepth(k, 1, c.Now())
				if v.Quality != domain.QualityKnown || l.ReadDepth(k, 1, event).Quality == domain.QualityKnown {
					t.Fatal(v)
				}
				o, a = v.ObservedAt, v.AvailableAt
			}
			ot, _ := o.Time()
			av, _ := a.Time()
			if !ot.Equal(received) || !av.Equal(c.Now()) {
				t.Fatal(ot, av)
			}
			// Sequence gap / excessive future event still invalidates the data.
			if d == AggregateFlow {
				raw = aggFrame(k.Symbol, 8, received.Add(3*time.Second), false, "1")
			} else {
				raw = depthFrame(k.Symbol, 102, 103, 101, received.Add(3*time.Second), "[]", "[]")
			}
			_ = c.Advance(3 * time.Second)
			if err := l.ingest(r, l.routes[r].epoch, l.routes[r].Generation, raw, received); err != nil {
				t.Fatal(err)
			}
			if l.routes[r].Rejected != 1 {
				t.Fatal("excess source lead", l.Status())
			}
		})
	}
}

func mockClockSocket(t *testing.T, write func(*websocket.Conn)) (*websocket.Conn, func()) {
	t.Helper()
	up := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		write(c)
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		server.Close()
		t.Fatal(err)
	}
	c.SetReadLimit(maxBody)
	return c, func() { c.Close(); server.Close() }
}

func TestClockGateActualSocketOrderedDelayAndCancellation(t *testing.T) {
	var g clockGate
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, closeSocket := mockClockSocket(t, func(c *websocket.Conn) {
		at := time.Now().UTC().Add(300 * time.Millisecond)
		for _, a := range []int64{1, 2} {
			if err := c.WriteMessage(websocket.TextMessage, aggFrame("BTCUSDT", a, at, false, "1")); err != nil {
				return
			}
		}
	})
	defer closeSocket()
	var ids []int64
	_, err := g.readStream(ctx, domain.RealClock{}, c, time.Second, func(raw []byte, observed time.Time) error {
		v, _ := decode(raw)
		row, _ := lookup(v, "data")
		at, _ := atMS(row, "E")
		id, _ := l3ID(row, "a")
		if !observed.Before(at) || time.Now().UTC().Before(at) {
			t.Error("raw receive timestamp rewritten or publication too soon", observed, at, time.Now())
		}
		ids = append(ids, id)
		if len(ids) == 2 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) || len(ids) != 2 || ids[0] != 1 || ids[1] != 2 || g.status().DelayedBatches == 0 {
		t.Fatal(err, ids, g.status())
	}
}

func TestClockGateProtectionInterruptsDelayedFrame(t *testing.T) {
	var g clockGate
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, closeSocket := mockClockSocket(t, func(c *websocket.Conn) {
		_ = c.WriteMessage(websocket.TextMessage, aggFrame("BTCUSDT", 1, time.Now().UTC().Add(time.Second), false, "1"))
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"code":-1003}`))
	})
	defer closeSocket()
	_, err := g.readStream(ctx, domain.RealClock{}, c, time.Second, func([]byte, time.Time) error {
		t.Error("delayed frame published after protection")
		return nil
	})
	if !errors.Is(err, domain.ErrRateLimited) {
		t.Fatal(err)
	}
}

func TestClockGateWallRegressionAndBudgetFailClosed(t *testing.T) {
	var g clockGate
	c, _ := domain.NewManualClock(time.UnixMilli(testEpoch))
	if err := g.waitUntil(context.Background(), c, c.Now().Add(time.Millisecond), c.Now(), time.Now().Add(time.Second)); !errors.Is(err, domain.ErrConflict) {
		t.Fatal(err)
	}
	e, err := NewEngine(c, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.run(context.Background(), &liveSource{}); err == nil || !strings.Contains(err.Error(), "budget") || e.Status().Running {
		t.Fatal("unexpected network or missing budget guard", err)
	}
}

// Saturating the FIFO drops the entire generation, not one delta in the middle.
// Hold the processor deliberately so capacity behavior is deterministic.
func TestClockGateQueueOverflowFailsClosed(t *testing.T) {
	var g clockGate
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	c, closeSocket := mockClockSocket(t, func(c *websocket.Conn) {
		raw := aggFrame("BTCUSDT", 1, time.Now().UTC(), false, "1")
		for i := 0; i < clockQueueCount+2; i++ {
			if c.WriteMessage(websocket.TextMessage, raw) != nil {
				return
			}
		}
	})
	defer closeSocket()
	_, err := g.readStream(ctx, domain.RealClock{}, c, 5*time.Second, func([]byte, time.Time) error {
		deadline := time.Now().Add(5 * time.Second)
		for g.status().QueueOverflows == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		return nil
	})
	s := g.status()
	if !errors.Is(err, errClockQueue) || s.QueueOverflows != 1 || s.PeakRouteFrames != clockQueueCount || s.PeakRouteBytes > clockQueueBytes {
		t.Fatal(err, s)
	}
}
