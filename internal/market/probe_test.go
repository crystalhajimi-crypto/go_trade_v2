package market

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func mustDecode(t *testing.T, s string) any {
	t.Helper()
	v, e := decode([]byte(s))
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func get(t *testing.T, id string) Capability {
	t.Helper()
	cs, e := Plan("BTCUSDT", "2024-01-01")
	if e != nil {
		t.Fatal(e)
	}
	for _, c := range cs {
		if c.ID == id {
			return c
		}
	}
	t.Fatalf("missing %s", id)
	return Capability{}
}
func TestPlanNoNetwork(t *testing.T) {
	r, e := Run(context.Background(), Options{Scope: "all", Symbol: "BTCUSDT", ArchiveDate: "2024-01-01", Window: time.Second})
	if e != nil || r.Live || len(r.Results) != 30 {
		t.Fatalf("unexpected plan %d %v", len(r.Results), e)
	}
	for _, v := range r.Results {
		if v.Status != "not_run" || v.ObservedAt != nil {
			t.Fatalf("plan pretends observed: %+v", v)
		}
	}
	if _, e = Plan("../bad", "2024-01-01"); e == nil {
		t.Fatal("unsafe symbol")
	}
	if _, e = Select(nil, "rest", "unknown"); e == nil {
		t.Fatal("empty selection accepted")
	}
}
func TestExactFields(t *testing.T) {
	fields := []Field{dec("x", "measurement", "unit"), optional(dec("y", "optional", "unit")), ms("ts", "source time"), field("b", "flag", "boolean", "")}
	s, ok := sampleFields(mustDecode(t, `{"x":"12345678901234567890.00000001","ts":1700000000000,"b":false}`), fields)
	if !ok || s[0].Status != "observed" || s[1].Status != "missing" || s[1].Value != nil || s[3].Value != false {
		t.Fatalf("%+v", s)
	}
	b, _ := json.Marshal(s[0].Value)
	if string(b) != `"12345678901234567890.00000001"` {
		t.Fatalf("precision lost %s", b)
	}
	for _, raw := range []string{`{"x":null,"ts":1700000000000,"b":false}`, `{"x":"1e-5","ts":1700000000000,"b":false}`, `{"x":"0","ts":1700000000,"b":false}`, `{"x":"0","ts":1700000000000000,"b":false}`} {
		if _, ok := sampleFields(mustDecode(t, raw), fields); ok {
			t.Fatalf("accepted %s", raw)
		}
	}
	s, ok = sampleFields(mustDecode(t, `{"x":"0","ts":1700000000000,"b":false}`), fields)
	if !ok || s[0].Status != "observed" {
		t.Fatal("real zero lost")
	}
	if _, e := decode([]byte(`{} {}`)); e == nil {
		t.Fatal("accepted trailing JSON")
	}
}
func TestMixedStreamsAndPartialArrays(t *testing.T) {
	r := newRunner(time.Second)
	defer r.client.CloseIdleConnections()
	res := Result{Capability: get(t, "mark_stream")}
	row := func(symbol, st string) string {
		return `{"e":"markPriceUpdate","E":1700000000000,"s":"` + symbol + `","p":"100.01","i":"99.99","r":"0","T":1700001000000` + st + `}`
	}
	r.observeWS(&res, mustDecode(t, "["+row("BTCUSDT", `,"st":1`)+","+row("BTCUSD_PERP", `,"st":2`)+","+row("SOMETHINGUSDT", "")+"]"))
	r.catalog["ETHUSDT"] = true
	r.observeWS(&res, mustDecode(t, "["+row("ETHUSDT", "")+"]"))
	if res.Rows != 4 || res.UMRows != 2 || res.CMRows != 1 || res.UnknownRows != 1 || res.UniqueSymbols != 2 || res.CatalogMatches != 1 || res.InvalidRows != 0 {
		t.Fatalf("%+v", res)
	}
	if res.SampleSymbol != "BTCUSDT" || res.SampleMarket != "um_explicit" {
		t.Fatalf("bad sample identity %+v", res)
	}
}
func TestHTTPProbe(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
		header     string
		want       string
		stop       bool
	}{
		{"success", `{"serverTime":1700000000000}`, 200, "1", "sample_valid", false},
		{"schema", `{"serverTime":null}`, 200, "1", "schema_mismatch", false},
		{"api_error", `{"code":-1003,"msg":"too many"}`, 200, "1", "api_error", true},
		{"limited", `{}`, 429, "", "blocked", true},
		{"high_weight", `{"serverTime":1700000000000}`, 200, "300", "sample_valid", true},
		{"oversize", strings.Repeat("a", maxBody+1), 200, "", "response_limit", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
				if q.Method != "GET" || q.Header.Get("X-MBX-APIKEY") != "" {
					t.Error("unexpected request")
				}
				w.Header().Set("X-MBX-USED-WEIGHT-1M", tc.header)
				w.Header().Set("Retry-After", "60")
				w.WriteHeader(tc.status)
				w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			r := newRunner(time.Second)
			defer r.client.CloseIdleConnections()
			res := Result{Capability: get(t, "server_time")}
			res.Route = srv.URL
			stop := r.httpProbe(context.Background(), &res)
			if res.Status != tc.want || (stop != "") != tc.stop || res.HTTPStatus != tc.status {
				t.Fatalf("%+v stop=%s", res, stop)
			}
		})
	}
}
func TestArchiveOnlySidecar(t *testing.T) {
	c := get(t, "archive_klines")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(strings.Repeat("a", 64) + "  BTCUSDT-1m-2024-01-01.zip\n"))
	}))
	defer srv.Close()
	r := newRunner(time.Second)
	defer r.client.CloseIdleConnections()
	res := Result{Capability: c}
	res.Route = srv.URL
	if stop := r.httpProbe(context.Background(), &res); stop != "" || res.Status != "checksum_observed" || len(res.Checksum) != 64 {
		t.Fatalf("%+v %s", res, stop)
	}
	if len((Report{Results: []Result{res}}).SuccessfulSamples()) != 0 {
		t.Fatal("sidecar classified as validated archive")
	}
}
func TestWSCombinedAndSilence(t *testing.T) {
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		conn, e := up.Upgrade(w, q, nil)
		if e != nil {
			return
		}
		defer conn.Close()
		if e = conn.WriteMessage(websocket.TextMessage, []byte(`{"stream":"!markPrice@arr@1s","data":[{"e":"markPriceUpdate","E":1700000000000,"s":"BTCUSDT","p":"100","i":"99","st":1}]}`)); e != nil {
			return
		}
		time.Sleep(1200 * time.Millisecond)
	}))
	defer srv.Close()
	r := newRunner(time.Second)
	defer r.client.CloseIdleConnections()
	m := Result{Capability: get(t, "mark_stream")}
	m.Route = "ws" + strings.TrimPrefix(srv.URL, "http")
	q := Result{Capability: get(t, "contract_stream")}
	q.Route = m.Route
	if reason := r.wsProbe(context.Background(), []*Result{&m, &q}); reason != "" {
		t.Fatal(reason)
	}
	if m.Status != "sample_valid" || q.Status != "no_sample" || m.UniqueSymbols != 1 {
		t.Fatalf("mark=%+v quiet=%+v", m, q)
	}
}
func TestPaceCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := newRunner(time.Second)
	defer r.client.CloseIdleConnections()
	res := Result{Capability: get(t, "server_time")}
	if r.httpProbe(ctx, &res) != "canceled" || res.Status != "canceled" {
		t.Fatal(res)
	}
}

func TestExchangeCatalogAndFilters(t *testing.T) {
	c := get(t, "exchange_info")
	payload := `{"rateLimits":[{"rateLimitType":"REQUEST_WEIGHT","interval":"MINUTE","intervalNum":1,"limit":2400}],"symbols":[{"symbol":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT","marginAsset":"USDT","onboardDate":1700000000000,"deliveryDate":4133404800000,"filters":[{"filterType":"LOT_SIZE","stepSize":"0.001","minQty":"0.001"},{"filterType":"PRICE_FILTER","tickSize":"0.10"}]}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) { w.Write([]byte(payload)) }))
	defer srv.Close()
	r := newRunner(time.Second)
	defer r.client.CloseIdleConnections()
	res := Result{Capability: c}
	res.Route = srv.URL
	if stop := r.httpProbe(context.Background(), &res); stop != "" || res.Status != "sample_valid" || !r.catalogKnown || !r.catalog["BTCUSDT"] || len(res.RateLimits) != 1 || res.RateLimits[0].Limit != 2400 || res.SampleObservedAt == nil {
		t.Fatalf("%+v %s", res, stop)
	}
	for _, f := range res.Sample {
		if f.Path == "filters.PRICE_FILTER.tickSize" {
			b, _ := json.Marshal(f.Value)
			if string(b) != `"0.1"` {
				t.Fatal("wrong filter mapping", string(b))
			}
		}
	}
	v := mustDecode(t, `{"filters":[{"filterType":"LOT_SIZE","stepSize":"1"},{"filterType":"LOT_SIZE","stepSize":"2"}]}`)
	if _, ok := lookup(v, "filters.LOT_SIZE.stepSize"); ok {
		t.Fatal("duplicate filter must not be silently selected")
	}
}

func TestOptionalFundingTimestampZeroIsUnknown(t *testing.T) {
	c := get(t, "mark_stream")
	r := newRunner(time.Second)
	defer r.client.CloseIdleConnections()
	res := Result{Capability: c}
	r.observeWS(&res, mustDecode(t, `[{"e":"markPriceUpdate","s":"BTCUSDT","st":1,"E":1700000000000,"p":"100","i":"100","r":"0","T":0}]`))
	if res.ValidRows != 1 || res.InvalidRows != 0 || res.FieldCounts["T"].ZeroTimestampMissing != 1 || res.FieldCounts["r"].Observed != 1 {
		t.Fatalf("%+v", res)
	}
	for _, f := range res.Sample {
		if f.Path == "T" && (f.Status != "missing" || f.Value != nil || f.Reason != "source_zero_timestamp") {
			t.Fatalf("%+v", f)
		}
	}
	r.observeWS(&res, mustDecode(t, `[{"e":"markPriceUpdate","s":"BTCUSDT","st":1,"E":0,"p":"100","i":"100","r":"0","T":0}]`))
	if res.InvalidRows != 1 || res.FieldCounts["E"].Invalid != 1 || len(res.InvalidSample) == 0 {
		t.Fatalf("mandatory time incorrectly accepted: %+v", res)
	}
}
