package market

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

var histDay = time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

const histHeader = "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n"

func histBar(t time.Time) string {
	return fmt.Sprintf("%d,100.010000000000000001,105,99,101,2.1,%d,210.21,3,1.1,110.11,0\n", t.UnixMilli(), t.Add(time.Minute-time.Millisecond).UnixMilli())
}
func histRequest(d HistoryDataset) HistoryRequest {
	return HistoryRequest{Dataset: d, Symbol: "BTCUSDT", Source: HistoryArchive, Start: histDay, End: histDay.Add(24 * time.Hour)}
}
func histClock(t *testing.T) *domain.ManualClock {
	t.Helper()
	c, e := domain.NewManualClock(histDay.Add(72 * time.Hour))
	if e != nil {
		t.Fatal(e)
	}
	return c
}
func histZIP(t *testing.T, name, content string, method uint16) []byte {
	t.Helper()
	var b bytes.Buffer
	zw := zip.NewWriter(&b)
	f, err := zw.CreateHeader(&zip.FileHeader{Name: name, Method: method})
	if err != nil {
		t.Fatal(err)
	}
	if _, e := io.WriteString(f, content); e != nil {
		t.Fatal(e)
	}
	if e := zw.Close(); e != nil {
		t.Fatal(e)
	}
	return b.Bytes()
}
func histServe(t *testing.T, q HistoryRequest, raw []byte, handler func(http.ResponseWriter, *http.Request) bool) (*HistoryReader, *httptest.Server, *atomic.Int64) {
	t.Helper()
	c := histClock(t)
	parts, e := PlanHistory(q, c.Now())
	if e != nil {
		t.Fatal(e)
	}
	p := parts[0]
	count := &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		if handler != nil && handler(w, r) {
			return
		}
		switch archiveBase + r.URL.Path {
		case p.ChecksumURL:
			fmt.Fprintf(w, "%x  %s\n", sha256.Sum256(raw), path.Base(p.URL))
		case p.URL:
			_, _ = w.Write(raw)
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)
	h, e := NewHistoryReader(t.TempDir(), 4, c)
	if e != nil {
		t.Fatal(e)
	}
	h.network.archiveBase = srv.URL
	h.network.archiveClient = srv.Client()
	h.network.source.spacing = time.Millisecond
	h.network.rate = 0
	return h, srv, count
}
func histFile(t *testing.T, q HistoryRequest, content string) []byte {
	t.Helper()
	p, e := PlanHistory(q, histClock(t).Now())
	if e != nil {
		t.Fatal(e)
	}
	return histZIP(t, strings.TrimSuffix(path.Base(p[0].URL), ".zip")+".csv", content, zip.Deflate)
}
func noHistoryScratch(t *testing.T, h *HistoryReader) {
	t.Helper()
	if _, e := os.Stat(filepath.Join(h.root, historyWorkspace, historyPartFile)); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("scratch not removed", e)
	}
}
func TestHistoryPlanAndDryRun(t *testing.T) {
	c := histClock(t)
	q := histRequest(HistoryTradeKlines)
	q.Start = q.Start.Add(23 * time.Hour)
	q.End = q.End.Add(time.Minute)
	p, e := PlanHistory(q, c.Now())
	if e != nil || len(p) != 2 || p[0].URL != "https://data.binance.vision/data/futures/um/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2026-12-14.zip" || p[1].End.Sub(p[1].Start) != time.Minute {
		t.Fatal(p, e)
	}
	for _, d := range []HistoryDataset{HistoryMarkKlines, HistoryIndexKlines, HistoryAggTrades} {
		q.Dataset = d
		p, e = PlanHistory(q, c.Now())
		if e != nil || !strings.Contains(p[0].URL, "/"+historyFolder(d)+"/") {
			t.Fatal(p, e)
		}
		if d == HistoryAggTrades && !strings.HasSuffix(p[0].URL, "BTCUSDT-aggTrades-2026-12-14.zip") {
			t.Fatal(p)
		}
	}
	q = histRequest(HistoryTradeKlines)
	dir := filepath.Join(t.TempDir(), "not-created")
	h, _ := NewHistoryReader(dir, 2048, c)
	r, e := h.Plan(q)
	if e != nil || r.Status != "not_run" || r.Requests != 0 || r.TempBudgetBytes != 2048<<20 {
		t.Fatal(r, e)
	}
	if _, e = os.Stat(dir); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("dry plan created files", e)
	}
	for _, v := range []HistoryRequest{{Dataset: "depth", Source: HistoryArchive, Symbol: "BTCUSDT", Start: q.Start, End: q.End}, {Dataset: HistoryAggTrades, Source: HistoryREST, Symbol: "BTCUSDT", Start: q.Start, End: q.End}, {Dataset: q.Dataset, Source: q.Source, Symbol: "../x", Start: q.Start, End: q.End}, {Dataset: q.Dataset, Source: q.Source, Symbol: q.Symbol, Start: q.Start, End: c.Now().Add(time.Minute)}} {
		if _, e = PlanHistory(v, c.Now()); e == nil {
			t.Fatal("invalid request accepted", v)
		}
	}
}
func TestHistoryArchiveCompleteAndAvailability(t *testing.T) {
	q := histRequest(HistoryTradeKlines)
	var csv strings.Builder
	csv.WriteString(histHeader)
	for i := 0; i < 1440; i++ {
		csv.WriteString(histBar(histDay.Add(time.Duration(i) * time.Minute)))
	}
	raw := histFile(t, q, csv.String())
	h, _, n := histServe(t, q, raw, nil)
	var sizes []int
	r, e := h.Read(context.Background(), q, func(_ context.Context, c HistoryChunk) error {
		sizes = append(sizes, len(c.Rows))
		if c.PartStatus != "complete" || c.SHA256 == "" {
			t.Fatal(c)
		}
		for _, row := range c.Rows {
			if row.TradeCandle == nil || row.TradeCandle.Data.Open.String() != "100.010000000000000001" || row.PriceBar != nil || !row.Times.AvailableBy(h.clock.Now()) || row.Times.AvailableBy(histDay.Add(24*time.Hour)) {
				t.Fatal(row)
			}
			if _, known := row.Times.SourceTime.Time(); known {
				t.Fatal("fabricated publication", row)
			}
		}
		return nil
	})
	if e != nil || r.Status != "complete" || r.Rows != 1440 || fmt.Sprint(sizes) != "[512 512 416]" || n.Load() != 2 || !r.TempClean || len(r.Parts) != 1 {
		t.Fatal(r, e, sizes)
	}
	p := r.Parts[0]
	if !p.ChecksumVerified || !p.CRCVerified || p.Rows != 1440 || p.SourceRows != 1440 || p.Gaps != 0 || p.SHA256 != fmt.Sprintf("%x", sha256.Sum256(raw)) || r.PeakLogicalTempBytes != int64(len(raw)+len(csv.String())) {
		t.Fatal(p, r.PeakLogicalTempBytes)
	}
	noHistoryScratch(t, h)
}
func TestHistoryPriceBarsGapAndStrictAsOf(t *testing.T) {
	for _, d := range []HistoryDataset{HistoryMarkKlines, HistoryIndexKlines} {
		q := histRequest(d)
		q.End = q.Start.Add(3 * time.Minute)
		csv := histHeader + histBar(q.Start) + histBar(q.Start.Add(2*time.Minute))
		h, _, _ := histServe(t, q, histFile(t, q, csv), nil)
		r, e := h.Read(context.Background(), q, func(_ context.Context, c HistoryChunk) error {
			for _, row := range c.Rows {
				if row.PriceBar == nil || row.TradeCandle != nil || row.AggregateTrade != nil || c.PartStatus != "incomplete" || c.PartGapCount != 1 {
					t.Fatal(row, c)
				}
			}
			return nil
		})
		if !errors.Is(e, domain.ErrGap) || r.Status != "incomplete" || r.Rows != 2 || r.Parts[0].Gaps != 1 || !r.Parts[0].GapSamples[0].Start.Equal(q.Start.Add(time.Minute)) || !r.TempClean {
			t.Fatal(r, e)
		}
		q.AsOf = &q.End
		r, e = h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { t.Fatal("historical future leakage"); return nil })
		if !errors.Is(e, domain.ErrNotReady) || r.Rows != 0 || r.Parts[0].Status != "unavailable_as_of" || !r.TempClean {
			t.Fatal(r, e)
		}
		noHistoryScratch(t, h)
	}
}
func histAgg(id int64, t time.Time, maker bool) string {
	return fmt.Sprintf("%d,100.01,0.123456789123456789,%d,%d,%d,%t\n", id, id*2, id*2+1, t.UnixMilli(), maker)
}
func TestHistoryAggTradesAcrossDays(t *testing.T) {
	q := histRequest(HistoryAggTrades)
	q.Start = q.Start.Add(23*time.Hour + 59*time.Minute)
	q.End = q.End.Add(time.Minute)
	c := histClock(t)
	plan, _ := PlanHistory(q, c.Now())
	raws := map[string][]byte{}
	for i, p := range plan {
		id := int64(40 + i*3)
		data := "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker\n" + histAgg(id, p.Start, i == 1)
		raws[p.URL] = histZIP(t, strings.TrimSuffix(path.Base(p.URL), ".zip")+".csv", data, zip.Deflate)
	}
	h, _, n := histServe(t, q, raws[plan[0].URL], func(w http.ResponseWriter, r *http.Request) bool {
		u := archiveBase + r.URL.Path
		if strings.HasSuffix(u, ".CHECKSUM") {
			name := strings.TrimSuffix(u, ".CHECKSUM")
			if raw, ok := raws[name]; ok {
				fmt.Fprintf(w, "%x  %s", sha256.Sum256(raw), path.Base(name))
				return true
			}
		}
		if raw, ok := raws[u]; ok {
			_, _ = w.Write(raw)
			return true
		}
		return false
	})
	var ids []int64
	r, e := h.Read(context.Background(), q, func(_ context.Context, c HistoryChunk) error {
		for _, row := range c.Rows {
			a := row.AggregateTrade
			if a == nil || a.Quantity.String() != "0.123456789123456789" || a.BuyerMaker != (a.ID == 43) {
				t.Fatal(row)
			}
			ids = append(ids, a.ID)
		}
		return nil
	})
	if !errors.Is(e, domain.ErrGap) || r.Status != "incomplete" || r.Rows != 2 || r.Parts[0].Status != "observed" || r.Parts[1].Gaps != 1 || *r.Parts[1].GapSamples[0].FirstMissingID != 41 || *r.Parts[1].GapSamples[0].LastMissingID != 42 || fmt.Sprint(ids) != "[40 43]" || n.Load() != 4 || !r.TempClean {
		t.Fatal(r, e, ids)
	}
}
func TestHistoryRejectWholePartBeforeEmission(t *testing.T) {
	q := histRequest(HistoryTradeKlines)
	q.End = q.Start.Add(2 * time.Minute)
	valid := histHeader + histBar(q.Start) + histBar(q.Start.Add(time.Minute))
	name := "BTCUSDT-1m-2026-12-14.csv"
	crcBad := histZIP(t, name, valid, zip.Store)
	i := bytes.Index(crcBad, []byte("210.21"))
	if i < 0 {
		t.Fatal("missing CRC fixture payload")
	}
	crcBad[i] = '1'
	for _, tc := range []struct {
		name    string
		raw     []byte
		handler func(http.ResponseWriter, *http.Request) bool
	}{
		{"checksum", histFile(t, q, valid), func(w http.ResponseWriter, r *http.Request) bool {
			if strings.HasSuffix(r.URL.Path, ".CHECKSUM") {
				fmt.Fprintf(w, "%064d  %s.zip", 0, name[:len(name)-4])
				return true
			}
			return false
		}},
		{"crc", crcBad, nil},
		{"path", histZIP(t, "../"+name, valid, zip.Deflate), nil},
		{"duplicate", histFile(t, q, histBar(q.Start)+histBar(q.Start)), nil},
		{"outside", histFile(t, q, histBar(q.Start)+histBar(q.Start.Add(24*time.Hour))), nil},
		{"bad_end", histFile(t, q, valid+"1,2\n"), nil},
		{"large_line", histFile(t, q, valid+strings.Repeat("x", historyMaxLine+1)), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, _ := histServe(t, q, tc.raw, tc.handler)
			r, e := h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { t.Fatal("invalid part emitted rows"); return nil })
			if e == nil || r.Rows != 0 || r.Status != "failed" || !r.TempClean {
				t.Fatal(r, e)
			}
			noHistoryScratch(t, h)
		})
	}
}
func TestHistoryBudgetMissingProtectionAndConsumerFailure(t *testing.T) {
	q := histRequest(HistoryTradeKlines)
	q.End = q.Start.Add(time.Minute)
	// ZIP-bomb-shaped data must be rejected before reading/decompressing.
	raw := histFile(t, q, strings.Repeat("z", 2<<20))
	h, _, _ := histServe(t, q, raw, nil)
	h.budget = 1 << 20
	r, e := h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { t.Fatal("over budget"); return nil })
	if e == nil || r.PeakLogicalTempBytes > h.budget || !r.TempClean {
		t.Fatal(r, e)
	}
	noHistoryScratch(t, h)
	h, _, n := histServe(t, q, histFile(t, q, histBar(q.Start)), func(w http.ResponseWriter, r *http.Request) bool { w.WriteHeader(404); return true })
	r, e = h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { t.Fatal("missing emitted"); return nil })
	if !errors.Is(e, domain.ErrGap) || r.Parts[0].Status != "missing" || n.Load() != 1 || r.Status != "incomplete" {
		t.Fatal(r, e)
	}
	h, _, n = histServe(t, q, nil, func(w http.ResponseWriter, r *http.Request) bool {
		w.Header().Set("X-MBX-USED-WEIGHT-1M", "300")
		w.WriteHeader(200)
		return true
	})
	if _, e = h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { return nil }); !errors.Is(e, domain.ErrRateLimited) {
		t.Fatal(e)
	}
	if _, e = h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { return nil }); !errors.Is(e, domain.ErrNotReady) || n.Load() != 1 {
		t.Fatal(e, n.Load())
	}
	h, _, _ = histServe(t, q, histFile(t, q, histBar(q.Start)), nil)
	r, e = h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { return context.Canceled })
	if !errors.Is(e, context.Canceled) || r.Rows != 0 || r.Parts[0].Status != "failed" || !r.TempClean {
		t.Fatal(r, e)
	}
	noHistoryScratch(t, h)
}
func TestHistoryLeaseLiveAndOrphanRecovery(t *testing.T) {
	dir := t.TempDir()
	l, e := openHistoryLease(dir)
	if e != nil {
		t.Fatal(e)
	}
	f, e := l.create()
	if e != nil {
		t.Fatal(e)
	}
	_, _ = f.WriteString("active")
	if _, e = CleanupHistoryTemp(dir); !errors.Is(e, domain.ErrNotReady) {
		t.Fatal("active workspace not fenced", e)
	}
	if info, e := f.Stat(); e != nil || info.Size() != 6 {
		t.Fatal(info, e)
	}
	// Simulate process death: kernel closes handles, scratch is left.
	if e = f.Close(); e != nil {
		t.Fatal(e)
	}
	if e = l.lock.Close(); e != nil {
		t.Fatal(e)
	}
	_ = l.root.Close()
	n, e := CleanupHistoryTemp(dir)
	if e != nil || n != 1 {
		t.Fatal(n, e)
	}
	n, e = CleanupHistoryTemp(dir)
	if e != nil || n != 0 {
		t.Fatal(n, e)
	}
	unrelated := filepath.Join(dir, historyWorkspace, "my-data.txt")
	if e = os.WriteFile(unrelated, []byte("keep"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = CleanupHistoryTemp(dir); e == nil {
		t.Fatal("unexpected file not rejected")
	}
	if b, e := os.ReadFile(unrelated); e != nil || string(b) != "keep" {
		t.Fatal(b, e)
	}
}
func TestHistoryRESTIdentityAndExactRange(t *testing.T) {
	q := histRequest(HistoryIndexKlines)
	q.Source = HistoryREST
	q.End = q.Start.Add(time.Minute)
	c := histClock(t)
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case "/catalog":
			_, _ = w.Write(fixtureCatalog("BTCUSDT"))
		case "/fapi/v1/indexPriceKlines":
			x := r.URL.Query()
			if x.Get("pair") != "BTCUSDT" || x.Get("symbol") != "" || x.Get("startTime") != fmt.Sprint(q.Start.UnixMilli()) || x.Get("endTime") != fmt.Sprint(q.End.UnixMilli()-1) || x.Get("limit") != "1" {
				w.WriteHeader(400)
				return
			}
			_, _ = fmt.Fprintf(w, "[%s]", fixtureBar(q.Start, "1"))
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	h, _ := NewHistoryReader(t.TempDir(), 4, c)
	h.network.source.catalogURL = srv.URL + "/catalog"
	h.network.source.l2RESTBase = srv.URL
	h.network.source.client = srv.Client()
	h.network.source.spacing = time.Millisecond
	r, e := h.Read(context.Background(), q, func(_ context.Context, c HistoryChunk) error {
		if c.Rows[0].PriceBar == nil || c.Rows[0].TradeCandle != nil {
			t.Fatal(c)
		}
		return nil
	})
	if e != nil || r.Status != "complete" || r.Rows != 1 || r.Requests != 2 || r.Parts[0].ChecksumVerified || r.Parts[0].CRCVerified || !r.TempClean || calls.Load() != 2 {
		t.Fatal(r, e)
	}
	q.Symbol = "NOTLISTED"
	if _, e = h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { return nil }); !errors.Is(e, domain.ErrUnsupported) || calls.Load() != 3 {
		t.Fatal(e, calls.Load())
	}
}

func TestHistoryCompressedLimitAndCanceledDownload(t *testing.T) {
	q := histRequest(HistoryTradeKlines)
	q.End = q.Start.Add(time.Minute)
	raw := bytes.Repeat([]byte("z"), (1<<20)+16)
	h, _, _ := histServe(t, q, raw, func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, ".zip") {
			w.(http.Flusher).Flush()
			_, _ = w.Write(raw)
			return true
		}
		return false
	})
	h.budget = 1 << 20
	r, e := h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { t.Fatal("compressed limit emitted"); return nil })
	if e == nil || r.Parts[0].CompressedBytes != h.budget || r.PeakLogicalTempBytes != h.budget || !r.TempClean {
		t.Fatal(r, e)
	}
	noHistoryScratch(t, h)
	started := make(chan struct{})
	h, _, _ = histServe(t, q, histFile(t, q, histBar(q.Start)), func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, ".zip") {
			w.(http.Flusher).Flush()
			_, _ = w.Write([]byte("partial"))
			w.(http.Flusher).Flush()
			close(started)
			<-r.Context().Done()
			return true
		}
		return false
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		select {
		case <-started:
			cancel()
		case <-ctx.Done():
		}
	}()
	r, e = h.Read(ctx, q, func(context.Context, HistoryChunk) error { t.Fatal("canceled chunk emitted"); return nil })
	if !errors.Is(e, context.Canceled) || !r.TempClean || r.Rows != 0 {
		t.Fatal(r, e)
	}
	noHistoryScratch(t, h)
}
func TestHistoryRefuseUnownedTempAndConflictingTradeIDs(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, historyWorkspace)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, historyPartFile)
	if err := os.WriteFile(file, []byte("not owned"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, e := CleanupHistoryTemp(parent); e == nil {
		t.Fatal("unowned scratch removed")
	}
	if b, e := os.ReadFile(file); e != nil || string(b) != "not owned" {
		t.Fatal(b, e)
	}
	q := histRequest(HistoryAggTrades)
	h, _, _ := histServe(t, q, histFile(t, q, histAgg(10, q.Start, false)+histAgg(10, q.Start.Add(time.Second), true)), nil)
	r, e := h.Read(context.Background(), q, func(context.Context, HistoryChunk) error { t.Fatal("conflicting IDs emitted"); return nil })
	if !errors.Is(e, domain.ErrConflict) || r.Rows != 0 || !r.TempClean {
		t.Fatal(r, e)
	}
}
