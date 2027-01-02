package traderresearch

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/pipeline"
)

func dec(s string) domain.Decimal {
	v, e := domain.ParseDecimal(s)
	if e != nil {
		panic(e)
	}
	return v
}
func TestProfitAndCoverage(t *testing.T) {
	ref := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	k := TraderKey{"binance_copy", "a"}
	makeClose := func(id string, h int, pnl, unit string) Close {
		c := ref.Add(time.Duration(-h) * time.Hour)
		v := domain.Decimal{}
		if pnl != "" {
			v = dec(pnl)
		}
		return Close{k, id, id, "BTC", "LONG", c.Add(-15 * time.Minute), c, Amount{v, unit}, false}
	}
	a, b, c, d := makeClose("a", 5, "100", "USDT"), makeClose("b", 4, "-40", "USDT"), makeClose("c", 3, "0", "USDT"), makeClose("d", 2, "20", "USDT")
	missing := makeClose("e", 1, "", "USDT")
	unknown := makeClose("f", 1, "-1", "")
	other := makeClose("g", 1, "10", "BTC")
	ambiguous := makeClose("h", 1, "10000", "USDT")
	ambiguous.Ambiguous = true
	future := makeClose("i", -1, "9999", "USDT")
	old := makeClose("j", 200, "5", "USDT")
	rev1 := makeClose("r1", 1, "999", "USDT")
	rev2 := makeClose("r2", 1, "9999", "USDT")
	rev1.Lifecycle = "rev"
	rev2.Lifecycle = "rev"
	p, e := Profiles([]Close{a, b, c, d, a, missing, unknown, other, ambiguous, future, old, rev1, rev2}, ref)
	if e != nil {
		t.Fatal(e)
	}
	x := p[k]
	s := x.Windows["7d"]
	q := s.ByUnit["USDT"]
	if q.Known != 4 || q.Wins != 2 || q.Losses != 1 || q.Flat != 1 || q.WinRate.String() != "0.5" || q.SumReportedPnL.String() != "80" || q.ProfitFactor.String() != "3" || q.ClosedCurveDrawdown.String() != "40" || q.Mean.String() != "20" {
		t.Fatalf("bad fixed sample: %+v", q)
	}
	if s.Closed != 7 || s.UnknownPnL != 1 || s.UnknownUnit != 1 || s.ByUnit[""].SumReportedPnL.Known() || s.ByUnit["BTC"].SumReportedPnL.String() != "10" || x.AmbiguousClosed != 3 || x.HoldingBuckets["15m_4h"] != 8 || x.AccountDrawdown.Known() {
		t.Fatalf("coverage %+v %+v", s, x)
	}
	if x.Windows["all"].ByUnit["USDT"].SumReportedPnL.String() != "85" {
		t.Fatal("all window")
	}
}
func TestDrawdownTiedAndNoLoss(t *testing.T) {
	at := time.Now().UTC()
	r := func(id, val string) Close { return Close{ID: id, Closed: at, PnL: Amount{dec(val), "USDT"}} }
	s, e := profit([]Close{r("a", "-5"), r("b", "10")}, "USDT")
	if e != nil || s.ClosedCurveDrawdown.String() != "0" {
		t.Fatalf("tie %+v %v", s, e)
	}
	s, e = profit([]Close{r("a", "5")}, "USDT")
	if e != nil || s.ProfitFactor.Known() {
		t.Fatalf("no-loss PF %+v", s)
	}
}
func fixture(t time.Time) (Ranking, []Batch) {
	r := Ranking{ID: "r1", Scope: RankingScope, Timing: Timing{t.Add(-time.Hour * 10), t.Add(-time.Hour * 9)}, Complete: true}
	for i := 1; i <= 100; i++ {
		r.IDs = append(r.IDs, fmt.Sprint(i))
	}
	var bs []Batch
	for i := 1; i <= 40; i++ {
		id := fmt.Sprint(i)
		b := Batch{Trader: id, ID: "b" + id, Kind: "full", Timing: Timing{t.Add(-time.Hour * 5), t.Add(-time.Hour * 4)}, Complete: true, Expected: 30}
		for j := 0; j < 30; j++ {
			v := dec("1")
			if j == 0 {
				v = dec("0")
			}
			b.Rows = append(b.Rows, Copier{ID: fmt.Sprint(j), Record: id + "-" + fmt.Sprint(j), Observed: t.Add(-time.Hour * 6), Created: t.Add(-time.Hour * 24 * 35), PnL: Amount{v, "USDT"}, Margin: Amount{dec("100"), "USDT"}, ROI: v})
		}
		bs = append(bs, b)
	}
	return r, bs
}
func makeSample(full Batch) Batch {
	s := full
	s.Kind = "sample"
	s.ID += "sample"
	s.Rows = nil
	for _, key := range []string{"duration", "margin", "pnl", "roi"} {
		for _, dir := range []string{"asc", "desc"} {
			s.Pages = append(s.Pages, SortPage{key + "/" + dir, append([]Copier(nil), full.Rows...)})
		}
	}
	return s
}
func TestCandidateLimitsAndPrefix(t *testing.T) {
	cut := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	r, b := fixture(cut)
	d, e := SelectDay(cut, []Ranking{r}, b, false)
	if e != nil {
		t.Fatal(e)
	}
	if len(d.Screened) != 30 || len(d.Top10) != 10 || d.Top10[0].Trader != "1" || d.Top10[9].Trader != "10" || d.DecisionEligible || d.Top10[0].Stats.Positive != 29 || d.Top10[0].Stats.AgeGroups["30_90d"].N != 30 {
		t.Fatalf("selection %+v", d)
	}
	future := b[0]
	future.ID = "bad_future"
	future.Observed = cut
	future.Available = cut.Add(time.Minute)
	future.Complete = false
	late := b[1]
	late.ID = "late"
	late.Observed = cut.Add(-time.Minute)
	late.Available = cut.Add(time.Minute)
	late.Complete = false
	r2 := r
	r2.ID = "late_ranking"
	r2.Observed = cut.Add(-time.Minute)
	r2.Available = cut.Add(time.Minute)
	r2.Complete = false
	withLater, e := SelectDay(cut, []Ranking{r, r2}, append(b, future, late), false)
	if e != nil || !reflect.DeepEqual(d, withLater) {
		t.Fatal("future prefix changed", e)
	}
	// An observed but not yet processed batch must not be treated as available.
	r.Available = time.Time{}
	blocked, e := SelectDay(cut, []Ranking{r}, b, false)
	if e != nil || blocked.Top100 != 0 || len(blocked.Top10) != 0 {
		t.Fatal("unknown availability accepted")
	}
}
func TestSampleNeverFinalAndPartialInvalidates(t *testing.T) {
	cut := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	r, b := fixture(cut)
	sample := makeSample(b[0])
	d, e := SelectDay(cut, []Ranking{r}, []Batch{sample}, false)
	if e != nil || len(d.Screened) != 1 || len(d.Top10) != 0 || d.Screened[0].Stats.N != 30 || len(d.Screened[0].Stats.Totals) != 0 {
		t.Fatalf("sample %+v %v", d, e)
	}
	bad := sample
	bad.Pages = append([]SortPage(nil), sample.Pages...)
	bad.Pages[0].Rows = append([]Copier(nil), sample.Pages[0].Rows...)
	bad.Pages[0].Rows[0].ROI = dec("999")
	_, why, e := describe(bad)
	if e != nil || why != "sample_revision_conflict" {
		t.Fatalf("conflict %s %v", why, e)
	}
	partial := b[0]
	partial.ID = "newer_partial"
	partial.Observed = cut.Add(-time.Hour)
	partial.Available = cut.Add(-time.Minute)
	partial.Complete = false
	d, e = SelectDay(cut, []Ranking{r}, []Batch{sample, b[0], partial}, false)
	if e != nil || len(d.Screened) != 1 || len(d.Top10) != 0 || d.FullExcluded["1"] != "incomplete_or_unverified_batch" {
		t.Fatalf("partial fallback %+v %v", d, e)
	}
	// A fully populated small cohort remains a full cohort, not eligible.
	small := b[0]
	small.Expected = 29
	small.Rows = small.Rows[:29]
	d, e = SelectDay(cut, []Ranking{r}, []Batch{small}, false)
	if e != nil || len(d.Top10) != 0 || d.FullExcluded["1"] != "small_full_sample" {
		t.Fatal("small cohort accepted")
	}
}
func TestMissingMetricsAndBoundaries(t *testing.T) {
	cut := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	r, b := fixture(cut)
	one := b[0]
	one.Rows[0].PnL = Amount{}
	d, e := SelectDay(cut, []Ranking{r}, []Batch{one}, false)
	if e != nil || len(d.Top10) != 0 {
		t.Fatal("unknown filled")
	}
	one = b[1]
	one.Observed = cut.Add(-24*time.Hour - time.Nanosecond)
	one.Available = one.Observed
	d, e = SelectDay(cut, []Ranking{r}, []Batch{one}, false)
	if e != nil || len(d.Top10) != 0 {
		t.Fatal("stale accepted")
	}
	r.Observed = cut.Add(-48*time.Hour - time.Nanosecond)
	r.Available = r.Observed
	d, e = SelectDay(cut, []Ranking{r}, b, false)
	if e != nil || d.Top100 != 0 {
		t.Fatal("stale rank")
	}
}
func TestM03AdapterDoesNotInventAvailability(t *testing.T) {
	cut := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	r, b := fixture(cut)
	f := pipeline.FollowStudy{}
	for i, id := range r.IDs {
		f.Projects = append(f.Projects, pipeline.ProjectPoint{Ranking: r.ID, Trader: id, ObservedUTC: r.Observed, Rank: i + 1})
	}
	for _, x := range b[:1] {
		y := pipeline.CopyBatch{Trader: x.Trader, Job: x.ID, State: "complete", FinishedUTC: x.Observed, Expected: x.Expected, Collected: x.Expected}
		for _, z := range x.Rows {
			y.Rows = append(y.Rows, pipeline.CopyRow{Portfolio: z.ID, Record: z.Record, ObservedUTC: z.Observed, PnL: pipeline.Value{Amount: domain.DecimalObservation{Value: z.PnL.Value, Quality: domain.QualityKnown}, Unit: "USDT"}, ROI: pipeline.Value{Amount: domain.DecimalObservation{Value: z.ROI, Quality: domain.QualityKnown}}})
		}
		f.Batches = append(f.Batches, y)
	}
	rs, e := convertRanks(f)
	if e != nil {
		t.Fatal(e)
	}
	bs := convertBatches(f)
	d, e := SelectDay(cut, rs, bs, false)
	if e != nil || d.Top100 != 0 {
		t.Fatal("fabricated available")
	}
	d, e = SelectDay(cut, rs, bs, true)
	if e != nil || len(d.Top10) != 1 || d.DecisionEligible {
		t.Fatalf("retrospective %+v %v", d, e)
	}
}
