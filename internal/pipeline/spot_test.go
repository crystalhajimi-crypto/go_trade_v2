package pipeline

import (
	"encoding/json"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"os"
	"path/filepath"
	"testing"
)

func TestSpotCycleAndReversal(t *testing.T) {
	r := ledgerRows(t, domain.Long, 2, 1, -3, 5, -8)
	src := map[string]Record{}
	for i := range r {
		r[i].ReportedSide = string(r[i].Side)
		r[i].PositionSide = domain.Both
		r[i].Kind = "order"
		src[r[i].ID] = r[i]
	}
	p := closedLife("history", 1, 3, 3, 3)
	p.Kind = "position"
	src[p.ID] = p
	k, h := positionKey{side: "BOTH"}, positionKey{side: "LONG"}
	s := PositionStudy{Counts: map[string]int{}}
	s.netSeries(k, map[positionKey]*positionSeries{k: {orders: r}, h: {positions: []Record{p}}})
	a := SpotSummary{Checks: map[string]int{}, Findings: map[string]int{}}
	x := s.NetOrders[0]
	if e := a.window(x.Matched[0], src, nil, true); e != nil {
		t.Fatal(e)
	}
	if e := a.tail(x, src); e != nil || a.Checks["reversals"] != 1 {
		t.Fatal(a, e)
	}
	x.SignedLast = zero()
	if a.tail(x, src) == nil {
		t.Fatal("wrong tail accepted")
	}
	x.Matched[0].Orders[0].Delta = zero()
	if a.window(x.Matched[0], src, nil, true) == nil {
		t.Fatal("changed order accepted")
	}
}
func checkSpotFixture(t *testing.T, o Options) {
	t.Helper()
	f, s, v, e := FullReview(t.Context(), o.Output, o.Runtime, 1, nil)
	if e != nil {
		t.Fatal(e)
	}
	save := func(name string, data any) string {
		p := filepath.Join(t.TempDir(), name)
		b, e := json.Marshal(data)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(p, b, 0600); e != nil {
			t.Fatal(e)
		}
		return p
	}
	file := save("report.json", spotFile{f, s, v})
	s.StudyVersion = "m03-position-3"
	prev := save("prev.json", spotFile{f, s, v})
	a, e := SpotCheck(t.Context(), o.Output, file, prev)
	if e != nil || a.Checks["completed"] != 1 || a.Checks["verified_batches"] != 1 || !a.ComparedPrevious || a.DecisionEligible {
		t.Fatal(a, e)
	}
	if _, e := SpotCheck(t.Context(), o.Output, file, file); e == nil {
		t.Fatal("invalid previous")
	}
	v.Digest = "altered"
	s.StudyVersion = "m03-position-4"
	if _, e := SpotCheck(t.Context(), o.Output, save("wrong.json", spotFile{f, s, v}), ""); e == nil {
		t.Fatal("invalid digest")
	}
}
