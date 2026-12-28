package pipeline

import (
	"fmt"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"testing"
	"time"
)

func TestCopierStatistics(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	b := CopyBatch{Expected: 4, Collected: 4, State: "complete", FinishedUTC: now}
	for i, p := range []string{"2.1", "0", "-1.1", ""} {
		r := CopyRow{Portfolio: fmt.Sprint(i), ObservedUTC: now, PnL: Value{Unit: "USDT"}}
		if p != "" {
			r.PnL.Amount.Value = mustDecimal(t, p)
		}
		r.ROI.Amount.Value = number(i)
		if i == 0 {
			r.Created, _ = domain.NewTimestamp(now.Add(-30 * 24 * time.Hour))
		}
		b.Rows = append(b.Rows, r)
	}
	if e := b.finish(); e != nil {
		t.Fatal(e)
	}
	s := b.Stats
	if s.MedianROI.String() != "1.5" || s.Positive != 1 || s.Unknown != 1 || s.Flat != 1 || s.Negative != 1 || s.Totals["USDT"].String() != "1" || b.AgeGroups["long_term"].N != 1 || b.AgeGroups["unknown"].N != 3 {
		t.Fatal(b)
	}
	if b.Sorts["pnl/USDT"].Ascending[0] != "2" || b.Sorts["roi"].Descending[0] != "3" || len(b.Sorts["age_ms"].Descending) != 1 {
		t.Fatal(b.Sorts)
	}
	b.Rows[1].Portfolio = b.Rows[0].Portfolio
	if e := b.finish(); e != nil || len(b.Problems) == 0 {
		t.Fatal("duplicate")
	}
}
func TestCopierCutoff(t *testing.T) {
	at := time.Unix(1700000000, 0).UTC()
	rank := rankSet{at: at.Add(-time.Hour), id: "old"}
	var jobs []CopyBatch
	for i := 0; i < 101; i++ {
		id := fmt.Sprint(i)
		if i < 100 {
			rank.ids = append(rank.ids, id)
		}
		jobs = append(jobs, CopyBatch{Trader: id, FinishedUTC: rank.at, Stats: CopyStats{Positive: 51 + i, N: 160, ROIValid: 160, MedianROI: number(1)}})
	}
	jobs = append(jobs, CopyBatch{Trader: "99", FinishedUTC: at, Problems: []string{"future"}}, CopyBatch{Trader: "98", FinishedUTC: at.Add(-time.Second), Problems: []string{"partial"}})
	jobs[97].Stats.Unknown = 1
	jobs[96].Stats.MedianROI = zero()
	jobs[95].FinishedUTC = at.Add(-25 * time.Hour)
	jobs[94].Stats.N = 1
	d := selectDay(at, []rankSet{rank, {at: at, id: "future"}}, jobs, 30)
	if d.Ranking != "old" || len(d.Top10) != 10 || d.Top10[0].Trader != "99" || d.Top10[1].Trader != "93" || d.Eligible != 65 {
		t.Fatal(d)
	}
}
func TestNetSigned(t *testing.T) {
	rows := ledgerRows(t, domain.Long, 2, 1, -3)
	for i := range rows {
		rows[i].PositionSide = domain.Both
	}
	k := positionKey{side: "BOTH"}
	h := positionKey{side: "LONG"}
	p := Record{ReportedSide: "Long", OpenTime: ledgerTime(1), CloseTime: ledgerTime(3), SourceTime: ledgerTime(4), Amounts: map[string]Value{}}
	for _, name := range []string{"closed_qty", "max_qty"} {
		v := Value{Unit: "BTC"}
		v.Amount.Value = number(3)
		p.Amounts[name] = v
	}
	groups := map[positionKey]*positionSeries{k: {orders: rows}, h: {positions: []Record{p}}}
	s := PositionStudy{Counts: map[string]int{}}
	s.netSeries(k, groups)
	if len(s.NetOrders[0].Matched) != 1 || s.NetOrders[0].SignedChange != zero() || s.Counts["net_action_add_LONG"] != 1 {
		t.Fatal(s)
	}
	rows[2].Side = domain.Buy
	s.netSeries(k, groups)
	if len(s.NetOrders[1].Matched) != 0 || s.NetOrders[1].SignedChange.String() != "6" {
		t.Fatal(s)
	}
}
func TestCopierPublication(t *testing.T) {
	o := completeSample(t, t.TempDir())
	d := openFixture(t, o.Runtime)
	raw := []byte(`{"copyPortfolioId":"A","createTime":1699999999999,"totalPnl":"3","totalPnlAsset":"USDT","totalRoi":"0.2","marginBalance":"100","marginBalanceAsset":"USDT"}`)
	v, _ := decode(raw)
	h, _ := canonical(v)
	page := []byte(`{"success":true,"code":"000000","data":{"total":1,"list":[` + string(raw) + `]}}`)
	rh := digest(page)
	execTest(t, d, "INSERT INTO m01_payload VALUES(?,?)", rh, page)
	execTest(t, d, `INSERT INTO m01_deep_job(id,source,source_id,endpoint,mode,state,created_ms,due_ms,priority,row_count,used,budget,first_total,finished_ms) VALUES('c','binance_copy','rank-0002','copiers','refresh','complete',1,1,1,1,1,1,1,1700172800004)`)
	execTest(t, d, `INSERT INTO m01_request(id,source,endpoint,at_ms,outcome,http_status,response_hash) VALUES('c','binance_copy','copiers',1,'success',200,?)`, rh)
	execTest(t, d, "INSERT INTO m01_deep_attempt VALUES('c','c',1,1,'')")
	execTest(t, d, "INSERT INTO m01_deep_page(job_id,page,request_id,total,count,cursor,observed_ms) VALUES('c',1,'c',1,1,'',1700172800002)")
	execTest(t, d, "INSERT INTO m01_deep_revision VALUES('binance_copy','rank-0002','copier','A',?,'c','/data/list/0',NULL,1700172800002)", h)
	execTest(t, d, "INSERT INTO m01_deep_observation VALUES('c','/data/list/0','binance_copy','rank-0002','copier','A',?,1700172800002)", h)
	d.Close()
	if _, e := Accept(t.Context(), o, ""); e != nil {
		t.Fatal(e)
	}
	s, e := ReviewFollowers(t.Context(), o.Output, o.Runtime, 1)
	if e != nil || s.Summary.DecisionEligible || s.Summary.Counts["verified_rows"] != 1 || s.Summary.Verdict != "DATA_REVIEW_REQUIRED" {
		t.Fatal(e, s.Summary)
	}
	checkSpotFixture(t, o)
	if _, e := ReviewFollowers(t.Context(), o.Output, o.Archive, 1); e == nil {
		t.Fatal("unbound runtime")
	}
}
