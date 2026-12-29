package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

type FollowReview struct {
	Version, Publication, Digest, Verdict string
	DecisionEligible                      bool
	MinSamples                            int
	Counts                                map[string]int
	Days                                  []DayCount
}
type DayCount struct {
	CutoffUTC                  time.Time
	Top100, Eligible, Selected int
	Excluded                   map[string]int
}
type FollowStudy struct {
	Summary  FollowReview
	Batches  []CopyBatch
	Daily    []DailySelection
	Accounts []AccountPoint
	Projects []ProjectPoint
}
type AccountPoint struct {
	Trader, Record                 string
	ObservedUTC                    time.Time
	Margin, AUM, ReportedCopierPnL Value
}

type ProjectPoint struct {
	Ranking, Trader, Record string
	ObservedUTC             time.Time
	Rank                    int
	Metrics                 map[string]Value
}

func readRanks(ctx context.Context, db *sql.DB, s *FollowStudy) ([]rankSet, error) {
	rows, e := db.QueryContext(ctx, `SELECT p.id,p.observed_ms,r.rank,r.source_id,v.normalized FROM ranking_publication p JOIN ranking_entry r ON r.publication=p.id JOIN record v ON v.id=r.record_id WHERE p.scope=? AND r.rank BETWEEN 1 AND 100 ORDER BY p.observed_ms,p.id,r.rank`, rankingScope)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var sets []rankSet
	for rows.Next() {
		var id, trader string
		var ms int64
		var rank int
		var raw []byte
		var rec Record
		if e = rows.Scan(&id, &ms, &rank, &trader, &raw); e != nil {
			return nil, e
		}
		if e = json.Unmarshal(raw, &rec); e != nil {
			return nil, e
		}
		s.Projects = append(s.Projects, ProjectPoint{id, trader, rec.ID, time.UnixMilli(ms).UTC(), rank, rec.Amounts})
		for k, v := range rec.Amounts {
			if v.Amount.Value.Known() {
				s.Summary.Counts["project_known_"+k]++
			}
		}
		if len(sets) == 0 || sets[len(sets)-1].id != id {
			sets = append(sets, rankSet{id: id, at: time.UnixMilli(ms).UTC()})
		}
		r := &sets[len(sets)-1]
		if len(r.ids)+1 != rank {
			return nil, fmt.Errorf("rank discontinuity")
		}
		r.ids = append(r.ids, trader)
	}
	return sets, rows.Err()
}

func readBatches(ctx context.Context, runtime, db *sql.DB, s *FollowStudy) error {
	n := s.Summary.Counts
	jobs, e := runtime.QueryContext(ctx, `SELECT j.id,j.source_id,j.state,coalesce(j.finished_ms,0),coalesce(j.first_total,-1),j.row_count,
 count(p.page),coalesce(max(p.page),0),coalesce(sum(p.count),0),coalesce(sum(CASE WHEN p.total=j.first_total AND p.boundary_risk=0 THEN 0 ELSE 1 END),0)
 FROM m01_deep_job j LEFT JOIN m01_deep_page p ON p.job_id=j.id WHERE j.source='binance_copy' AND j.endpoint='copiers' GROUP BY j.id ORDER BY j.finished_ms,j.id`)
	if e != nil {
		return e
	}
	defer jobs.Close()
	index := map[string]int{}
	for jobs.Next() {
		var b CopyBatch
		var ms int64
		var pages, last, total, bad int
		if e = jobs.Scan(&b.Job, &b.Trader, &b.State, &ms, &b.Expected, &b.Collected, &pages, &last, &total, &bad); e != nil {
			return e
		}
		if ms > 0 {
			b.FinishedUTC = time.UnixMilli(ms).UTC()
		}
		if bad > 0 || pages != last || pages != max(1, (b.Expected+29)/30) || total != b.Collected {
			b.Problems = append(b.Problems, "page_mismatch")
		}
		index[b.Job] = len(s.Batches)
		s.Batches = append(s.Batches, b)
	}
	if e = jobs.Err(); e != nil {
		return e
	}
	pages, e := runtime.QueryContext(ctx, `SELECT p.request_id,p.job_id FROM m01_deep_page p JOIN m01_deep_job j ON p.job_id=j.id WHERE j.endpoint='copiers' AND j.source='binance_copy'`)
	if e != nil {
		return e
	}
	defer pages.Close()
	lookup := map[string]string{}
	for pages.Next() {
		var req, job string
		if e = pages.Scan(&req, &job); e != nil {
			return e
		}
		lookup[req] = job
	}
	if e = pages.Err(); e != nil {
		return e
	}
	rows, e := db.QueryContext(ctx, `SELECT e.pointer,e.logical_key,e.observed,r.normalized FROM evidence e JOIN record r ON e.record_id=r.id WHERE e.origin='runtime' AND r.source='binance_copy' AND r.kind IN ('copier','detail') ORDER BY e.observed,e.pointer,e.path`)
	if e != nil {
		return e
	}
	defer rows.Close()
	first := map[[2]string]time.Time{}
	for rows.Next() {
		var req, id, at string
		var raw []byte
		var r Record
		if e = rows.Scan(&req, &id, &at, &raw); e != nil {
			return e
		}
		if e = json.Unmarshal(raw, &r); e != nil {
			return e
		}
		t, e := time.Parse(time.RFC3339Nano, at)
		if e != nil {
			return e
		}
		if r.Kind == "detail" {
			s.Accounts = append(s.Accounts, AccountPoint{r.Trader.ExternalID, r.ID, t, r.Amounts["margin_balance"], r.Amounts["copy_aum"], r.Amounts["copier_pnl"]})
			n["account_points"]++
			for k, v := range r.Amounts {
				if v.Amount.Value.Known() {
					n["account_known_"+k]++
				}
			}
			continue
		}
		i, ok := index[lookup[req]]
		if !ok || s.Batches[i].Trader != r.Trader.ExternalID {
			return fmt.Errorf("copier batch linkage mismatch")
		}
		k := [2]string{r.Trader.ExternalID, id}
		if prev, ok := first[k]; !ok || prev.After(t) {
			first[k] = t
		}
		b := &s.Batches[i]
		b.Rows = append(b.Rows, CopyRow{Portfolio: id, Record: r.ID, ObservedUTC: t, Created: r.SourceTime, Margin: r.Amounts["margin_balance"], PnL: r.Amounts["copier_pnl"], ROI: r.Amounts["reported_roi"]})
		n["runtime_copier_observations"]++
	}
	if e = rows.Err(); e != nil {
		return e
	}
	n["runtime_portfolios"] = len(first)
	for i := range s.Batches {
		b := &s.Batches[i]
		for j := range b.Rows {
			r := &b.Rows[j]
			r.FirstSeenUTC = first[[2]string{b.Trader, r.Portfolio}]
		}
		if e = b.finish(); e != nil {
			return e
		}
		if len(b.Problems) > 0 {
			n["excluded_batches"]++
			for _, v := range b.Problems {
				n[v]++
			}
			continue
		}
		n["verified_batches"]++
		n["verified_rows"] += len(b.Rows)
		n["unknown_age"] += b.AgeGroups["unknown"].N
		n["missing_roi"] += b.Stats.N - b.Stats.ROIValid
		n["missing_pnl"] += b.Stats.Unknown
		n["unknown_pnl_currency"] += b.Stats.Unpriced
	}
	return nil
}

func ReviewFollowers(ctx context.Context, path, backup string, minSamples int) (FollowStudy, error) {
	db, e := openResearch(ctx, path)
	if e != nil {
		return FollowStudy{}, e
	}
	defer db.Close()
	return reviewFollowersDB(ctx, db, backup, minSamples, &Report{})
}
func reviewFollowersDB(ctx context.Context, db *sql.DB, backup string, minSamples int, report *Report) (FollowStudy, error) {
	var s FollowStudy
	if minSamples < 1 {
		return s, fmt.Errorf("positive sample floor required")
	}
	r, e := openSnapshot(ctx, backup, "runtime")
	if e != nil {
		return s, e
	}
	defer r.db.Close()
	var in []byte
	if e = db.QueryRowContext(ctx, "SELECT inputs FROM manifest WHERE id=1").Scan(&in); e != nil {
		return s, e
	}
	var inputs []Input
	if e = json.Unmarshal(in, &inputs); e != nil {
		return s, e
	}
	found := false
	for _, i := range inputs {
		if i.Kind == "runtime" && i.SHA256 == r.SHA256 {
			found = true
		}
	}
	if !found {
		return s, fmt.Errorf("runtime differs from publication input")
	}
	*report, e = inspectDB(ctx, db)
	if e != nil {
		return s, e
	}
	n := map[string]int{}
	s.Summary = FollowReview{Version: "copier-basic-1", Publication: report.Publication, Digest: report.Digest, MinSamples: minSamples, Counts: n, Verdict: "INSUFFICIENT_SAMPLE"}
	for _, kind := range []string{"copier", "detail", "ranking"} {
		n[kind+"_versions"] = int(report.Counts[kind])
	}
	ranks, e := readRanks(ctx, db, &s)
	if e != nil {
		return s, e
	}
	if e = readBatches(ctx, r.db, db, &s); e != nil {
		return s, e
	}
	days := map[time.Time]bool{}
	for _, v := range ranks {
		days[v.at.Truncate(24*time.Hour).Add(24*time.Hour)] = true
	}
	for _, b := range s.Batches {
		if !b.FinishedUTC.IsZero() {
			days[b.FinishedUTC.Truncate(24*time.Hour).Add(24*time.Hour)] = true
		}
	}
	var dates []time.Time
	for d := range days {
		dates = append(dates, d)
	}
	sort.Slice(dates, func(i, j int) bool { return dates[i].Before(dates[j]) })
	for _, d := range dates {
		v := selectDay(d, ranks, s.Batches, minSamples)
		s.Daily = append(s.Daily, v)
		s.Summary.Days = append(s.Summary.Days, DayCount{d, v.Top100, v.Eligible, len(v.Top10), v.Excluded})
		if v.Eligible > 0 {
			s.Summary.Verdict = "DATA_REVIEW_REQUIRED"
		}
	}
	return s, r.unchanged(ctx)
}
