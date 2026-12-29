package pipeline

import (
	"database/sql"
	"fmt"
	"sort"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const rankingScope = "binance_copy/90D/PNL/DESC/PUBLIC/top1000"

func sourceRankRequest(v any, page int) bool {
	m, err := object(v)
	if err != nil {
		return false
	}
	p, ok := integer(m["pageNumber"])
	z, sizeOK := integer(m["pageSize"])
	asset, assetOK := integer(m["userAsset"])
	return ok && p == int64(page) && sizeOK && z == 30 && assetOK && asset == 0 && m["timeRange"] == "90D" && m["dataType"] == "PNL" && m["order"] == "DESC" && m["portfolioType"] == "PUBLIC" && m["favoriteOnly"] == false && m["hideFull"] == false && m["nickname"] == ""
}

type rankingBatch struct {
	id    string
	at    int64
	ranks map[string]int
}

func nullableRank(r int) *int {
	if r == 0 {
		return nil
	}
	return &r
}
func inTop(r, n int) bool { return r > 0 && r <= n }

func (w *writer) rankings(s *snapshot) error {
	// Only complete jobs belong to a comparable publication. Failed prefix
	// pages are retained as upstream evidence but never produce lifecycle events.
	var previous *rankingBatch
	eligible := map[string]bool{}
	seenEver := map[string]bool{}
	rows, err := w.tx.QueryContext(w.ctx, "SELECT source_id FROM identity WHERE origin='archive' AND source='binance_copy' AND qualification='historical_verified'")
	if err != nil {
		return err
	}
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		eligible[id] = true
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	// Stable keyset order, time determined by final committed page.
	lastAt := int64(-1)
	lastID := ""
	for {
		var id string
		var at int64
		var total int
		err = s.db.QueryRowContext(w.ctx, `SELECT j.id,max(p.observed_ms),j.first_total FROM m01_rank_job j JOIN m01_rank_page p ON p.job_id=j.id WHERE j.state='complete'
GROUP BY j.id HAVING max(p.observed_ms)>? OR (max(p.observed_ms)=? AND j.id>?) ORDER BY max(p.observed_ms),j.id LIMIT 1`, lastAt, lastAt, lastID).Scan(&id, &at, &total)
		if err == sql.ErrNoRows {
			break
		}
		if err != nil {
			return err
		}
		if at <= 0 || total < 1000 || (previous != nil && at <= previous.at) {
			return fmt.Errorf("invalid/ambiguous ranking publication time")
		}
		lastAt, lastID = at, id
		current := rankingBatch{id: id, at: at, ranks: map[string]int{}}
		if err = w.exec("INSERT INTO ranking_publication VALUES(?,?,?)", id, at, rankingScope); err != nil {
			return err
		}
		var allIDs = map[string]bool{}
		var previousPnl domain.Decimal
		rank := 0
		for page := 1; page <= 34; page++ {
			var request, outcome, source, endpoint, hash string
			var pageAt int64
			var http, totalPage, length int
			var raw, req []byte
			err = s.db.QueryRowContext(w.ctx, `SELECT p.request_id,r.outcome,r.source,r.endpoint,r.http_status,r.response_hash,p.total,p.length,p.observed_ms,b.raw,r.request_json
FROM m01_rank_page p JOIN m01_request r ON r.id=p.request_id JOIN m01_payload b ON b.hash=r.response_hash WHERE p.job_id=? AND p.page=? AND r.job_id=p.job_id AND r.page=p.page`, id, page).Scan(&request, &outcome, &source, &endpoint, &http, &hash, &totalPage, &length, &pageAt, &raw, &req)
			if err != nil {
				return err
			}
			if outcome != "success" || source != "binance_copy" || endpoint != "ranking" || http != 200 || digest(raw) != hash || totalPage < 1000 || length != min(30, totalPage-(page-1)*30) || (page == 1 && totalPage != total) || pageAt <= 0 || pageAt > at {
				return fmt.Errorf("rank page receipt mismatch")
			}
			requestObj, e := decode(req)
			if e != nil || !sourceRankRequest(requestObj, page) {
				return fmt.Errorf("noncomparable rank scope")
			}
			v, e := decode(raw)
			if e != nil {
				return e
			}
			root, e := object(v)
			if e != nil {
				return e
			}
			data, e := object(root["data"])
			if e != nil {
				return e
			}
			reported, ok := integer(data["total"])
			list, listOK := data["list"].([]any)
			if root["code"] != "000000" || root["success"] != true || !ok || int(reported) != totalPage || !listOK || len(list) != length {
				return fmt.Errorf("rank response mismatch")
			}
			type row struct {
				rank, index int
				id, pnl     string
			}
			var indexed []row
			rows, e := s.db.QueryContext(w.ctx, "SELECT rank_number,page_index,source_id,pnl FROM m01_rank_item WHERE job_id=? AND page=? ORDER BY rank_number", id, page)
			if e != nil {
				return e
			}
			for rows.Next() {
				var r row
				if e = rows.Scan(&r.rank, &r.index, &r.id, &r.pnl); e != nil {
					rows.Close()
					return e
				}
				indexed = append(indexed, r)
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				return e
			}
			expected := min(length, 1000-rank)
			if len(indexed) != expected {
				return fmt.Errorf("rank index length mismatch")
			}
			for i, entry := range list {
				m, e := object(entry)
				if e != nil {
					return e
				}
				trader := str(m["leadPortfolioId"])
				pnl, e := decimal(m["pnl"])
				if trader == "" || allIDs[trader] || e != nil {
					return fmt.Errorf("rank identity or pnl invalid")
				}
				allIDs[trader] = true
				if previousPnl.Known() {
					cmp, e := previousPnl.Cmp(pnl)
					if e != nil || cmp < 0 {
						return fmt.Errorf("rank order mismatch")
					}
				}
				previousPnl = pnl
				if i >= expected {
					continue
				}
				rank++
				r := indexed[i]
				if r.rank != rank || r.index != i || r.id != trader || r.pnl != pnl.String() {
					return fmt.Errorf("rank item readback mismatch")
				}
				ts := time.UnixMilli(pageAt).UTC().Format(time.RFC3339Nano)
				rec, e := w.put("runtime-ranking", request, fmt.Sprintf("/data/list/%d", i), "binance_copy", trader, "ranking", id, hash, &ts, m, true)
				if e != nil {
					return e
				}
				if rec == "" {
					return fmt.Errorf("rank normalization failed")
				}
				if e = w.exec("INSERT INTO ranking_entry VALUES(?,?,?,?)", id, rank, trader, rec); e != nil {
					return e
				}
				current.ranks[trader] = rank
			}
		}
		var pages, items int
		if err = s.db.QueryRowContext(w.ctx, "SELECT (SELECT count(*) FROM m01_rank_page WHERE job_id=?),(SELECT count(*) FROM m01_rank_item WHERE job_id=?)", id, id).Scan(&pages, &items); err != nil {
			return err
		}
		if rank != 1000 || pages != 34 || items != 1000 {
			return fmt.Errorf("incomplete ranking")
		}
		for trader, r := range current.ranks {
			if inTop(r, 100) {
				eligible[trader] = true
			}
		}
		if previous != nil {
			// Iterate only enrolled history; do not turn ordinary Top1000 churn
			// into research events. The interval is observation bounds, not an
			// asserted exact entry/exit date.
			ids := make([]string, 0, len(eligible))
			for id := range eligible {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			for _, trader := range ids {
				a, b := previous.ranks[trader], current.ranks[trader]
				var events []string
				if !inTop(a, 100) && inTop(b, 100) {
					events = append(events, "enter_top100")
				}
				if inTop(a, 100) && !inTop(b, 100) {
					events = append(events, "exit_top100")
				}
				if !inTop(a, 1000) && inTop(b, 1000) && seenEver[trader] {
					events = append(events, "return_top1000")
				}
				if inTop(a, 1000) && !inTop(b, 1000) {
					events = append(events, "exit_top1000")
				}
				gap := current.at-previous.at > int64(24*time.Hour/time.Millisecond)
				for _, event := range events {
					if err = w.exec("INSERT INTO ranking_event VALUES(?,?,?,?,?,?,?,?,?)", previous.id, current.id, trader, event, nullableRank(a), nullableRank(b), previous.at, current.at, gap); err != nil {
						return err
					}
				}
			}
		}
		for trader := range current.ranks {
			seenEver[trader] = true
		}
		if len(seenEver) > 100000 || len(eligible) > 100000 {
			return fmt.Errorf("ranking identity bound exceeded")
		}
		previous = &current
	}
	// Detect complete jobs with no page, and disclose incomplete jobs.
	var all, complete int
	if err = s.db.QueryRowContext(w.ctx, "SELECT count(*),coalesce(sum(CASE WHEN state='complete' THEN 1 ELSE 0 END),0) FROM m01_rank_job").Scan(&all, &complete); err != nil {
		return err
	}
	var published int
	if err = w.tx.QueryRowContext(w.ctx, "SELECT count(*) FROM ranking_publication").Scan(&published); err != nil {
		return err
	}
	if published != complete {
		return fmt.Errorf("complete ranking job missing publication")
	}
	if err = w.tally("runtime-ranking", "jobs", "excluded_noncomplete", int64(all-complete)); err != nil {
		return err
	}
	return nil
}
