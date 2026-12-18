package collector

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const (
	rankingURL       = "https://www.binance.com/bapi/futures/v1/friendly/future/copy-trade/home-page/query-list"
	maxResponseBytes = 4 << 20
)

type requestDTO struct {
	PageNumber    int    `json:"pageNumber"`
	PageSize      int    `json:"pageSize"`
	TimeRange     string `json:"timeRange"`
	DataType      string `json:"dataType"`
	FavoriteOnly  bool   `json:"favoriteOnly"`
	HideFull      bool   `json:"hideFull"`
	Nickname      string `json:"nickname"`
	Order         string `json:"order"`
	UserAsset     int    `json:"userAsset"`
	PortfolioType string `json:"portfolioType"`
}

func rankingRequest(page int) ([]byte, error) {
	if page < 1 || page > Pages {
		return nil, fmt.Errorf("invalid ranking page")
	}
	return json.Marshal(requestDTO{PageNumber: page, PageSize: PageSize, TimeRange: "90D", DataType: "PNL", Order: "DESC", PortfolioType: "PUBLIC"})
}

type entry struct {
	id  string
	pnl domain.Decimal
	raw json.RawMessage
}

type rankingPage struct {
	total   int
	length  int
	entries []entry
	allIDs  []string // includes the unindexed tail of the final page
}

// uniqueObject rejects ambiguous duplicate JSON keys rather than silently
// accepting the final occurrence of a source ID or a business status.
func uniqueObject(raw []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	t, err := d.Token()
	if err != nil || t != json.Delim('{') {
		return nil, fmt.Errorf("expected JSON object")
	}
	m := make(map[string]json.RawMessage)
	for d.More() {
		k, err := d.Token()
		if err != nil {
			return nil, err
		}
		key, ok := k.(string)
		if !ok {
			return nil, fmt.Errorf("invalid JSON key")
		}
		if _, ok := m[key]; ok {
			return nil, fmt.Errorf("duplicate JSON key")
		}
		var v json.RawMessage
		if err := d.Decode(&v); err != nil {
			return nil, err
		}
		m[key] = v
	}
	if t, err := d.Token(); err != nil || t != json.Delim('}') {
		return nil, fmt.Errorf("invalid JSON object")
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("trailing JSON")
	}
	return m, nil
}

func parsePNL(raw json.RawMessage) (domain.Decimal, error) {
	s := string(raw)
	if len(raw) > 0 && raw[0] == '"' {
		if err := json.Unmarshal(raw, &s); err != nil {
			return domain.Decimal{}, err
		}
	}
	if len(s) > 128 {
		return domain.Decimal{}, fmt.Errorf("PNL too large")
	}
	// Bounded exponent expansion; no binary floating point.
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp, err := strconv.Atoi(s[i+1:])
		if err != nil || exp < -64 || exp > 128 {
			return domain.Decimal{}, fmt.Errorf("PNL exponent out of range")
		}
		mantissa := s[:i]
		if _, err := domain.ParseDecimal(mantissa); err != nil {
			return domain.Decimal{}, err
		}
		sign := ""
		if strings.HasPrefix(mantissa, "-") {
			sign, mantissa = "-", mantissa[1:]
		}
		whole, frac, _ := strings.Cut(mantissa, ".")
		digits := whole + frac
		point := len(whole) + exp
		switch {
		case point <= 0:
			s = sign + "0." + strings.Repeat("0", -point) + digits
		case point >= len(digits):
			s = sign + digits + strings.Repeat("0", point-len(digits))
		default:
			s = sign + digits[:point] + "." + digits[point:]
		}
	}
	return domain.ParseDecimal(s)
}

// parsePage keeps all raw bytes in the response evidence, including the
// unavoidable tail of the last 30-row page, but indexes only ranks 1..1000.
func parsePage(raw []byte, page int) (rankingPage, error) {
	var p rankingPage
	if page < 1 || page > Pages || len(raw) == 0 || len(raw) > maxResponseBytes {
		return p, fmt.Errorf("invalid response size or page")
	}
	m, err := uniqueObject(raw)
	if err != nil {
		return p, err
	}
	var code string
	var success bool
	if err := json.Unmarshal(m["code"], &code); err != nil || code != "000000" {
		return p, fmt.Errorf("source business failure")
	}
	if err := json.Unmarshal(m["success"], &success); err != nil || !success {
		return p, fmt.Errorf("source did not report success")
	}
	data, err := uniqueObject(m["data"])
	if err != nil {
		return p, err
	}
	if err := json.Unmarshal(data["total"], &p.total); err != nil || p.total < Top {
		return p, fmt.Errorf("unverified total coverage")
	}
	var list []json.RawMessage
	if err := json.Unmarshal(data["list"], &list); err != nil || list == nil {
		return p, fmt.Errorf("missing source list")
	}
	offset := (page - 1) * PageSize
	expected := min(PageSize, p.total-offset)
	if len(list) != expected {
		return p, fmt.Errorf("source page length mismatch")
	}
	p.length = len(list)
	seen := make(map[string]bool)
	var previous domain.Decimal
	for i, rawItem := range list {
		obj, err := uniqueObject(rawItem)
		if err != nil {
			return p, err
		}
		var id string
		if err := json.Unmarshal(obj["leadPortfolioId"], &id); err != nil || !validID(id) || seen[id] {
			return p, fmt.Errorf("invalid or repeated ranking identity")
		}
		seen[id] = true
		p.allIDs = append(p.allIDs, id)
		pnl, err := parsePNL(obj["pnl"])
		if err != nil || !pnl.Known() {
			return p, fmt.Errorf("ranking PNL missing or invalid")
		}
		if previous.Known() {
			cmp, err := previous.Cmp(pnl)
			if err != nil || cmp < 0 {
				return p, fmt.Errorf("PNL descending order not verified")
			}
		}
		previous = pnl
		if offset+i < Top {
			p.entries = append(p.entries, entry{id: id, pnl: pnl, raw: rawItem})
		}
	}
	return p, nil
}

type response struct {
	raw    []byte
	status int
	retry  string
	reason string
}

type sender func(context.Context, []byte) response

func sendHTTP(client *http.Client) sender {
	return func(ctx context.Context, request []byte) response {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, rankingURL, bytes.NewReader(request))
		if err != nil {
			return response{reason: "request_build_failure"}
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Accept-Encoding", "identity")
		req.Header.Set("User-Agent", "GoTradeV2/1.5")
		res, err := client.Do(req)
		if err != nil {
			return response{reason: "transport_error"}
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
		out := response{raw: raw, status: res.StatusCode, retry: res.Header.Get("Retry-After")}
		if err != nil {
			out.reason = "body_read_failure"
		} else if len(raw) > maxResponseBytes {
			out.reason = "body_size_limit"
		} else if res.StatusCode != http.StatusOK {
			out.reason = "http_failure"
		}
		return out
	}
}

// storeResult writes the original bounded response (or clearly labeled
// incomplete prefix) even when a page fails validation. Receipt, page progress
// and final atomic publication never precede durable evidence.
func (s *Store) storeResult(ctx context.Context, l lease, r reservation, response response) (string, error) {
	reason := response.reason
	var parsed rankingPage
	if reason == "" {
		if response.status != http.StatusOK {
			reason = "http_failure"
		} else {
			var err error
			parsed, err = parsePage(response.raw, r.page)
			if err != nil {
				reason = "invalid_ranking_response"
			}
		}
	}
	err := s.db.Write(ctx, func(tx *sql.Tx) error {
		now := s.clock.Now().UnixMilli()
		var outcome string
		var job string
		var gen int64
		var page int
		if err := tx.QueryRowContext(ctx, "SELECT outcome,job_id,generation,page FROM m01_request WHERE id=?", r.id).Scan(&outcome, &job, &gen, &page); err != nil {
			return err
		}
		if (outcome != "reserved" && outcome != "unknown") || job != l.job || gen != l.generation || page != r.page {
			return ErrConflict
		}
		g, err := readGuard(ctx, tx)
		if err != nil {
			return err
		}
		var hash *string
		if response.raw != nil {
			h := digest(response.raw)
			hash = &h
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_payload VALUES(?,?) ON CONFLICT(hash) DO NOTHING", h, response.raw); err != nil {
				return err
			}
			var stored []byte
			if err := tx.QueryRowContext(ctx, "SELECT raw FROM m01_payload WHERE hash=?", h).Scan(&stored); err != nil {
				return err
			}
			if !bytes.Equal(stored, response.raw) {
				return ErrConflict
			}
		}
		j, leaseErr := checkLease(ctx, tx, l, now)
		late := outcome == "unknown" || errors.Is(leaseErr, ErrLease)
		if leaseErr != nil && !late {
			return leaseErr
		}
		if late {
			reason = "late_or_expired_response"
		} else if now < r.at || now < g.lastClock || now-j.CreatedMS > s.policy.MaxBatchAge.Milliseconds() || j.NextPage != r.page || g.seal != r.id {
			reason = "stale_batch_or_reservation"
		}
		if reason == "" {
			// The live source's reported population is not a snapshot token.
			// parsePage already requires each page to cover its requested
			// range and total >= Top. Keep that page's actual total instead
			// of rejecting harmless changes in the reported population.
			if r.page > 1 {
				var prior string
				if err := tx.QueryRowContext(ctx, "SELECT pnl FROM m01_rank_item WHERE job_id=? AND rank_number=?", job, (r.page-1)*PageSize).Scan(&prior); err != nil {
					return err
				}
				prev, err := domain.ParseDecimal(prior)
				if err != nil {
					return err
				}
				cmp, err := prev.Cmp(parsed.entries[0].pnl)
				if err != nil {
					return err
				}
				if cmp < 0 {
					reason = "cross_page_order_drift"
				}
			}
			for _, identity := range parsed.allIDs {
				var duplicate bool
				if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM m01_rank_item WHERE job_id=? AND source_id=?)", job, identity).Scan(&duplicate); err != nil {
					return err
				}
				if duplicate {
					reason = "cross_page_identity_duplicate"
				}
			}
		}
		if reason != "" {
			until, blocked, failures := failureBackoff(now, g, response.status, response.retry)
			if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET block_until_ms=?,blocked=?,failures=?,last_clock_ms=max(last_clock_ms,?) WHERE source=?", until, blocked, failures, now, Binance); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "UPDATE m01_request SET outcome='failed',http_status=?,response_hash=?,finished_ms=?,reason=? WHERE id=?", response.status, hash, now, reason, r.id); err != nil {
				return err
			}
			if !late || (j.State == "running" && j.Generation == l.generation) {
				return stopFailed(ctx, tx, job, reason)
			}
			return nil
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_request SET outcome='success',http_status=?,response_hash=?,finished_ms=? WHERE id=?", response.status, hash, now, r.id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_guard SET failures=0,last_clock_ms=? WHERE source=?", now, Binance); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_rank_page VALUES(?,?,?,?,?,?)", job, r.page, r.id, parsed.total, parsed.length, now); err != nil {
			return err
		}
		for i, item := range parsed.entries {
			rank := (r.page-1)*PageSize + i + 1
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_rank_item VALUES(?,?,?,?,?,?)", job, rank, item.id, r.page, i, item.pnl.String()); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, "UPDATE m01_rank_job SET first_total=coalesce(first_total,?),next_page=next_page+1 WHERE id=?", parsed.total, job); err != nil {
			return err
		}
		if r.page != Pages {
			return nil
		}
		ranks, err := verifiedRankSet(ctx, tx, job)
		if err != nil {
			reason = "batch_readback_failed"
			return stopFailed(ctx, tx, job, reason)
		}
		if err := s.applyPublication(ctx, tx, job, now, ranks); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "UPDATE m01_rank_job SET state='complete',owner=NULL,lease_until_ms=NULL,reason='' WHERE id=?", job)
		return err
	})
	return reason, err
}

func verifiedRankSet(ctx context.Context, tx *sql.Tx, id string) (map[string]int, error) {
	return verifiedRankPrefix(ctx, tx, id, Pages)
}

func verifiedRankPrefix(ctx context.Context, tx queryer, id string, pages int) (map[string]int, error) {
	var pageCount int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM m01_rank_page WHERE job_id=?", id).Scan(&pageCount); err != nil {
		return nil, err
	}
	if pages < 0 || pages > Pages || pageCount != pages {
		return nil, fmt.Errorf("incomplete ranking page evidence")
	}
	out := make(map[string]int, Top)
	var previous domain.Decimal
	var firstTotal *int
	if err := tx.QueryRowContext(ctx, "SELECT first_total FROM m01_rank_job WHERE id=?", id).Scan(&firstTotal); err != nil {
		return nil, err
	}
	allSeen := make(map[string]bool, Pages*PageSize)
	var lastObserved int64
	for page := 1; page <= pages; page++ {
		var raw, request []byte
		var hash string
		var observed int64
		var reported, length int
		err := tx.QueryRowContext(ctx, `SELECT b.raw,b.hash,r.request_json,p.total,p.length,p.observed_ms
FROM m01_rank_page p JOIN m01_request r ON r.id=p.request_id JOIN m01_payload b ON b.hash=r.response_hash
WHERE p.job_id=? AND p.page=? AND r.job_id=p.job_id AND r.page=p.page
AND r.source='binance_copy' AND r.endpoint='ranking' AND r.outcome='success' AND r.http_status=200`, id, page).Scan(
			&raw, &hash, &request, &reported, &length, &observed)
		if err != nil {
			return nil, err
		}
		expected, err := rankingRequest(page)
		if err != nil || !bytes.Equal(request, expected) || digest(raw) != hash || observed < lastObserved {
			return nil, fmt.Errorf("ranking page receipt conflict")
		}
		lastObserved = observed
		parsed, err := parsePage(raw, page)
		if err != nil || parsed.total != reported || parsed.length != length {
			return nil, fmt.Errorf("ranking page raw readback mismatch")
		}
		if page == 1 && (firstTotal == nil || *firstTotal != parsed.total) {
			return nil, fmt.Errorf("ranking first total readback mismatch")
		}
		// Cross-check every observed identity, including the raw-only
		// trailing rows on the final page. They can reveal page drift
		// even though they do not participate in Top1000 membership.
		for _, identity := range parsed.allIDs {
			if allSeen[identity] {
				return nil, fmt.Errorf("ranking page identity repeated")
			}
			allSeen[identity] = true
		}
		rows, err := tx.QueryContext(ctx, "SELECT rank_number,source_id,page_index,pnl FROM m01_rank_item WHERE job_id=? AND page=? ORDER BY rank_number", id, page)
		if err != nil {
			return nil, err
		}
		i := 0
		for rows.Next() {
			var rank, index int
			var identity, pnl string
			if err := rows.Scan(&rank, &identity, &index, &pnl); err != nil {
				rows.Close()
				return nil, err
			}
			if i >= len(parsed.entries) || index != i || rank != len(out)+1 || rank > Top || out[identity] != 0 ||
				identity != parsed.entries[i].id || pnl != parsed.entries[i].pnl.String() {
				rows.Close()
				return nil, fmt.Errorf("ranking item readback mismatch")
			}
			if previous.Known() {
				cmp, err := previous.Cmp(parsed.entries[i].pnl)
				if err != nil || cmp < 0 {
					rows.Close()
					return nil, fmt.Errorf("ranking PNL order drift")
				}
			}
			previous = parsed.entries[i].pnl
			out[identity] = rank
			i++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
		if i != len(parsed.entries) {
			return nil, fmt.Errorf("ranking item coverage mismatch")
		}
	}
	if len(out) != min(Top, pages*PageSize) {
		return nil, fmt.Errorf("incomplete ranking")
	}
	return out, nil
}

type Progress func(Job, string)

// RunRanking is the sole public live request path. The client does not follow
// redirects, use cookies, or retry on a reused connection. Access restrictions
// are respected; only an explicitly transferred guard can authorize a request.
func (s *Store) RunRanking(ctx context.Context, id string, progress Progress) (Job, error) {
	transport := &http.Transport{
		Proxy:                  http.ProxyFromEnvironment,
		DialContext:            (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
		TLSHandshakeTimeout:    10 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
		DisableKeepAlives:      true,
		DisableCompression:     true,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 25 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	wait := func(ctx context.Context, duration time.Duration) error {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	return s.runRanking(ctx, id, sendHTTP(client), wait, progress)
}

func (s *Store) runRanking(ctx context.Context, id string, send sender, wait func(context.Context, time.Duration) error, progress Progress) (Job, error) {
	if send == nil || wait == nil {
		return Job{}, fmt.Errorf("missing ranking transport")
	}
	l, job, err := s.acquire(ctx, id)
	if err != nil {
		return job, err
	}
	if job.State == "complete" {
		return job, nil
	}
	if job.State == "failed" {
		return job, fmt.Errorf("ranking batch failed: %s", job.Reason)
	}
	release := func(pause bool, reason string, cause error) (Job, error) {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err := s.release(cleanup, l, pause, reason)
		current, readErr := s.Job(cleanup, id)
		return current, errors.Join(cause, err, readErr)
	}
	for {
		if err := ctx.Err(); err != nil {
			return release(true, "canceled_at_boundary", err)
		}
		job, err = s.renew(ctx, l)
		if err != nil {
			return job, err
		}
		if job.StopRequested {
			return release(true, "operator_pause", nil)
		}
		if progress != nil {
			progress(job, "reserve")
		}
		r, err := s.reserveRanking(ctx, l)
		if err != nil {
			var deferred *WaitError
			if errors.As(err, &deferred) {
				delta := time.Duration(max(int64(1), deferred.UntilMS-s.clock.Now().UnixMilli())) * time.Millisecond
				if progress != nil {
					progress(job, deferred.Error())
				}
				// Long waits are durable deferrals, not active leases.
				if delta <= 30*time.Second && (job.Used == 0 || deferred.UntilMS-job.CreatedMS <= s.policy.MaxBatchAge.Milliseconds()) {
					if err := wait(ctx, delta); err != nil {
						return release(true, "canceled_at_boundary", err)
					}
					continue
				}
			}
			return release(false, "request_deferred_or_blocked", err)
		}
		// The reservation and seal are already durable. Always settle the
		// attempted request, even if cancellation arrives during transport.
		var result response
		if err := s.confirmSend(ctx, l, r); err != nil {
			result.reason = "pre_send_fence_rejected"
		} else {
			result = send(ctx, r.request)
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		reason, err := s.storeResult(cleanup, l, r, result)
		job, readErr := s.Job(cleanup, id)
		cancel()
		if err != nil || readErr != nil {
			return job, errors.Join(err, readErr)
		}
		if progress != nil {
			progress(job, "response_committed")
		}
		if reason != "" {
			return job, fmt.Errorf("ranking batch failed: %s", reason)
		}
		if job.State == "complete" {
			return job, nil
		}
	}
}
