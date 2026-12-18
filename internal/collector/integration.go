package collector

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/legacy"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

// RuntimeAudit is an aggregate-only offline report. Complete means the
// persisted evidence passed these checks, not that every source has full coverage.
type RuntimeAudit struct {
	Complete, Quiescent                                bool
	RuntimeVersion                                     int
	SeedMatched                                        *bool
	SeedIdentities, VerifiedRankJobs, VerifiedDeepJobs int
	VerifiedRankRows, VerifiedObservations             int64
	Tables                                             map[string]TableDigest
	Issues                                             map[string]int
	Gaps                                               map[string]int
	Guards                                             map[string]GuardAudit
	LogicalSHA256                                      string
}
type TableDigest struct {
	Rows   int64
	SHA256 string
}
type GuardAudit struct {
	LegacyRequests, LiveRequests, UnknownRequests int
	BudgetViolations, IntervalViolations          int
	HandoffVerified                               bool
	LatestSealMatches                             bool
	AccessBlocked                                 bool
	BlockUntilMS                                  int64
}

// auditOpen never invokes storage.Open or a migration. Read-only BEGIN gives
// one consistent SQLite view (including committed WAL), not filesystem copying.
func auditOpen(ctx context.Context, path string) (*sql.DB, string, error) {
	if path == "" {
		return nil, "", fmt.Errorf("runtime path required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, "", err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, "", err
	}
	if !info.Mode().IsRegular() {
		return nil, "", fmt.Errorf("not a regular runtime file")
	}
	p := filepath.ToSlash(abs)
	if runtime.GOOS == "windows" && !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	u := url.URL{Scheme: "file", Path: p, RawQuery: "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, "", err
	}
	db.SetMaxOpenConns(1)
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, "", err
	}
	return db, abs, nil
}
func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func hashField(h hash.Hash, v any) error {
	// Length, type and exact SQLite bytes prevent NULL/text/blob or boundary ambiguity.
	var raw []byte
	switch x := v.(type) {
	case []byte:
		raw = x
	case string:
		raw = []byte(x)
	default:
		var e error
		raw, e = json.Marshal(v)
		if e != nil {
			return e
		}
	}
	fmt.Fprintf(h, "%T:%d:", v, len(raw))
	_, err := h.Write(raw)
	return err
}
func digestTable(ctx context.Context, tx *sql.Tx, table string) (TableDigest, error) {
	var out TableDigest
	cols, err := tx.QueryContext(ctx, "PRAGMA table_info("+quoteIdent(table)+")")
	if err != nil {
		return out, err
	}
	var names []string
	pk := map[int]string{}
	for cols.Next() {
		var cid, notnull, order int
		var name, typ string
		var def any
		if err = cols.Scan(&cid, &name, &typ, &notnull, &def, &order); err != nil {
			cols.Close()
			return out, err
		}
		names = append(names, quoteIdent(name))
		if order > 0 {
			pk[order] = quoteIdent(name)
		}
	}
	err = cols.Err()
	cols.Close()
	if err != nil {
		return out, err
	}
	if len(names) == 0 {
		return out, ErrConflict
	}
	var sortCols []string
	for i := 1; i <= len(pk); i++ {
		if pk[i] == "" {
			return out, ErrConflict
		}
		sortCols = append(sortCols, pk[i])
	}
	if len(sortCols) == 0 {
		sortCols = names
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+strings.Join(names, ",")+" FROM "+quoteIdent(table)+" ORDER BY "+strings.Join(sortCols, ","))
	if err != nil {
		return out, err
	}
	defer rows.Close()
	h := sha256.New()
	for _, name := range names {
		if err := hashField(h, name); err != nil {
			return out, err
		}
	}
	vals := make([]any, len(names))
	ptr := make([]any, len(names))
	for i := range ptr {
		ptr[i] = &vals[i]
	}
	for rows.Next() {
		if err = rows.Scan(ptr...); err != nil {
			return out, err
		}
		for _, v := range vals {
			if err = hashField(h, v); err != nil {
				return out, err
			}
		}
		out.Rows++
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	out.SHA256 = hex.EncodeToString(h.Sum(nil))
	return out, nil
}
func eachJob(ctx context.Context, tx *sql.Tx, table string, visit func(string) error) error {
	last := ""
	for {
		rows, err := tx.QueryContext(ctx, "SELECT id FROM "+table+" WHERE id>? ORDER BY id LIMIT 128", last)
		if err != nil {
			return err
		}
		ids := make([]string, 0, 128)
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		for _, id := range ids {
			if err = ctx.Err(); err != nil {
				return err
			}
			if err = visit(id); err != nil {
				return err
			}
			last = id
		}
	}
}
func auditGuard(ctx context.Context, tx *sql.Tx, path, instance, source string, now int64) (GuardAudit, error) {
	var a GuardAudit
	g, err := readSourceGuard(ctx, tx, source)
	if err != nil {
		return a, err
	}
	a.AccessBlocked = g.blocked
	a.BlockUntilMS = g.blockUntil
	var raw []byte
	if err = tx.QueryRowContext(ctx, "SELECT legacy_state FROM m01_guard WHERE source=?", source).Scan(&raw); err != nil {
		return a, err
	}
	if digest(raw) != g.stateHash {
		return a, ErrConflict
	}
	_, _, old, err := parseSourceGuard(g.config, raw, now, source)
	if err != nil {
		return a, err
	}
	var cfg oldConfig
	if err = json.Unmarshal(g.config, &cfg); err != nil {
		return a, err
	}
	family := "binance"
	if source == Radar {
		family = Radar
	}
	type charge struct {
		at       int64
		endpoint string
	}
	var window []charge
	counts := map[string]int{}
	var prev int64
	lastID := ""
	rows, err := tx.QueryContext(ctx, "SELECT id,endpoint,at_ms,outcome FROM m01_request WHERE source=? ORDER BY at_ms,id", source)
	if err != nil {
		return a, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, endpoint, outcome string
		var at int64
		if err = rows.Scan(&id, &endpoint, &at, &outcome); err != nil {
			return a, err
		}
		for len(window) > 0 && window[0].at <= at-hourMS {
			counts[window[0].endpoint]--
			window = window[1:]
		}
		if outcome == "legacy" {
			expected := fmt.Sprintf("legacy:%06d:%d", a.LegacyRequests, at)
			if source == Radar {
				expected = "radar:" + expected
			}
			if a.LegacyRequests >= len(old.Requests) || old.Requests[a.LegacyRequests] != at || id != expected || endpoint != "legacy" || lastID != "" {
				return a, ErrConflict
			}
			a.LegacyRequests++
		} else {
			a.LiveRequests++
			if outcome == "unknown" || outcome == "reserved" {
				a.UnknownRequests++
			}
			if at <= 0 || at > now || at > g.lastClock || prev > 0 && at-prev < g.interval {
				a.IntervalViolations++
			}
			limit := g.limit
			if endpoint != Ranking {
				limit -= g.rankingReserve
			}
			ceiling := cfg.Endpoints[family][endpoint]
			if endpoint == Ranking && source == Binance {
				ceiling = g.endpointLimit
			}
			if len(window) >= limit || ceiling < 1 || counts[endpoint]+counts["legacy"] >= min(ceiling, g.limit) {
				a.BudgetViolations++
			}
			lastID = id
		}
		prev = at
		window = append(window, charge{at, endpoint})
		counts[endpoint]++
	}
	if err = rows.Err(); err != nil {
		return a, err
	}
	if a.LegacyRequests != len(old.Requests) {
		return a, ErrConflict
	}
	a.LatestSealMatches = lastID == "" || lastID == g.seal
	// Copy/backup paths intentionally fail ownership check; this is separate from
	// evidence integrity and never authorizes changing the external seal.
	a.HandoffVerified = (&Store{path: path, instance: instance}).verifyHandoff(g) == nil
	return a, nil
}

// AuditRuntime is network-free and does not repair, advance, or authorize.
func AuditRuntime(ctx context.Context, path, compact string, clock domain.Clock) (RuntimeAudit, error) {
	out := RuntimeAudit{Tables: map[string]TableDigest{}, Issues: map[string]int{}, Gaps: map[string]int{}, Guards: map[string]GuardAudit{}}
	if clock == nil {
		return out, fmt.Errorf("clock required")
	}
	var seed *legacy.RuntimeSeeds
	if compact != "" {
		s, err := legacy.ReadRuntimeSeeds(ctx, compact)
		if err != nil {
			return out, err
		}
		seed = &s
	}
	db, abs, err := auditOpen(ctx, path)
	if err != nil {
		return out, err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	var instance, ddl, seedHash, seedImport, lineage string
	var policyRaw []byte
	var app, public int
	if err = tx.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
		return out, err
	}
	if err = tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&public); err != nil {
		return out, err
	}
	if app != 0x47545632 || public != storage.SchemaVersion {
		return out, fmt.Errorf("not current GoTrade V2 runtime")
	}
	if err = tx.QueryRowContext(ctx, "SELECT version,ddl_hash,instance,seed_hash,seed_import,lineage,policy FROM m01_runtime_meta WHERE id=1").Scan(&out.RuntimeVersion, &ddl, &instance, &seedHash, &seedImport, &lineage, &policyRaw); err != nil {
		return out, err
	}
	var policy Policy
	if out.RuntimeVersion != 2 || ddl != runtimeV2Hash() || !validID(instance) || json.Unmarshal(policyRaw, &policy) != nil || policy.validate() != nil {
		return out, ErrConflict
	}
	var integrity string
	if err = tx.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		return out, err
	}
	if integrity != "ok" {
		return out, fmt.Errorf("SQLite integrity check failed")
	}
	check := func(name, query string) error {
		var n int
		if e := tx.QueryRowContext(ctx, query).Scan(&n); e != nil {
			return e
		}
		if n > 0 {
			out.Issues[name] = n
		}
		return nil
	}
	checks := []struct{ name, query string }{
		{"foreign_keys", "SELECT count(*) FROM pragma_foreign_key_check"},
		{"request_link", `SELECT count(*) FROM m01_request r LEFT JOIN m01_deep_attempt a ON a.request_id=r.id WHERE (r.outcome='legacy' AND (r.job_id IS NOT NULL OR a.job_id IS NOT NULL OR r.endpoint<>'legacy')) OR (r.outcome<>'legacy' AND ((r.job_id IS NULL)=(a.job_id IS NULL) OR r.request_json IS NULL OR r.page IS NULL OR r.generation IS NULL OR (r.outcome='success' AND (r.response_hash IS NULL OR r.http_status IS NOT 200))))`},
		{"ranking_attempt_count", `SELECT count(*) FROM m01_rank_job j WHERE j.used<>(SELECT count(*) FROM m01_request r WHERE r.job_id=j.id) OR j.used>j.budget OR j.next_page<>1+(SELECT count(*) FROM m01_rank_page p WHERE p.job_id=j.id)`},
		{"rank_success_link", `SELECT count(*) FROM m01_request r WHERE r.job_id IS NOT NULL AND r.outcome='success' AND NOT EXISTS(SELECT 1 FROM m01_rank_page p WHERE p.request_id=r.id AND p.job_id=r.job_id AND p.page=r.page)`},
		{"deep_success_link", `SELECT count(*) FROM m01_deep_attempt a JOIN m01_request r ON r.id=a.request_id WHERE r.outcome='success' AND NOT EXISTS(SELECT 1 FROM m01_deep_page p WHERE p.request_id=r.id AND p.job_id=a.job_id AND p.page=a.page)`},
		{"deep_page_link", `SELECT count(*) FROM m01_deep_page p JOIN m01_request r ON r.id=p.request_id JOIN m01_deep_attempt a ON a.request_id=p.request_id WHERE r.outcome<>'success' OR a.job_id<>p.job_id OR a.page<>p.page OR p.observed_ms IS NOT r.finished_ms`},
		{"observation_link", `SELECT count(*) FROM m01_deep_observation o WHERE NOT EXISTS(SELECT 1 FROM m01_deep_page p WHERE p.request_id=o.request_id AND p.observed_ms=o.observed_ms)`},
		{"revision_link", `SELECT count(*) FROM m01_deep_revision d WHERE NOT EXISTS(SELECT 1 FROM m01_deep_observation o WHERE o.request_id=d.first_request AND o.path=d.first_path AND o.source=d.source AND o.source_id=d.source_id AND o.kind=d.kind AND o.record_key=d.record_key AND o.content_hash=d.content_hash AND o.observed_ms=d.first_observed_ms)`},
		{"watermark_link", `SELECT count(*) FROM m01_deep_watermark w JOIN m01_deep_job j ON j.id=w.job_id WHERE j.state<>'complete' OR j.source<>w.source OR j.source_id<>w.source_id OR j.endpoint<>w.endpoint OR j.finished_ms IS NOT w.last_complete_ms OR (w.endpoint='orders' AND (w.covered_from_ms IS NULL OR w.covered_through_ms IS NULL OR w.covered_from_ms>=w.covered_through_ms))`},
		{"gap_link", `SELECT count(*) FROM m01_deep_job j LEFT JOIN m01_deep_gap g ON g.job_id=j.id WHERE (j.state IN ('failed','partial') AND g.job_id IS NULL) OR (g.job_id IS NOT NULL AND (j.state NOT IN ('failed','partial') OR g.reason<>j.reason OR g.window_start_ms IS NOT j.window_start_ms OR g.window_end_ms IS NOT j.window_end_ms))`},
		{"resolved_gap_link", `SELECT count(*) FROM m01_deep_gap g JOIN m01_deep_job j ON j.id=g.job_id LEFT JOIN m01_deep_job r ON r.id=g.resolved_by WHERE g.resolved_by IS NOT NULL AND (j.endpoint<>'orders' OR r.state IS NOT 'complete' OR r.source<>j.source OR r.source_id<>j.source_id OR r.endpoint<>j.endpoint OR r.finished_ms<j.finished_ms OR r.window_end_ms<=j.window_start_ms OR r.window_start_ms>=j.window_end_ms)`},
		{"publication_link", `SELECT count(*) FROM m01_source_status s LEFT JOIN m01_rank_job j ON j.id=s.publication WHERE s.publication IS NOT NULL AND (j.state IS NOT 'complete' OR s.source<>'binance_copy' OR s.published_ms IS NULL)`},
		{"latest_member_link", `SELECT count(*) FROM m01_source_status s JOIN m01_rank_item i ON i.job_id=s.publication LEFT JOIN m01_member m ON m.source='binance_copy' AND m.source_id=i.source_id WHERE m.last_batch IS NOT i.job_id OR m.rank_number IS NOT i.rank_number OR (i.rank_number<=100 AND (m.qualification IS NOT 'historical_verified' OR m.activity IS NOT 'core'))`},
		{"rank_page_time", `SELECT count(*) FROM m01_rank_page p JOIN m01_request r ON r.id=p.request_id WHERE p.observed_ms IS NOT r.finished_ms`},
		{"unqualified_deep", `SELECT count(*) FROM m01_deep_job j LEFT JOIN m01_member m ON m.source=j.source AND m.source_id=j.source_id WHERE j.source_id<>'' AND m.qualification IS NOT 'historical_verified'`},
	}
	for _, c := range checks {
		if err = check(c.name, c.query); err != nil {
			return out, fmt.Errorf("%s check: %w", c.name, err)
		}
	}
	var busy int
	if err = tx.QueryRowContext(ctx, "SELECT (SELECT count(*) FROM m01_request WHERE outcome='reserved')+(SELECT count(*) FROM m01_rank_job WHERE state='running')+(SELECT count(*) FROM m01_deep_job WHERE state='running')").Scan(&busy); err != nil {
		return out, err
	}
	out.Quiescent = busy == 0
	// Check payload bytes including failed/late responses, one BLOB at a time.
	rows, err := tx.QueryContext(ctx, "SELECT hash,raw FROM m01_payload")
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var h string
		var raw []byte
		if err = rows.Scan(&h, &raw); err != nil {
			rows.Close()
			return out, err
		}
		if digest(raw) != h {
			out.Issues["payload_sha256"]++
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, err
	}
	if err = eachJob(ctx, tx, "m01_rank_job", func(id string) error {
		var state string
		var pages int
		if e := tx.QueryRowContext(ctx, "SELECT state,next_page-1 FROM m01_rank_job WHERE id=?", id).Scan(&state, &pages); e != nil {
			return e
		}
		if state == "complete" && pages != Pages {
			out.Issues["rank_readback"]++
			return nil
		}
		ranks, e := verifiedRankPrefix(ctx, tx, id, pages)
		if e != nil {
			out.Issues["rank_readback"]++
			return nil
		}
		out.VerifiedRankJobs++
		out.VerifiedRankRows += int64(len(ranks))
		return nil
	}); err != nil {
		return out, err
	}
	if err = eachJob(ctx, tx, "m01_deep_job", func(id string) error {
		a, e := auditDeep(ctx, tx, id)
		if e != nil {
			out.Issues["deep_readback"]++
			return nil
		}
		out.VerifiedDeepJobs++
		out.VerifiedObservations += int64(a.VerifiedObservations)
		return nil
	}); err != nil {
		return out, err
	}
	// Re-prove resolved order windows from complete traversals, never a row count.
	if err = eachJob(ctx, tx, "m01_deep_job", func(id string) error {
		var resolved *string
		e := tx.QueryRowContext(ctx, "SELECT resolved_by FROM m01_deep_gap WHERE job_id=?", id).Scan(&resolved)
		if errors.Is(e, sql.ErrNoRows) || e == nil && resolved == nil {
			return nil
		}
		if e != nil {
			return e
		}
		j, e := scanDeep(tx.QueryRowContext(ctx, deepSelect+" WHERE id=?", id))
		if e != nil {
			return e
		}
		if j.WindowStartMS == nil || j.WindowEndMS == nil {
			out.Issues["resolved_gap_coverage"]++
			return nil
		}
		lo, hi, _, e := uncoveredOrderWindow(ctx, tx, j)
		if e != nil {
			return e
		}
		if lo < hi {
			out.Issues["resolved_gap_coverage"]++
		}
		return nil
	}); err != nil {
		return out, err
	}
	// Validate permanent proofs and source stability without equating active authorization with history.
	seedMap := map[string]legacy.RuntimeSeed{}
	if seed != nil {
		for _, x := range seed.Items {
			seedMap[x.StableID] = x
		}
		matched := seed.SHA256 == seedHash && seed.ImportID == seedImport && seed.Lineage == lineage
		out.SeedMatched = &matched
	}
	rows, err = tx.QueryContext(ctx, "SELECT source,source_id,stable_id,qualification,proof_ref,qualified_at_ms,seed_proof FROM m01_member ORDER BY source,source_id")
	if err != nil {
		return out, err
	}
	// Buffer only identities, already bounded by the seed/collector capacity policy.
	type proofRow struct {
		source, id, stable, qualification, ref string
		at                                     *int64
		raw                                    []byte
	}
	var members []proofRow
	for rows.Next() {
		var p proofRow
		if err = rows.Scan(&p.source, &p.id, &p.stable, &p.qualification, &p.ref, &p.at, &p.raw); err != nil {
			rows.Close()
			return out, err
		}
		if len(members) >= 200000 {
			rows.Close()
			return out, fmt.Errorf("audit member bound exceeded")
		}
		members = append(members, p)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, err
	}
	for _, p := range members {
		if stableID(p.source, p.id) != p.stable || !validID(p.id) || (p.source != Binance && p.source != Radar) {
			out.Issues["member_identity"]++
		}
		var old legacy.HistoricalProof
		if p.raw != nil {
			out.SeedIdentities++
			if json.Unmarshal(p.raw, &old) != nil || old.Source != p.source || old.SourceID != p.id {
				out.Issues["seed_proof"]++
			}
			if seed != nil {
				x, ok := seedMap[p.stable]
				expected, _ := json.Marshal(x.Proof)
				if !ok || string(expected) != string(p.raw) {
					*out.SeedMatched = false
				}
				delete(seedMap, p.stable)
			}
		}
		if p.qualification != "historical_verified" {
			if p.at != nil || (p.raw != nil && (old.State != p.qualification || p.ref != "legacy:"+seedImport+":"+digest(p.raw))) || (p.raw == nil && (p.qualification != "not_confirmed" || p.ref != "")) {
				out.Issues["qualification"]++
			}
			continue
		}
		if p.at == nil {
			out.Issues["qualification"]++
			continue
		}
		if strings.HasPrefix(p.ref, "legacy:") {
			if old.State != "historical_verified" || p.ref != "legacy:"+seedImport+":"+digest(p.raw) || old.ObservedAt == nil {
				out.Issues["qualification"]++
				continue
			}
			// Old verified proof timestamps are preserved, not inferred from recent observations.
			t, e := parseProofTime(*old.ObservedAt)
			if e != nil || t != *p.at {
				out.Issues["qualification"]++
			}
			continue
		}
		var ok bool
		if p.source == Binance {
			err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM m01_rank_item i JOIN m01_rank_job j ON j.id=i.job_id JOIN m01_lifecycle_event e ON e.batch=j.id AND e.source='binance_copy' AND e.source_id=i.source_id AND e.kind='historical_qualified' WHERE j.state='complete' AND i.rank_number<=100 AND i.source_id=? AND ?=j.id||':'||i.source_id AND e.at_ms=?)`, p.id, p.ref, *p.at).Scan(&ok)
		} else {
			err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM m01_deep_observation o JOIN m01_radar_event e ON e.request_id=o.request_id AND e.source_id=o.source_id AND e.kind='historical_qualified' WHERE o.source='911quant' AND o.source_id=? AND ?=o.request_id||':'||o.path AND e.observed_ms=?)`, p.id, p.ref, *p.at).Scan(&ok)
		}
		if err != nil {
			return out, err
		}
		if !ok {
			out.Issues["qualification"]++
		}
	}
	if seed != nil && (!*out.SeedMatched || len(seedMap) != 0) {
		*out.SeedMatched = false
		out.Issues["seed_mismatch"]++
	}
	for _, source := range []string{Binance, Radar} {
		a, e := auditGuard(ctx, tx, abs, instance, source, clock.Now().UnixMilli())
		if errors.Is(e, sql.ErrNoRows) {
			out.Issues["missing_guard"]++
			continue
		}
		if e != nil {
			out.Issues["guard_ledger"]++
			continue
		}
		out.Guards[source] = a
		if a.BudgetViolations > 0 {
			out.Issues["budget"] += a.BudgetViolations
		}
		if a.IntervalViolations > 0 {
			out.Issues["interval"] += a.IntervalViolations
		}
		if !a.LatestSealMatches {
			out.Issues["latest_seal"]++
		}
	}
	rows, err = tx.QueryContext(ctx, "SELECT reason,count(*) FROM m01_deep_gap WHERE resolved_by IS NULL GROUP BY reason")
	if err != nil {
		return out, err
	}
	for rows.Next() {
		var reason string
		var n int
		if err = rows.Scan(&reason, &n); err != nil {
			rows.Close()
			return out, err
		}
		out.Gaps[reason] = n
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, err
	}
	// Logical digest includes all real tables, schema names and definitions, not
	// page allocation or path. VACUUM INTO and restore can change file bytes.
	rows, err = tx.QueryContext(ctx, "SELECT name,type,sql FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' AND sql IS NOT NULL ORDER BY name")
	if err != nil {
		return out, err
	}
	var tables []string
	h := sha256.New()
	for rows.Next() {
		var name, typ, ddl string
		if err = rows.Scan(&name, &typ, &ddl); err != nil {
			rows.Close()
			return out, err
		}
		if typ == "table" {
			tables = append(tables, name)
		}
		_ = hashField(h, typ)
		_ = hashField(h, name)
		_ = hashField(h, ddl)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return out, err
	}
	for _, table := range tables {
		d, e := digestTable(ctx, tx, table)
		if e != nil {
			return out, e
		}
		out.Tables[table] = d
		_ = hashField(h, table)
		_ = hashField(h, d.Rows)
		_ = hashField(h, d.SHA256)
	}
	out.LogicalSHA256 = hex.EncodeToString(h.Sum(nil))
	out.Complete = len(out.Issues) == 0 && out.Quiescent
	if !out.Complete {
		return out, fmt.Errorf("runtime audit failed or not quiescent")
	}
	return out, nil
}
func parseProofTime(s string) (int64, error) {
	t, e := time.Parse(time.RFC3339Nano, s)
	return t.UnixMilli(), e
}

type RuntimeComparison struct {
	Equal       bool
	Left, Right RuntimeAudit
}

func CompareRuntime(ctx context.Context, left, right string, clock domain.Clock) (RuntimeComparison, error) {
	var r RuntimeComparison
	a, e := AuditRuntime(ctx, left, "", clock)
	r.Left = a
	if e != nil {
		return r, e
	}
	b, e := AuditRuntime(ctx, right, "", clock)
	r.Right = b
	if e != nil {
		return r, e
	}
	r.Equal = a.LogicalSHA256 == b.LogicalSHA256
	if !r.Equal {
		return r, fmt.Errorf("runtime logical snapshots differ; never reset guard or replace live path")
	}
	return r, nil
}
