package pipeline

import (
	"context"
	"fmt"
	"time"
)

// Preflight reads only the frozen inputs. It does not create a publication or
// confer decision eligibility. Count revisions, not repeated page observations.
type Readiness struct {
	SeedMatched      bool             `json:"seed_matched"`
	CompleteRankings int64            `json:"complete_rankings"`
	Versions         map[string]int64 `json:"versions"`
	FirstUTC         string           `json:"first_utc,omitempty"`
	LastUTC          string           `json:"last_utc,omitempty"`
	LastBeijing      string           `json:"last_beijing,omitempty"`
	Blockers         []string         `json:"blockers"`
}

func Preflight(ctx context.Context, opt Options) (Readiness, error) {
	p := Readiness{Versions: map[string]int64{}, Blockers: []string{}}
	r, err := openSnapshot(ctx, opt.Runtime, "runtime")
	if err != nil {
		return p, err
	}
	defer r.db.Close()
	if err = r.db.QueryRowContext(ctx, "SELECT count(*) FROM m01_rank_job WHERE state='complete'").Scan(&p.CompleteRankings); err != nil {
		return p, err
	}
	if p.CompleteRankings == 0 {
		p.Blockers = append(p.Blockers, "missing_ranking_publication")
	}
	rows, err := r.db.QueryContext(ctx, "SELECT source,kind,count(*),min(first_observed_ms),max(first_observed_ms) FROM m01_deep_revision GROUP BY source,kind ORDER BY source,kind")
	if err != nil {
		return p, err
	}
	defer rows.Close()
	var first, last int64
	for rows.Next() {
		var source, kind string
		var count, lo, hi int64
		if err = rows.Scan(&source, &kind, &count, &lo, &hi); err != nil {
			return p, err
		}
		p.Versions[source+"/"+kind] = count
		if kind == "order" || kind == "event" {
			if lo <= 0 || hi > 253402300799999 {
				return p, fmt.Errorf("invalid first observation timestamp")
			}
			if first == 0 || lo < first {
				first = lo
			}
			if hi > last {
				last = hi
			}
		}
	}
	if err = rows.Err(); err != nil {
		return p, err
	}
	if first > 0 {
		p.FirstUTC = time.UnixMilli(first).UTC().Format(time.RFC3339Nano)
		p.LastUTC = time.UnixMilli(last).UTC().Format(time.RFC3339Nano)
		p.LastBeijing = time.UnixMilli(last).In(time.FixedZone("Beijing", 8*3600)).Format(time.RFC3339Nano)
	}
	for _, k := range []string{"order", "event", "position"} {
		if p.Versions["binance_copy/"+k]+p.Versions["911quant/"+k] == 0 {
			p.Blockers = append(p.Blockers, "missing_runtime_"+k)
		}
	}
	stageLog(opt.Progress, "preflight: verify compact hash against runtime seed")
	path, err := staticFile(opt.Archive)
	if err != nil {
		return p, err
	}
	h, _, err := fingerprint(ctx, path)
	if err != nil {
		return p, err
	}
	p.SeedMatched = h == r.seedHash
	if !p.SeedMatched {
		p.Blockers = append(p.Blockers, "seed_sha_mismatch")
	}
	return p, r.unchanged(ctx)
}
