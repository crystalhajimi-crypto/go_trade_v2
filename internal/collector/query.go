package collector

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

type RankingItem struct {
	Rank     int
	SourceID string
	PNL      string
	Raw      json.RawMessage
}

type Publication struct {
	Batch       *string
	PublishedMS *int64
	Fresh       bool
	Scope       string
	Items       []RankingItem
}

// Latest is query-only. The pointer never selects a pending or failed batch,
// even when the last complete publication has become stale/unknown.
func (s *Store) Latest(ctx context.Context, limit int) (Publication, error) {
	out := Publication{Scope: "binance_copy/90D/PNL/DESC/PUBLIC"}
	if limit < 1 || limit > Top {
		return out, fmt.Errorf("ranking query limit must be 1..1000")
	}
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		var healthy bool
		if err := c.QueryRowContext(ctx, "SELECT publication,published_ms,healthy FROM m01_source_status WHERE source=?", Binance).Scan(&out.Batch, &out.PublishedMS, &healthy); err != nil {
			return err
		}
		out.Fresh = healthy && fresh(out.PublishedMS, s.clock.Now().UnixMilli(), s.policy)
		if out.Batch == nil {
			return nil
		}
		var rawBytes int
		for page := 1; len(out.Items) < limit; page++ {
			var raw []byte
			var hash string
			if err := c.QueryRowContext(ctx, `SELECT b.raw,b.hash FROM m01_rank_job j
JOIN m01_rank_page p ON p.job_id=j.id
JOIN m01_request r ON r.id=p.request_id
JOIN m01_payload b ON b.hash=r.response_hash
WHERE j.id=? AND j.state='complete' AND p.page=? AND r.outcome='success'`, *out.Batch, page).Scan(&raw, &hash); err != nil {
				return err
			}
			if digest(raw) != hash {
				return ErrConflict
			}
			parsed, err := parsePage(raw, page)
			if err != nil {
				return err
			}
			for index, item := range parsed.entries {
				if len(out.Items) == limit {
					break
				}
				rank := (page-1)*PageSize + index + 1
				var id, pnl string
				if err := c.QueryRowContext(ctx, `SELECT source_id,pnl FROM m01_rank_item
WHERE job_id=? AND rank_number=? AND page=? AND page_index=?`, *out.Batch, rank, page, index).Scan(&id, &pnl); err != nil {
					return err
				}
				if id != item.id || pnl != item.pnl.String() {
					return ErrConflict
				}
				rawBytes += len(item.raw)
				if rawBytes > 16<<20 {
					return fmt.Errorf("ranking result exceeds 16 MiB; lower the query limit")
				}
				out.Items = append(out.Items, RankingItem{Rank: rank, SourceID: id, PNL: pnl, Raw: item.raw})
			}
		}
		return nil
	})
	return out, err
}

type LifecycleEvent struct {
	ID       int64
	Batch    string
	Source   string
	SourceID string
	Kind     string
	AtMS     int64
	Before   string
	After    string
}

// EventsAfter exposes persistent, deduplicated lifecycle notifications. The
// consumer stores its own cursor; reading does not acknowledge or delete them.
func (s *Store) EventsAfter(ctx context.Context, after int64, limit int) ([]LifecycleEvent, error) {
	if after < 0 || limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("invalid event query")
	}
	out := make([]LifecycleEvent, 0)
	err := s.db.Query(ctx, func(c *sql.Conn) error {
		rows, err := c.QueryContext(ctx, `SELECT rowid,batch,source,source_id,kind,at_ms,before_state,after_state
FROM m01_lifecycle_event WHERE rowid>? ORDER BY rowid LIMIT ?`, after, limit)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var e LifecycleEvent
			if err := rows.Scan(&e.ID, &e.Batch, &e.Source, &e.SourceID, &e.Kind, &e.AtMS, &e.Before, &e.After); err != nil {
				return err
			}
			out = append(out, e)
		}
		return rows.Err()
	})
	return out, err
}
