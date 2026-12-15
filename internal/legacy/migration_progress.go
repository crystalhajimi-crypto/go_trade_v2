package legacy

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

type progressKey struct{}

type progressState struct {
	mu          sync.Mutex
	writer      io.Writer
	stage       string
	start, last time.Time
	done, total int64
}

// WithProgress keeps stdout available for the final JSON report. The stop
// function joins the heartbeat goroutine before the command returns.
func WithProgress(ctx context.Context, w io.Writer) (context.Context, func()) {
	if w == nil {
		return ctx, func() {}
	}
	p := &progressState{writer: w}
	run, cancel := context.WithCancel(ctx)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-run.Done():
				return
			case <-ticker.C:
				p.mu.Lock()
				if p.stage != "" && time.Since(p.last) >= 14*time.Second {
					p.print(time.Now(), true)
				}
				p.mu.Unlock()
			}
		}
	}()
	return context.WithValue(run, progressKey{}, p), func() {
		cancel()
		<-finished
	}
}

func progress(ctx context.Context, stage string, done, total int64) {
	p, ok := ctx.Value(progressKey{}).(*progressState)
	if !ok {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	changed := p.stage != stage
	if changed {
		// The final "checked" message belongs to the same table clock.
		if stage != p.stage+" checked" {
			p.start = now
		}
		p.stage = stage
	}
	p.done, p.total = done, total
	if changed || now.Sub(p.last) >= 5*time.Second || total > 0 && done == total {
		p.print(now, false)
	}
}

func (p *progressState) print(now time.Time, heartbeat bool) {
	elapsed := now.Sub(p.start)
	kind := "progress"
	if heartbeat {
		kind = "heartbeat"
	}
	if p.total > 0 {
		if elapsed < time.Second {
			fmt.Fprintf(p.writer, "[%s] %s: %s %d/%d (%.1f%%), rate n/a, elapsed %s\n", now.Format(time.RFC3339), kind, p.stage, p.done, p.total, 100*float64(p.done)/float64(p.total), elapsed.Round(time.Second))
		} else {
			rate := float64(p.done) / elapsed.Seconds()
			fmt.Fprintf(p.writer, "[%s] %s: %s %d/%d (%.1f%%), %.1f rows/s, elapsed %s\n", now.Format(time.RFC3339), kind, p.stage, p.done, p.total, 100*float64(p.done)/float64(p.total), rate, elapsed.Round(time.Second))
		}
	} else {
		fmt.Fprintf(p.writer, "[%s] %s: %s, elapsed %s\n", now.Format(time.RFC3339), kind, p.stage, elapsed.Round(time.Second))
	}
	p.last = now
}

// Old V1.2 imports already have one transactionally committed receipt per
// source ordinal. Only a contiguous prefix can be treated as previously
// committed. The caller still revalidates every receipt and evidence payload.
func committedPrefix(ctx context.Context, db *storage.DB, importID, library, table string, total int64) (int64, error) {
	var n, first, last int64
	err := db.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT count(*),coalesce(min(ordinal),0),coalesce(max(ordinal),0) FROM m01_import_row WHERE import_id=? AND library=? AND table_name=?", importID, library, table).Scan(&n, &first, &last)
	})
	if err != nil {
		return 0, err
	}
	if n < 0 || n > total || n != last || n > 0 && first != 1 || n == 0 && first != 0 {
		return 0, fmt.Errorf("noncontiguous committed prefix: %s/%s count=%d min=%d max=%d source=%d", library, table, n, first, last, total)
	}
	return n, nil
}

// Start at the selective evidence hash, not the potentially huge import.
// CROSS JOIN fixes the nested-loop order; explicit indexes are already part
// of the original businessDDL. LIMIT 1 avoids counting all duplicate links.
const proofLinkSQL = `
SELECT 1
FROM m01_raw_evidence e INDEXED BY m01_raw_source_hash
CROSS JOIN m01_legacy_revision v INDEXED BY m01_revision_evidence
CROSS JOIN m01_import_row i INDEXED BY m01_import_revision
WHERE e.source=? AND e.source_id=? AND e.raw_hash=?
  AND v.evidence_id=e.id
  AND i.row_key=v.row_key AND i.revision=v.revision AND i.import_id=?
LIMIT 1`

func checkProofLinks(ctx context.Context, q archiveQuery, importID string, proofs []HistoricalProof) error {
	var total, done int64
	for _, p := range proofs {
		if p.State == "historical_verified" {
			total++
		}
	}
	progress(ctx, "business: historical proof links", 0, total)
	for _, p := range proofs {
		if p.State != "historical_verified" {
			continue
		}
		var found int
		err := q.QueryRowContext(ctx, proofLinkSQL, p.Source, p.SourceID, p.RawSHA256, importID).Scan(&found)
		if err == sql.ErrNoRows {
			return fmt.Errorf("historical proof has no imported raw evidence")
		}
		if err != nil {
			return err
		}
		done++
		progress(ctx, "business: historical proof links", done, total)
	}
	return nil
}
