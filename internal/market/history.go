package market

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

type HistoryDataset string

const (
	HistoryTradeKlines HistoryDataset = "trade_klines"
	HistoryMarkKlines  HistoryDataset = "mark_klines"
	HistoryIndexKlines HistoryDataset = "index_klines"
	HistoryAggTrades   HistoryDataset = "agg_trades"
	historyMaxDays                    = 366
	historyChunkRows                  = 512
	historyGapSamples                 = 32
)

type HistorySource string

const (
	HistoryArchive HistorySource = "archive"
	HistoryREST    HistorySource = "rest"
)

// HistoryRequest uses an explicit source identifier (pair for index bars,
// symbol otherwise). It does not infer historical contract metadata from
// today's active catalog. Range is half-open on UTC minute boundaries.
type HistoryRequest struct {
	Dataset HistoryDataset `json:"dataset"`
	Symbol  string         `json:"source_identifier"`
	Source  HistorySource  `json:"source"`
	Start   time.Time      `json:"start"`
	End     time.Time      `json:"end_exclusive"`
	AsOf    *time.Time     `json:"as_of,omitempty"`
}
type HistoryPart struct {
	Day         string    `json:"day"`
	Start       time.Time `json:"start"`
	End         time.Time `json:"end_exclusive"`
	URL         string    `json:"url"`
	ChecksumURL string    `json:"checksum_url,omitempty"`
}
type HistoryGap struct {
	Reason         string    `json:"reason"`
	Start          time.Time `json:"start"`
	End            time.Time `json:"end_exclusive"`
	FirstMissingID *int64    `json:"first_missing_id,omitempty"`
	LastMissingID  *int64    `json:"last_missing_id,omitempty"`
}
type HistoryPartResult struct {
	Part             HistoryPart      `json:"part"`
	Status           string           `json:"status"`
	Reason           string           `json:"reason,omitempty"`
	SHA256           string           `json:"sha256,omitempty"`
	ChecksumVerified bool             `json:"checksum_verified"`
	CRCVerified      bool             `json:"crc_verified"`
	CompressedBytes  int64            `json:"compressed_bytes"`
	ExpandedBytes    int64            `json:"expanded_bytes"`
	SourceRows       uint64           `json:"source_rows"`
	ExpectedRows     *uint64          `json:"expected_rows,omitempty"`
	Rows             uint64           `json:"rows"`
	EmittedRows      uint64           `json:"emitted_rows"`
	Gaps             uint64           `json:"gap_count"`
	GapSamples       []HistoryGap     `json:"gap_samples,omitempty"`
	FirstEvent       domain.Timestamp `json:"first_event"`
	LastEvent        domain.Timestamp `json:"last_event"`
	FirstID          *int64           `json:"first_aggregate_id,omitempty"`
	LastID           *int64           `json:"last_aggregate_id,omitempty"`
	ObservedAt       domain.Timestamp `json:"observed_at"`
	AvailableAt      domain.Timestamp `json:"available_at"`
}
type HistoryReport struct {
	Version              string              `json:"version"`
	Request              HistoryRequest      `json:"request"`
	Status               string              `json:"status"`
	Reason               string              `json:"reason,omitempty"`
	TempBudgetBytes      int64               `json:"temp_budget_bytes"`
	PeakLogicalTempBytes int64               `json:"peak_logical_temp_bytes"`
	Requests             uint64              `json:"requests"`
	Rows                 uint64              `json:"emitted_rows"`
	OrphansRemoved       int                 `json:"orphans_removed"`
	TempClean            bool                `json:"temp_clean"`
	Plan                 []HistoryPart       `json:"plan"`
	Parts                []HistoryPartResult `json:"parts"`
}
type HistoryPriceBar struct {
	OpenTime  time.Time      `json:"open_time"`
	CloseTime time.Time      `json:"close_time"`
	Open      domain.Decimal `json:"open"`
	High      domain.Decimal `json:"high"`
	Low       domain.Decimal `json:"low"`
	Close     domain.Decimal `json:"close"`
}
type HistoryAggregateTrade struct {
	ID         int64          `json:"aggregate_id"`
	FirstID    int64          `json:"first_trade_id"`
	LastID     int64          `json:"last_trade_id"`
	TradeTime  time.Time      `json:"trade_time"`
	Price      domain.Decimal `json:"price"`
	Quantity   domain.Decimal `json:"quantity"`
	BuyerMaker bool           `json:"buyer_maker"`
}
type HistoryRow struct {
	Times          domain.EvidenceTimes   `json:"times"`
	TradeCandle    *Candle                `json:"trade_candle,omitempty"`
	PriceBar       *HistoryPriceBar       `json:"price_bar,omitempty"`
	AggregateTrade *HistoryAggregateTrade `json:"aggregate_trade,omitempty"`
}
type HistoryChunk struct {
	PartStatus   string         `json:"part_status"`
	PartGapCount uint64         `json:"part_gap_count"`
	Request      HistoryRequest `json:"request"`
	Part         HistoryPart    `json:"part"`
	// SHA256 identifies the verified source ZIP or the exact REST response.
	SHA256 string       `json:"sha256"`
	Rows   []HistoryRow `json:"rows"`
}

func historyFolder(d HistoryDataset) string {
	switch d {
	case HistoryTradeKlines:
		return "klines"
	case HistoryMarkKlines:
		return "markPriceKlines"
	case HistoryIndexKlines:
		return "indexPriceKlines"
	case HistoryAggTrades:
		return "aggTrades"
	default:
		return ""
	}
}
func historyDay(t time.Time) time.Time { return t.UTC().Truncate(24 * time.Hour) }
func PlanHistory(q HistoryRequest, now time.Time) ([]HistoryPart, error) {
	folder := historyFolder(q.Dataset)
	if folder == "" {
		return nil, fmt.Errorf("%w: historical dataset %q", domain.ErrUnsupported, q.Dataset)
	}
	if len(q.Symbol) < 2 || len(q.Symbol) > 32 || strings.Trim(q.Symbol, "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != "" {
		return nil, fmt.Errorf("invalid source identifier")
	}
	if q.Source != HistoryArchive && q.Source != HistoryREST {
		return nil, fmt.Errorf("invalid history source")
	}
	if q.Source == HistoryREST && q.Dataset == HistoryAggTrades {
		return nil, fmt.Errorf("%w: historical aggTrade REST pagination not implemented", domain.ErrUnsupported)
	}
	if q.Start.Year() < 2000 || !q.Start.Equal(q.Start.Truncate(time.Minute)) || !q.End.Equal(q.End.Truncate(time.Minute)) || !q.Start.Before(q.End) || q.End.After(now.UTC().Truncate(time.Minute)) || q.AsOf != nil && (q.AsOf.IsZero() || q.AsOf.After(now)) {
		return nil, fmt.Errorf("invalid UTC range/as_of")
	}
	if q.Source == HistoryArchive && q.End.After(historyDay(now)) {
		return nil, fmt.Errorf("%w: archive requires completed UTC days", domain.ErrNotReady)
	}
	if q.End.Sub(q.Start) > historyMaxDays*24*time.Hour {
		return nil, fmt.Errorf("history range exceeds %d days per job", historyMaxDays)
	}
	out := make([]HistoryPart, 0)
	for day := historyDay(q.Start); day.Before(q.End); day = day.Add(24 * time.Hour) {
		if len(out) >= historyMaxDays {
			return nil, fmt.Errorf("history job exceeds %d UTC parts", historyMaxDays)
		}
		p := HistoryPart{Day: day.Format("2006-01-02"), Start: day, End: day.Add(24 * time.Hour)}
		if p.Start.Before(q.Start) {
			p.Start = q.Start.UTC()
		}
		if p.End.After(q.End) {
			p.End = q.End.UTC()
		}
		if q.Source == HistoryArchive {
			dir := q.Symbol
			name := q.Symbol + "-" + folder + "-" + p.Day + ".zip"
			if q.Dataset != HistoryAggTrades {
				dir += "/1m"
				name = q.Symbol + "-1m-" + p.Day + ".zip"
			}
			p.URL = archiveBase + "/data/futures/um/daily/" + folder + "/" + dir + "/" + name
			p.ChecksumURL = p.URL + ".CHECKSUM"
		} else {
			p.URL = historyRESTURL(restBase, q, p)
		}
		out = append(out, p)
	}
	return out, nil
}

// One reader is single-job-at-a-time; the workspace lease additionally
// serializes cooperating processes using the same dedicated root.
type HistoryReader struct {
	mu      sync.Mutex
	working bool
	stopped bool
	root    string
	budget  int64
	clock   domain.Clock
	network *historyNetwork
}

func NewHistoryReader(parent string, budgetMiB int64, clock domain.Clock) (*HistoryReader, error) {
	if parent == "" || clock == nil || budgetMiB < 1 || budgetMiB > 1<<30 {
		return nil, fmt.Errorf("invalid history reader configuration")
	}
	return &HistoryReader{root: parent, budget: budgetMiB << 20, clock: clock, network: newHistoryNetwork()}, nil
}
func (h *HistoryReader) Plan(q HistoryRequest) (HistoryReport, error) {
	parts, err := PlanHistory(q, h.clock.Now())
	return HistoryReport{Version: "m02-history-v2.5", Request: q, Status: "not_run", TempBudgetBytes: h.budget, Plan: parts, Parts: []HistoryPartResult{}}, err
}

// Read validates one entire source part before emitting any bounded chunks
// from it. The returned report must be checked; successful earlier parts
// do not imply complete requested coverage. as_of is strictly actual
// availability, not a fabricated historical publication time.
func (h *HistoryReader) Read(ctx context.Context, q HistoryRequest, consume func(context.Context, HistoryChunk) error) (rep HistoryReport, err error) {
	rep, err = h.Plan(q)
	if err != nil {
		return rep, err
	}
	h.mu.Lock()
	if h.working || h.stopped {
		h.mu.Unlock()
		rep.Status = "failed"
		rep.Reason = "reader already working or protection stopped"
		return rep, fmt.Errorf("%w: %s", domain.ErrNotReady, rep.Reason)
	}
	h.working = true
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		h.working = false
		if errors.Is(err, domain.ErrRateLimited) {
			h.stopped = true
		}
		h.mu.Unlock()
		if err != nil {
			if rep.Status != "incomplete" || !errors.Is(err, domain.ErrGap) {
				rep.Status = "failed"
			}
			rep.Reason = err.Error()
		}
	}()
	if consume == nil {
		return rep, fmt.Errorf("history consumer required")
	}
	if err = ctx.Err(); err != nil {
		return rep, err
	}
	lease, e := openHistoryLease(h.root)
	if e != nil {
		return rep, e
	}
	rep.OrphansRemoved = lease.orphans
	defer func() {
		cleanErr := lease.close()
		rep.TempClean = cleanErr == nil
		if cleanErr != nil {
			err = errors.Join(err, cleanErr)
		}
	}()
	rep.Status = "complete"
	if q.Dataset == HistoryAggTrades {
		rep.Status = "observed"
	}
	// REST market routes now accept CM identifiers too: require a current
	// exact USD-M catalog match. No such gate for historical archive files.
	if q.Source == HistoryREST {
		rep.Requests++
		if e = h.network.verifyRESTScope(ctx, q, h.clock); e != nil {
			return rep, e
		}
	}
	var prevID *int64
	var prevTime time.Time
	for _, p := range rep.Plan {
		if e = ctx.Err(); e != nil {
			return rep, e
		}
		part := HistoryPartResult{Part: p, Status: "failed"}
		if q.Dataset != HistoryAggTrades {
			n := uint64(p.End.Sub(p.Start) / time.Minute)
			part.ExpectedRows = &n
		}
		if q.Source == HistoryArchive {
			e = h.archivePart(ctx, lease, q, &part, &rep, prevID, prevTime, consume)
		} else {
			e = h.restPart(ctx, q, &part, &rep, consume)
		}
		if e != nil && part.Status != "missing" && part.Status != "unavailable_as_of" {
			part.Status = "failed"
			part.Reason = e.Error()
		}
		rep.Parts = append(rep.Parts, part)
		rep.Rows += part.EmittedRows
		if e != nil {
			if errors.Is(e, domain.ErrMissing) && part.Status == "missing" {
				rep.Status = "incomplete"
				prevID = nil
				prevTime = time.Time{}
				continue
			}
			// Even a data gap or unavailable as_of is not a successful job.
			return rep, e
		}
		if part.Status != "complete" && part.Status != "observed" {
			rep.Status = "incomplete"
		}
		if part.LastID != nil {
			prevID = part.LastID
			prevTime, _ = part.LastEvent.Time()
		} else {
			prevID = nil
			prevTime = time.Time{}
		}
	}
	if rep.Status == "incomplete" {
		return rep, fmt.Errorf("%w: history range incomplete", domain.ErrGap)
	}
	return rep, nil
}
