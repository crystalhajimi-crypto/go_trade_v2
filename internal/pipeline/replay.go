package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// Receipt is a private import boundary for independently verified point-in-time
// evidence. The issuer must attest original publication, identity, unit, anchor
// and predecessor. M01's observed_ms alone cannot supply these fields.
type Receipt struct {
	RecordID    string         `json:"record_id"`
	Request     string         `json:"request"`
	Path        string         `json:"path"`
	Proof       string         `json:"proof"`
	EventID     string         `json:"event_id"`
	AvailableAt time.Time      `json:"available_at"`
	ProcessedAt time.Time      `json:"processed_at"`
	QualifiedAt time.Time      `json:"qualified_at"`
	BaselineAt  time.Time      `json:"baseline_at"`
	Before      domain.Decimal `json:"before"`
	Previous    string         `json:"previous_record_id"`
}
type Action struct {
	ID         string                 `json:"event_key"`
	RecordID   string                 `json:"record_id"`
	Trader     domain.SourceTraderKey `json:"trader"`
	Instrument domain.InstrumentKey   `json:"instrument"`
	Side       domain.PositionSide    `json:"position_side"`
	Unit       string                 `json:"unit"`
	Time       domain.Timestamp       `json:"event_time"`
	Observed   time.Time              `json:"observed_at"`
	Available  time.Time              `json:"available_at"`
	Behavior   Behavior               `json:"behavior"`
	Proof      string                 `json:"proof"`
}
type ReplayResult struct {
	Actions  []Action       `json:"actions"`
	Excluded map[string]int `json:"excluded"`
}
type candidate struct {
	receipt     Receipt
	record      Record
	stream, key string
	observed    time.Time
}

func readReceipts(path string) ([]Receipt, string, error) {
	p, err := staticFile(path)
	if err != nil {
		return nil, "", err
	}
	f, err := os.Open(p)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, "", err
	}
	if info.Size() > 64<<20 {
		return nil, "", fmt.Errorf("receipt file exceeds 64 MiB")
	}
	var input []Receipt
	s := bufio.NewScanner(f)
	for s.Scan() {
		if len(input) >= 250000 {
			return nil, "", fmt.Errorf("receipt batch exceeds 250000")
		}
		if _, err = decode(s.Bytes()); err != nil {
			return nil, "", err
		}
		dec := json.NewDecoder(bytes.NewReader(s.Bytes()))
		dec.DisallowUnknownFields()
		var r Receipt
		if err = dec.Decode(&r); err != nil {
			return nil, "", err
		}
		input = append(input, r)
	}
	if err = s.Err(); err != nil {
		return nil, "", err
	}
	b, err := json.Marshal(input)
	return input, digest(b), err
}

func openResearch(ctx context.Context, path string) (*sql.DB, error) {
	p, err := staticFile(path)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", uri(p, "mode=ro&immutable=1&_pragma=query_only(1)"))
	if err != nil {
		return nil, err
	}
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// Replay never exposes a raw research record, later PnL or end-of-window
// membership to signal consumers. Revisions are prospective invalidations;
// a new proven baseline is required before the next chain.
func Replay(ctx context.Context, path string, receipts []Receipt, asOf time.Time) (ReplayResult, error) {
	if _, err := Inspect(ctx, path); err != nil {
		return ReplayResult{}, err
	}
	return replay(ctx, path, receipts, asOf)
}
func replay(ctx context.Context, path string, receipts []Receipt, asOf time.Time) (ReplayResult, error) {
	result := ReplayResult{Actions: []Action{}, Excluded: map[string]int{}}
	if asOf.IsZero() {
		return result, fmt.Errorf("as-of required")
	}
	db, err := openResearch(ctx, path)
	if err != nil {
		return result, err
	}
	defer db.Close()
	var items []candidate
	seen := map[string]bool{}
	for _, x := range receipts {
		if x.AvailableAt.After(asOf) {
			continue
		}
		if x.AvailableAt.IsZero() || x.Proof == "" || x.EventID == "" || x.ProcessedAt.IsZero() || x.QualifiedAt.IsZero() || x.BaselineAt.IsZero() {
			result.Excluded["unknown_evidence"]++
			continue
		}
		var raw []byte
		var observed, stream, proof string
		var qualified *int64
		err = db.QueryRowContext(ctx, `SELECT r.normalized,e.observed,m.stream,i.qualified_ms,i.proof_ref FROM evidence e
 JOIN record r ON r.id=e.record_id JOIN movement m ON m.record_id=r.id
 JOIN identity i ON i.origin=e.origin AND i.source=e.source AND i.source_id=e.source_id
 WHERE e.origin='runtime' AND e.pointer=? AND e.path=? AND r.id=? AND i.qualification='historical_verified'`, x.Request, x.Path, x.RecordID).Scan(&raw, &observed, &stream, &qualified, &proof)
		if err != nil {
			return result, fmt.Errorf("receipt lacks traceable qualified runtime record: %w", err)
		}
		var r Record
		if err = json.Unmarshal(raw, &r); err != nil {
			return result, err
		}
		at, e := time.Parse(time.RFC3339Nano, observed)
		event, known := r.EventTime.Time()
		if e != nil || !known || event.After(at) || at.After(x.ProcessedAt) || x.QualifiedAt.After(at) || x.BaselineAt.After(event) || x.ProcessedAt.After(x.AvailableAt) || x.QualifiedAt.After(x.ProcessedAt) || x.BaselineAt.After(x.ProcessedAt) || proof == "" || qualified != nil && time.UnixMilli(*qualified).After(x.QualifiedAt) {
			result.Excluded["time_conflict"]++
			continue
		}
		id := key(string(r.Trader.Source), r.Trader.ExternalID, r.Kind, x.EventID)
		if r.Kind == "event" {
			id = r.EventKey
		}
		k := key(x.RecordID, x.Request, x.Path, x.AvailableAt.UTC().Format(time.RFC3339Nano), id, x.Previous, x.Before.String(), x.Proof)
		if seen[k] {
			result.Excluded["duplicate"]++
			continue
		}
		seen[k] = true
		r.Amounts = map[string]Value{"quantity": r.Amounts["quantity"]}
		r.Flags = nil
		r.Issues = nil
		items = append(items, candidate{x, r, stream, id, at})
	}
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if !a.receipt.AvailableAt.Equal(b.receipt.AvailableAt) {
			return a.receipt.AvailableAt.Before(b.receipt.AvailableAt)
		}
		if a.stream != b.stream {
			return a.stream < b.stream
		}
		return a.record.ID < b.record.ID
	})
	type state struct {
		last, unit       string
		after            domain.Decimal
		event, available time.Time
	}
	states := map[string]state{}
	used := map[string]string{}
	versions := map[string]string{}
	invalid := map[string]time.Time{}
	for i := 0; i < len(items); {
		j := i + 1
		for j < len(items) && items[i].receipt.AvailableAt.Equal(items[j].receipt.AvailableAt) {
			j++
		}
		streams := map[string]int{}
		ids := map[string]int{}
		records := map[string]int{}
		for _, c := range items[i:j] {
			streams[c.stream]++
			ids[c.key]++
			records[c.record.ID]++
		}
		for _, c := range items[i:j] {
			x, r := c.receipt, c.record
			block := func(reason string) {
				result.Excluded[reason]++
				delete(states, c.stream)
				invalid[c.stream] = x.AvailableAt
			}
			if streams[c.stream] > 1 || ids[c.key] > 1 || records[r.ID] > 1 {
				used[r.ID] = c.key
				versions[c.key] = c.stream
				block("ambiguous_timestamp")
				continue
			}
			if old, ok := used[r.ID]; ok {
				if old == c.key {
					result.Excluded["duplicate"]++
				} else {
					block("ambiguous_identity")
				}
				continue
			}
			used[r.ID] = c.key
			if old, ok := versions[c.key]; ok {
				block("revision")
				delete(states, old)
				invalid[old] = x.AvailableAt
				continue
			}
			versions[c.key] = c.stream
			instrument := domain.InstrumentKey{Venue: r.Venue, Market: r.Market, ContractType: r.ContractType, Symbol: r.Symbol}
			unit := r.Amounts["quantity"].Unit
			if c.key == "" || quantityEvidence(r) != "explicit" || !r.PositionSide.Valid() || instrument.Validate() != nil {
				block("unverified_instrument")
				continue
			}
			event, _ := r.EventTime.Time()
			before := x.Before
			if x.Previous != "" {
				st, ok := states[c.stream]
				if !ok || st.unit != unit || st.last != x.Previous || !event.After(st.event) || !x.AvailableAt.After(st.available) || st.available.After(x.ProcessedAt) || before.Known() && before != st.after {
					block("discontinuity")
					continue
				}
				before = st.after
			} else if previous, ok := states[c.stream]; ok && (!event.After(previous.event) || !x.BaselineAt.After(previous.event)) {
				block("stale_anchor")
				continue
			} else if !before.Known() || !x.BaselineAt.After(invalid[c.stream]) {
				block("missing_anchor")
				continue
			}
			var b Behavior
			if r.Kind == "order" {
				b, err = Reconstruct(before, r.Amounts["quantity"].Amount.Value, r.Side, r.PositionSide)
				if err != nil {
					block("invalid_quantity")
					continue
				}
			} else {
				if reason := radarEvidence(r); reason != "matched" {
					block("radar_" + reason)
					continue
				}
				if r.Behavior == nil || r.Behavior.Before != before {
					block("baseline_conflict")
					continue
				}
				b = *r.Behavior
				if r.Action != "" && !strings.EqualFold(r.Action, b.Action) {
					block("action_conflict")
					continue
				}
			}
			if b.Quality != domain.QualityKnown || b.Action == "unchanged" {
				block("unknown_behavior")
				continue
			}
			states[c.stream] = state{r.ID, unit, b.After, event, x.AvailableAt}
			result.Actions = append(result.Actions, Action{c.key, r.ID, r.Trader, instrument, r.PositionSide, unit, r.EventTime, c.observed.UTC(), x.AvailableAt.UTC(), b, x.Proof})
		}
		i = j
	}
	return result, nil
}

func ReplayFile(ctx context.Context, path, receipts string, cut time.Time) (ReplayResult, error) {
	xs, _, err := readReceipts(receipts)
	if err != nil {
		return ReplayResult{}, err
	}
	return Replay(ctx, path, xs, cut)
}
