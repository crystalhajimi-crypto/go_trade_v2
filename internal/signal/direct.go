// Package signal implements the product 1.0 direct-follow decision boundary.
// It never fetches source data, chooses traders, places orders or prices fills.
package signal

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const Version = "m06-direct-1"

type Mode string

const (
	Live   Mode = "live"
	Replay Mode = "replay"
)

type Status string

const (
	Accepted    Status = "accepted"
	Rejected    Status = "rejected"
	Expired     Status = "expired"
	Invalidated Status = "invalidated"
	Duplicate   Status = "duplicate"
)

// Config is immutable per journal. TTL limits delivery after first availability,
// not the historical event age. No price filter or additional timing rule.
type Config struct {
	Stream     string `json:"stream"`
	RunID      string `json:"run_id"`
	Mode       Mode   `json:"mode"`
	TTLSeconds int64  `json:"ttl_seconds"`
}

func (c Config) validate() error {
	if !valid(c.Stream) || !valid(c.RunID) || (c.Mode != Live && c.Mode != Replay) || c.TTLSeconds <= 0 || c.TTLSeconds > 86400 {
		return fmt.Errorf("invalid stream/run/mode/TTL")
	}
	return nil
}

// Watch is an authoritative, already published selection for this trader.
// The source adapter must resolve the effective publication (including removals),
// not search historical lists until it finds a favorable membership.
type Watch struct {
	Trader           domain.SourceTraderKey `json:"trader"`
	Publication      string                 `json:"publication"`
	Kind             string                 `json:"kind"` // top10 or manual
	AvailableAt      time.Time              `json:"available_at"`
	ExpiresAt        time.Time              `json:"expires_at"`
	DecisionEligible bool                   `json:"decision_eligible"`
	Selected         bool                   `json:"selected"`
}

// Event is a port for an independently accepted publication, not an import
// format for private M03/M04 reports. Stable EventID identifies a logical action;
// RecordID identifies its immutable evidence revision. Explicit reverse legs
// must already be disambiguated upstream; M06 never infers them from BUY/SELL.
type Event struct {
	EventID           string                 `json:"event_id"`
	RecordID          string                 `json:"record_id"`
	Trader            domain.SourceTraderKey `json:"trader"`
	Instrument        domain.InstrumentKey   `json:"instrument"`
	PositionSide      domain.PositionSide    `json:"position_side"`
	Action            string                 `json:"action"` // open/add/reduce/close
	Quantity          domain.Decimal         `json:"quantity"`
	QuantityUnit      string                 `json:"quantity_unit"`
	Before            domain.Decimal         `json:"before"` // nonnegative magnitude on PositionSide
	After             domain.Decimal         `json:"after"`
	SourcePrice       domain.Decimal         `json:"source_price"` // reference only; null if unavailable
	PriceUnit         string                 `json:"price_unit,omitempty"`
	EventAt           time.Time              `json:"event_at"`
	ObservedAt        time.Time              `json:"observed_at"`
	AvailableAt       time.Time              `json:"available_at"`
	Publication       string                 `json:"publication"`
	Proof             string                 `json:"proof"`
	EvidenceIDs       []string               `json:"evidence_ids"`
	Quality           domain.Quality         `json:"quality"`
	DecisionEligible  bool                   `json:"decision_eligible"`
	ResearchQualified bool                   `json:"research_qualified"`
	ActiveAuthorized  bool                   `json:"active_authorized"`
	// Live inputs require a trusted live publication, never a historical import.
	Live bool `json:"live"`
	// Revoked identifies a prospective correction, not an opposite trade.
	Revoked bool `json:"revoked"`
}

type Item struct {
	Seq   int64 `json:"seq"`
	Event Event `json:"event"`
	Watch Watch `json:"watch"`
}

type Signal struct {
	ID                string                 `json:"id"`
	EventID           string                 `json:"event_id"`
	RecordID          string                 `json:"record_id"`
	Trader            domain.SourceTraderKey `json:"trader"`
	Instrument        domain.InstrumentKey   `json:"instrument"`
	Action            string                 `json:"action"`
	PositionSide      domain.PositionSide    `json:"position_side"`
	Quantity          domain.Decimal         `json:"quantity"`
	QuantityUnit      string                 `json:"quantity_unit"`
	SourcePrice       domain.Decimal         `json:"source_price"`
	PriceUnit         string                 `json:"price_unit,omitempty"`
	EventAt           time.Time              `json:"event_at"`
	ObservedAt        time.Time              `json:"observed_at"`
	AvailableAt       time.Time              `json:"available_at"`
	EmittedAt         time.Time              `json:"emitted_at"`
	SourceDelayMS     int64                  `json:"source_delay_ms"`
	ProcessingDelayMS int64                  `json:"processing_delay_ms"`
	DispatchDelayMS   int64                  `json:"dispatch_delay_ms"`
	ExpiresAt         time.Time              `json:"expires_at"`
	Publication       string                 `json:"publication"`
	WatchPublication  string                 `json:"watch_publication"`
	Proof             string                 `json:"proof"`
	EvidenceIDs       []string               `json:"evidence_ids"`
	Version           string                 `json:"version"`
	DecisionEligible  bool                   `json:"decision_eligible"`
	Live              bool                   `json:"live"`
}

// Intent is a direction/action only. M07 independently sizes and risks the
// simulated order. SourceQuantity and SourcePrice are evidence, not order size
// or execution price. The minute hint is strictly after actual decision time.
type Intent struct {
	ID             string               `json:"id"`
	SignalID       string               `json:"signal_id"`
	Instrument     domain.InstrumentKey `json:"instrument"`
	Action         string               `json:"action"`
	PositionSide   domain.PositionSide  `json:"position_side"`
	ReduceOnly     bool                 `json:"reduce_only"`
	SubmittedAt    time.Time            `json:"submitted_at"`
	NextMinute     time.Time            `json:"next_minute_open"`
	Mode           Mode                 `json:"mode"`
	SimulationOnly bool                 `json:"simulation_only"`
	Version        string               `json:"version"`
}

type Decision struct {
	Seq         int64     `json:"seq"`
	EventKey    string    `json:"event_key"`
	Status      Status    `json:"status"`
	Reason      string    `json:"reason"`
	At          time.Time `json:"at"`
	Signal      *Signal   `json:"signal,omitempty"`
	Intent      *Intent   `json:"intent,omitempty"`
	Invalidates []string  `json:"invalidates,omitempty"`
	EventID     string    `json:"event_id,omitempty"`
	RecordID    string    `json:"record_id,omitempty"`
}

// Alert mirrors the existing M08 PublishTrade input fields. Only accepted,
// still valid live signals can be converted; source IDs remain internal.
type Alert struct {
	ID               string    `json:"id"`
	Instrument       string    `json:"instrument"`
	Action           string    `json:"action"`
	AvailableAt      time.Time `json:"available_at"`
	ObservedAt       time.Time `json:"observed_at"`
	EventAt          time.Time `json:"event_at"`
	ExpiresAt        time.Time `json:"expires_at"`
	EvidenceIDs      []string  `json:"evidence_ids"`
	Version          string    `json:"version"`
	DecisionEligible bool      `json:"decision_eligible"`
	Live             bool      `json:"live"`
}

func (d Decision) Alert(now time.Time) (Alert, bool) {
	s := d.Signal
	if d.Status != Accepted || s == nil || !s.Live || !s.DecisionEligible || now.Before(s.EmittedAt) || !now.Before(s.ExpiresAt) {
		return Alert{}, false
	}
	return Alert{
		ID: s.ID, Instrument: s.Instrument.Symbol, Action: s.Action,
		AvailableAt: s.AvailableAt, ObservedAt: s.ObservedAt, EventAt: s.EventAt,
		ExpiresAt: s.ExpiresAt, EvidenceIDs: append([]string(nil), s.EvidenceIDs...),
		Version: s.Version, DecisionEligible: true, Live: true,
	}, true
}

func valid(s string) bool {
	return s != "" && len(s) <= 512 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n\t")
}

func hash(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

func eventKey(e Event) (string, error) {
	return hash([]string{string(e.Trader.Source), e.Trader.ExternalID, e.EventID})
}

func recordKey(e Event) (string, error) {
	return hash([]string{string(e.Trader.Source), e.Trader.ExternalID, e.RecordID})
}

func canonical(e Event, w Watch) (Event, Watch) {
	e.EventAt, e.ObservedAt, e.AvailableAt = e.EventAt.UTC(), e.ObservedAt.UTC(), e.AvailableAt.UTC()
	w.AvailableAt, w.ExpiresAt = w.AvailableAt.UTC(), w.ExpiresAt.UTC()
	e.EvidenceIDs = append([]string(nil), e.EvidenceIDs...)
	sort.Strings(e.EvidenceIDs)
	return e, w
}

func evidenceOK(e Event) bool {
	if !valid(e.Publication) || !valid(e.Proof) || len(e.EvidenceIDs) == 0 || len(e.EvidenceIDs) > 64 {
		return false
	}
	seen := map[string]bool{}
	for _, id := range e.EvidenceIDs {
		if !valid(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

func validQty(e Event) bool {
	z, _ := domain.ParseDecimal("0")
	q, qe := e.Quantity.Cmp(z)
	b, be := e.Before.Cmp(z)
	a, ae := e.After.Cmp(z)
	if qe != nil || be != nil || ae != nil || q <= 0 || b < 0 || a < 0 || !valid(e.QuantityUnit) {
		return false
	}
	delta, err := e.After.Sub(e.Before)
	if err != nil {
		return false
	}
	switch e.Action {
	case "open":
		return b == 0 && a > 0 && delta == e.Quantity
	case "add":
		return b > 0 && a > 0 && delta == e.Quantity
	case "reduce", "close":
		reduced, err := e.Before.Sub(e.After)
		return err == nil && b > 0 && reduced == e.Quantity && ((e.Action == "reduce" && a > 0) || (e.Action == "close" && a == 0))
	}
	return false
}

// Decide applies deterministic Route A to an already ordered trusted input.
// The journal, not this pure function, performs durable deduplication.
func Decide(c Config, item Item, now time.Time) (Decision, error) {
	if err := c.validate(); err != nil {
		return Decision{}, err
	}
	if now.IsZero() || item.Seq <= 0 {
		return Decision{}, fmt.Errorf("missing decision clock or sequence")
	}
	now = now.UTC()
	e, w := canonical(item.Event, item.Watch)
	key, err := eventKey(e)
	if err != nil {
		return Decision{}, err
	}
	d := Decision{Seq: item.Seq, EventKey: key, At: now, Status: Rejected, EventID: e.EventID, RecordID: e.RecordID}
	reject := func(reason string) (Decision, error) {
		d.Reason = reason
		return d, nil
	}
	// Future inputs must not advance a cursor or become durable rejections.
	if e.AvailableAt.After(now) || w.AvailableAt.After(now) || e.ObservedAt.After(now) || e.EventAt.After(now) {
		return Decision{}, fmt.Errorf("future input: %w", domain.ErrNotReady)
	}
	if e.Trader.Validate() != nil || !valid(e.EventID) || !valid(e.RecordID) || e.Instrument.Validate() != nil {
		return reject("invalid_identity_or_instrument")
	}
	if e.EventAt.IsZero() || e.ObservedAt.IsZero() || e.AvailableAt.IsZero() || e.EventAt.After(e.ObservedAt) || e.ObservedAt.After(e.AvailableAt) {
		return reject("unknown_or_conflicting_time")
	}
	if !e.DecisionEligible || e.Quality != domain.QualityKnown || !e.ResearchQualified || !e.ActiveAuthorized || !evidenceOK(e) {
		return reject("upstream_not_eligible")
	}
	if e.Revoked {
		return reject("revoked")
	}
	if c.Mode == Live && !e.Live {
		return reject("historical_input_not_live")
	}
	if w.Trader != e.Trader || !w.DecisionEligible || !w.Selected || !valid(w.Publication) || (w.Kind != "top10" && w.Kind != "manual") ||
		w.AvailableAt.IsZero() || w.ExpiresAt.IsZero() || w.AvailableAt.After(e.AvailableAt) || !e.AvailableAt.Before(w.ExpiresAt) || !now.Before(w.ExpiresAt) {
		return reject("watch_not_effective")
	}
	if (e.PositionSide != domain.Long && e.PositionSide != domain.Short) || !validQty(e) {
		return reject("unverified_action_or_quantity")
	}
	if e.SourcePrice.Known() {
		z, _ := domain.ParseDecimal("0")
		if n, err := e.SourcePrice.Cmp(z); err != nil || n <= 0 || !valid(e.PriceUnit) {
			return reject("invalid_source_price")
		}
	} else if e.PriceUnit != "" {
		return reject("price_unit_without_price")
	}
	exp := e.AvailableAt.Add(time.Duration(c.TTLSeconds) * time.Second)
	if w.ExpiresAt.Before(exp) {
		exp = w.ExpiresAt
	}
	if !now.Before(exp) {
		d.Status = Expired
		d.Reason = "signal_expired"
		return d, nil
	}
	id, err := hash([]string{Version, c.Stream, c.RunID, string(c.Mode), key})
	if err != nil {
		return Decision{}, err
	}
	action := e.Action + "_" + strings.ToLower(string(e.PositionSide))
	d.Status, d.Reason = Accepted, "direct_follow"
	d.Signal = &Signal{
		ID: id, EventID: e.EventID, RecordID: e.RecordID, Trader: e.Trader, Instrument: e.Instrument,
		Action: action, PositionSide: e.PositionSide, Quantity: e.Quantity, QuantityUnit: e.QuantityUnit,
		SourcePrice: e.SourcePrice, PriceUnit: e.PriceUnit, EventAt: e.EventAt, ObservedAt: e.ObservedAt,
		AvailableAt: e.AvailableAt, EmittedAt: now, ExpiresAt: exp, Publication: e.Publication,
		SourceDelayMS: e.ObservedAt.Sub(e.EventAt).Milliseconds(), ProcessingDelayMS: e.AvailableAt.Sub(e.ObservedAt).Milliseconds(), DispatchDelayMS: now.Sub(e.AvailableAt).Milliseconds(),
		WatchPublication: w.Publication, Proof: e.Proof, EvidenceIDs: append([]string(nil), e.EvidenceIDs...),
		Version: Version, DecisionEligible: true, Live: c.Mode == Live,
	}
	d.Intent = &Intent{ID: id + ":intent", SignalID: id, Instrument: e.Instrument,
		Action: action, PositionSide: e.PositionSide, ReduceOnly: e.Action == "reduce" || e.Action == "close",
		SubmittedAt: now, NextMinute: now.Truncate(time.Minute).Add(time.Minute), Mode: c.Mode, SimulationOnly: true, Version: Version}
	return d, nil
}
