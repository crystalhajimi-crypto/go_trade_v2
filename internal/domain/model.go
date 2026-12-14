package domain

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

type SourceID string
type TraderID string
type EvidenceID string
type SourceTraderKey struct {
	Source     SourceID `json:"source"`
	ExternalID string   `json:"source_trader_id"`
}
type InstrumentKey struct {
	Venue        string `json:"venue"`
	Market       string `json:"market"`
	ContractType string `json:"contract_type"`
	Symbol       string `json:"symbol"`
}

func validID(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n\t")
}
func (k SourceTraderKey) Validate() error {
	if !validID(string(k.Source)) || !validID(k.ExternalID) {
		return fmt.Errorf("invalid source trader key")
	}
	return nil
}
func (k InstrumentKey) Validate() error {
	for _, v := range []string{k.Venue, k.Market, k.ContractType, k.Symbol} {
		if !validID(v) {
			return fmt.Errorf("invalid instrument key")
		}
	}
	return nil
}

type Side string

const (
	Buy  Side = "BUY"
	Sell Side = "SELL"
)

func (s Side) Valid() bool { return s == Buy || s == Sell }

type PositionSide string

const (
	Long  PositionSide = "LONG"
	Short PositionSide = "SHORT"
	Both  PositionSide = "BOTH"
)

func (s PositionSide) Valid() bool { return s == Long || s == Short || s == Both }

type Quality string

const (
	QualityUnknown     Quality = "unknown"
	QualityKnown       Quality = "known"
	QualityMissing     Quality = "missing"
	QualityUnsupported Quality = "unsupported"
	QualityStale       Quality = "stale"
	QualityConflict    Quality = "conflict"
	QualityEstimated   Quality = "estimated"
)

func (q Quality) Valid() bool {
	switch q {
	case QualityUnknown, QualityKnown, QualityMissing, QualityUnsupported, QualityStale, QualityConflict, QualityEstimated:
		return true
	}
	return false
}

type DecimalObservation struct {
	Value   Decimal `json:"value"`
	Quality Quality `json:"quality"`
	Reason  string  `json:"reason,omitempty"`
}

func (o DecimalObservation) Validate() error {
	if !o.Quality.Valid() {
		return fmt.Errorf("invalid quality")
	}
	switch o.Quality {
	case QualityKnown, QualityEstimated:
		if !o.Value.Known() {
			return ErrMissing
		}
	case QualityMissing, QualityUnsupported, QualityUnknown:
		if o.Value.Known() {
			return fmt.Errorf("unknown observation has a value")
		}
	}
	if o.Quality != QualityKnown && strings.TrimSpace(o.Reason) == "" {
		return fmt.Errorf("quality reason required")
	}
	return nil
}

var (
	ErrMissing     = errors.New("missing data")
	ErrUnsupported = errors.New("unsupported data")
	ErrUnavailable = errors.New("temporarily unavailable")
	ErrRateLimited = errors.New("rate limited")
	ErrDuplicate   = errors.New("duplicate")
	ErrGap         = errors.New("data gap")
	ErrConflict    = errors.New("data conflict")
	ErrNotReady    = errors.New("not ready")
)

// ErrorKind preserves context cancellation/timeout and distinguishes data failures.
func ErrorKind(err error) string {
	if err == nil {
		return ""
	}
	for _, p := range []struct {
		err  error
		kind string
	}{{context.Canceled, "canceled"}, {context.DeadlineExceeded, "timeout"}, {ErrRateLimited, "rate_limited"}, {ErrUnsupported, "unsupported"}, {ErrMissing, "missing"}, {ErrUnavailable, "unavailable"}, {ErrDuplicate, "duplicate"}, {ErrGap, "gap"}, {ErrConflict, "conflict"}, {ErrNotReady, "not_ready"}} {
		if errors.Is(err, p.err) {
			return p.kind
		}
	}
	return "other"
}
