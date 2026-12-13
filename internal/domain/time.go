package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

// Timestamp has a null zero value and normalizes known times to UTC.
type Timestamp struct{ value time.Time }

func NewTimestamp(t time.Time) (Timestamp, error) {
	if t.IsZero() || t.Year() < 1 || t.Year() > 9999 {
		return Timestamp{}, fmt.Errorf("invalid timestamp")
	}
	t = t.UTC().Round(0)
	if t.IsZero() || t.Year() < 1 || t.Year() > 9999 {
		return Timestamp{}, fmt.Errorf("invalid UTC timestamp")
	}
	return Timestamp{value: t}, nil
}
func (t Timestamp) Time() (time.Time, bool) { return t.value, !t.value.IsZero() }
func (t Timestamp) MarshalJSON() ([]byte, error) {
	if t.value.IsZero() {
		return []byte("null"), nil
	}
	return t.value.MarshalJSON()
}
func (t *Timestamp) UnmarshalJSON(b []byte) error {
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		*t = Timestamp{}
		return nil
	}
	var v time.Time
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	next, err := NewTimestamp(v)
	if err == nil {
		*t = next
	}
	return err
}

type EvidenceTimes struct {
	EventTime   Timestamp `json:"event_time"`
	SourceTime  Timestamp `json:"source_time"`
	ObservedAt  Timestamp `json:"observed_at"`
	CollectedAt Timestamp `json:"collected_at"`
	AvailableAt Timestamp `json:"available_at"`
	ProcessedAt Timestamp `json:"processed_at"`
}

func (t EvidenceTimes) Validate() error {
	a, known := t.AvailableAt.Time()
	o, observed := t.ObservedAt.Time()
	if known && observed && a.Before(o) {
		return fmt.Errorf("available_at precedes observed_at")
	}
	return nil
}

// AvailableBy is fail-closed: without a known decision time and valid available_at, never expose evidence.
func (t EvidenceTimes) AvailableBy(asOf time.Time) bool {
	a, ok := t.AvailableAt.Time()
	return ok && !asOf.IsZero() && t.Validate() == nil && !a.After(asOf)
}

type Clock interface{ Now() time.Time }
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now().UTC() }

type ManualClock struct {
	mu  sync.RWMutex
	now time.Time
}

func NewManualClock(t time.Time) (*ManualClock, error) {
	v, err := NewTimestamp(t)
	if err != nil {
		return nil, err
	}
	return &ManualClock{now: v.value}, nil
}
func (c *ManualClock) Now() time.Time { c.mu.RLock(); defer c.mu.RUnlock(); return c.now }
func (c *ManualClock) Advance(d time.Duration) error {
	if d < 0 {
		return fmt.Errorf("clock cannot move backwards")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	v, err := NewTimestamp(c.now.Add(d))
	if err != nil {
		return err
	}
	c.now = v.value
	return nil
}
