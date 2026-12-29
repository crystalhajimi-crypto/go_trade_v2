// Package backtest runs offline M06 Route A experiments on verified publications.
package backtest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/signal"
)

var ErrNotReady = fmt.Errorf("upstream_not_ready: %w", domain.ErrNotReady)

type Config struct {
	RunID   string    `json:"run_id"`
	Start   time.Time `json:"start"`
	End     time.Time `json:"end"`
	Initial string    `json:"initial_usdt"`
	Mode    string    `json:"mode"`
	Size    string    `json:"size"`
	Fee     string    `json:"fee_bps"`
	Slip    string    `json:"slippage_bps"`
	TTL     int64     `json:"ttl_seconds"`
}

// VerifiedSource is an application dependency, never deserialized from HTTP.
// Verify must bind the complete ordered inputs to independent acceptance evidence.
type VerifiedSource interface {
	Load(context.Context, Config) (Batch, error)
	Verify(context.Context, Config, Batch) error
}
type Receipts struct {
	Contract  string `json:"contract"`
	Actions   string `json:"actions"`
	Selection string `json:"selection"`
	RouteA    string `json:"route_a"`
	Market    string `json:"market"`
	Funding   string `json:"funding"`
}
type Batch struct {
	Evidence Receipts
	Items    []signal.Item
	Minutes  []Minute
}

// A minute contains only opening prints and settlements due at this boundary.
// Funding coverage (including empty intervals) must be verified separately.
type Minute struct {
	At      time.Time
	Opens   map[domain.InstrumentKey]string
	Funding map[domain.InstrumentKey]Settlement
}
type Settlement struct{ Rate, Mark string }
type Audit struct {
	Seq    int64     `json:"seq"`
	Event  string    `json:"event_id"`
	At     time.Time `json:"at"`
	Reason string    `json:"reason"`
}
type Report struct {
	Version   string     `json:"version"`
	Strategy  string     `json:"strategy"`
	Config    Config     `json:"config"`
	Evidence  Receipts   `json:"receipts"`
	Summary   Summary    `json:"summary"`
	Trades    []Trade    `json:"trades"`
	Positions []Position `json:"positions"`
	Curve     []Point    `json:"equity_curve"`
	Funding   []Payment  `json:"funding"`
	Audit     []Audit    `json:"audit"`
}

type order struct {
	d     signal.Decision
	e     signal.Event
	watch time.Time
}

// Run returns no partial result on a validation failure, gap or cancellation.
func Run(ctx context.Context, c Config, src VerifiedSource) (*Report, error) {
	if src == nil {
		return nil, ErrNotReady
	}
	if c.Start.IsZero() || c.Start.Year() < 1 || c.End.Year() > 9999 || !c.Start.Equal(c.Start.Truncate(time.Minute)) || !c.End.Equal(c.End.Truncate(time.Minute)) || !c.End.After(c.Start) || c.End.Sub(c.Start) > 366*24*time.Hour || c.TTL < 1 || c.TTL > 86400 || c.RunID == "" {
		return nil, errors.New("invalid interval, run or TTL")
	}
	c.Start, c.End = c.Start.UTC(), c.End.UTC()
	r := &Report{Version: "m07-v1", Strategy: signal.Version, Config: c, Trades: []Trade{}, Positions: []Position{}, Audit: []Audit{}, Funding: []Payment{}}
	a, err := newAccount(r)
	if err != nil {
		return nil, err
	}
	b, err := src.Load(ctx, c)
	if err != nil {
		return nil, err
	}
	if err = src.Verify(ctx, c, b); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrNotReady, err)
	}
	p := b.Evidence
	for _, id := range []string{p.Contract, p.Actions, p.Selection, p.RouteA, p.Market, p.Funding} {
		if strings.TrimSpace(id) == "" {
			return nil, ErrNotReady
		}
	}
	if len(b.Items) == 0 {
		return nil, ErrNotReady
	}
	if len(b.Minutes) != int(c.End.Sub(c.Start)/time.Minute)+1 {
		return nil, domain.ErrGap
	}
	r.Evidence = p
	dir, err := os.MkdirTemp("", "m07-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	j, err := signal.Create(ctx, filepath.Join(dir, "replay.db"), signal.Config{Stream: "m07", RunID: c.RunID, Mode: signal.Replay, TTLSeconds: c.TTL})
	if err != nil {
		return nil, err
	}
	defer j.Close()
	var pending []order
	cursor := 0
	invalid := map[string]bool{}
	filled := map[string]bool{}
	for n, m := range b.Minutes {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		at := c.Start.Add(time.Duration(n) * time.Minute)
		if !at.Equal(m.At) {
			return nil, domain.ErrGap
		}
		if err = a.mark(m); err != nil {
			return nil, fmt.Errorf("%s: %w", at, err)
		}
		// The opening print precedes decisions stamped exactly at this boundary.
		for _, o := range pending {
			s := o.d.Signal
			if invalid[s.ID] {
				r.skip(o.d, "invalidated_before_fill")
				continue
			}
			if !at.Equal(o.d.Intent.NextMinute) {
				return nil, domain.ErrGap
			}
			if !at.Before(o.watch) {
				r.skip(o.d, "selection_expired")
				continue
			}
			if err = a.fill(o, at); err != nil {
				return nil, fmt.Errorf("seq %d: %w", o.d.Seq, err)
			}
			filled[s.ID] = true
		}
		pending = pending[:0]
		if a.balance.Sign() <= 0 {
			return nil, errors.New("nonpositive balance: liquidation unsupported")
		}
		if eq, _ := a.value(); eq.Sign() <= 0 {
			return nil, errors.New("nonpositive equity: liquidation unsupported")
		}
		a.sample(at)
		for cursor < len(b.Items) {
			item := b.Items[cursor]
			e := item.Event
			now := e.AvailableAt.UTC()
			if now.Before(at) || !now.Before(c.End) {
				return nil, fmt.Errorf("invalid availability at seq %d", item.Seq)
			}
			if !now.Before(at.Add(time.Minute)) {
				break
			}
			clock, err := domain.NewManualClock(now)
			if err != nil {
				return nil, err
			}
			if _, err = j.Apply(ctx, int64(cursor), []signal.Item{item}, clock); err != nil {
				return nil, err
			}
			ds, err := j.Read(ctx, int64(cursor), 1)
			if err != nil {
				return nil, err
			}
			if len(ds) != 1 || ds[0].Seq != item.Seq {
				return nil, domain.ErrGap
			}
			cursor++
			d := ds[0]
			for _, id := range d.Invalidates {
				if filled[id] {
					return nil, fmt.Errorf("%w: revision after execution", ErrNotReady)
				}
				invalid[id] = true
			}
			switch d.Status {
			case signal.Duplicate, signal.Invalidated:
				r.skip(d, d.Reason)
			case signal.Accepted:
				if d.Intent == nil || d.Signal == nil || !d.Intent.SimulationOnly || d.Intent.Mode != signal.Replay || !d.Intent.SubmittedAt.Equal(now) || e.QuantityUnit != "base_asset" || e.Instrument.Venue != "binance" || e.Instrument.Market != "futures" || e.Instrument.ContractType != "perpetual" || !strings.HasSuffix(e.Instrument.Symbol, "USDT") {
					return nil, ErrNotReady
				}
				pending = append(pending, order{d, e, item.Watch.ExpiresAt})
			default:
				return nil, fmt.Errorf("%w: seq %d %s", ErrNotReady, d.Seq, d.Reason)
			}
		}
	}
	if cursor != len(b.Items) || len(pending) > 0 {
		return nil, domain.ErrGap
	}
	if len(r.Trades) == 0 {
		return nil, fmt.Errorf("%w: no executable signals", ErrNotReady)
	}
	a.finish()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if err = a.reconcile(); err != nil {
		return nil, err
	}
	return r, nil
}
func (r *Report) skip(d signal.Decision, reason string) {
	r.Audit = append(r.Audit, Audit{d.Seq, d.EventID, d.At, reason})
}
