// Package pipeline implements M03 retrospective evidence governance.
// It consumes frozen M01 evidence; it has no network or acquisition authority.
package pipeline

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const Version = "m03-v3.3-1"
const maxPayload = 8 << 20

func digest(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func key(parts ...string) string {
	b, _ := json.Marshal(parts)
	return digest(b)
}

// Value separates a source's reported value from its unit and quality. A
// reported amount without a unit is not eligible for an arithmetic sum.
type Value struct {
	Amount domain.DecimalObservation `json:"amount"`
	Unit   string                    `json:"unit,omitempty"`
}

type Record struct {
	EventKey      string                 `json:"event_key,omitempty"`
	ID            string                 `json:"id"`
	Trader        domain.SourceTraderKey `json:"trader"`
	Kind          string                 `json:"kind"`
	ContentHash   string                 `json:"content_hash"`
	Symbol        string                 `json:"symbol,omitempty"`
	Venue         string                 `json:"venue,omitempty"`
	Market        string                 `json:"market,omitempty"`
	ContractType  string                 `json:"contract_type,omitempty"`
	Base          string                 `json:"base,omitempty"`
	Quote         string                 `json:"quote,omitempty"`
	Side          domain.Side            `json:"side,omitempty"`
	PositionSide  domain.PositionSide    `json:"position_side,omitempty"`
	ReportedSide  string                 `json:"reported_side,omitempty"`
	Action        string                 `json:"reported_action,omitempty"`
	PnLKind       string                 `json:"reported_pnl_kind,omitempty"`
	SourceQuality string                 `json:"reported_quality,omitempty"`
	SourceType    string                 `json:"reported_source_type,omitempty"`
	SourceStatus  string                 `json:"reported_status,omitempty"`
	EventTime     domain.Timestamp       `json:"event_time"`
	SourceTime    domain.Timestamp       `json:"source_time"`
	OpenTime      domain.Timestamp       `json:"open_time"`
	CloseTime     domain.Timestamp       `json:"close_time"`
	Amounts       map[string]Value       `json:"amounts"`
	Flags         map[string]bool        `json:"flags"`
	Issues        []string               `json:"issues"`
	Behavior      *Behavior              `json:"behavior,omitempty"`
	DurationMS    *int64                 `json:"reported_duration_ms,omitempty"`
	// Legacy available_at is explicitly unknown. This is a retrospective
	// publication, not an as-of market/strategy reader.
	DecisionEligible bool `json:"decision_eligible"`
}

type Behavior struct {
	Action  string         `json:"action"`
	Before  domain.Decimal `json:"before"`
	After   domain.Decimal `json:"after"`
	Delta   domain.Decimal `json:"delta"`
	Closed  domain.Decimal `json:"closed"`
	Opened  domain.Decimal `json:"opened"`
	Quality domain.Quality `json:"quality"`
	Reason  string         `json:"reason,omitempty"`
}

// Decode without duplicate object keys or float64 conversion. The recursive
// limit protects historical imports; canonical encoding matches M01 runtime.
func decode(raw []byte) (any, error) {
	if len(raw) == 0 || len(raw) > maxPayload {
		return nil, fmt.Errorf("invalid evidence size")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var read func(int) (any, error)
	read = func(depth int) (any, error) {
		if depth > 64 {
			return nil, fmt.Errorf("JSON nesting limit")
		}
		t, err := d.Token()
		if err != nil {
			return nil, err
		}
		switch t {
		case json.Delim('{'):
			m := map[string]any{}
			for d.More() {
				k, e := d.Token()
				if e != nil {
					return nil, e
				}
				s, ok := k.(string)
				if !ok {
					return nil, fmt.Errorf("invalid object key")
				}
				if _, exists := m[s]; exists {
					return nil, fmt.Errorf("duplicate object key")
				}
				v, e := read(depth + 1)
				if e != nil {
					return nil, e
				}
				m[s] = v
			}
			_, err = d.Token()
			return m, err
		case json.Delim('['):
			a := []any{}
			for d.More() {
				v, e := read(depth + 1)
				if e != nil {
					return nil, e
				}
				a = append(a, v)
			}
			_, err = d.Token()
			return a, err
		default:
			return t, nil
		}
	}
	v, err := read(0)
	if err != nil {
		return nil, err
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, fmt.Errorf("trailing JSON")
	}
	return v, nil
}

func object(v any) (map[string]any, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected object")
	}
	return m, nil
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func scalar(v any) string {
	if n, ok := v.(json.Number); ok {
		return n.String()
	}
	return str(v)
}

func integer(v any) (int64, bool) {
	n, err := strconv.ParseInt(scalar(v), 10, 64)
	return n, err == nil
}

func timestamp(v any) domain.Timestamp {
	s := scalar(v)
	var out domain.Timestamp
	if n, ok := integer(v); ok && n > 0 && n <= 253402300799999 {
		out, _ = domain.NewTimestamp(time.UnixMilli(n))
	} else if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		out, _ = domain.NewTimestamp(t)
	}
	return out
}

// Exact exponent expansion, bounded to the common domain decimal contract.
func decimal(v any) (domain.Decimal, error) {
	s := scalar(v)
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		exp, err := strconv.Atoi(s[i+1:])
		if err != nil || exp < -128 || exp > 128 {
			return domain.Decimal{}, fmt.Errorf("invalid decimal exponent")
		}
		mantissa := s[:i]
		if _, err := domain.ParseDecimal(mantissa); err != nil {
			return domain.Decimal{}, err
		}
		sign := ""
		if strings.HasPrefix(mantissa, "-") {
			sign, mantissa = "-", mantissa[1:]
		}
		w, f, _ := strings.Cut(mantissa, ".")
		digits := w + f
		p := len(w) + exp
		switch {
		case p <= 0:
			s = sign + "0." + strings.Repeat("0", -p) + digits
		case p >= len(digits):
			s = sign + digits + strings.Repeat("0", p-len(digits))
		default:
			s = sign + digits[:p] + "." + digits[p:]
		}
	}
	return domain.ParseDecimal(s)
}

func zero() domain.Decimal {
	d, _ := domain.ParseDecimal("0")
	return d
}

func sign(d domain.Decimal) (int, error) { return d.Cmp(zero()) }

// Reconstruct computes a *single* independently anchored order transition.
// BOTH denotes a verified signed net position; LONG and SHORT use positive
// magnitude, and cannot cross zero. Unknown baseline never becomes zero.
func Reconstruct(before, qty domain.Decimal, side domain.Side, position domain.PositionSide) (Behavior, error) {
	b := Behavior{Before: before, Action: "unknown", Quality: domain.QualityUnknown, Reason: "baseline_or_direction_unknown"}
	if !qty.Known() || !side.Valid() || !position.Valid() {
		return b, nil
	}
	q, err := sign(qty)
	if err != nil || q <= 0 {
		return b, fmt.Errorf("nonpositive quantity")
	}
	delta := qty
	if side == domain.Sell {
		delta, err = zero().Sub(qty)
		if err != nil {
			return b, err
		}
	}
	if position == domain.Short {
		delta, err = zero().Sub(delta)
		if err != nil {
			return b, err
		}
	}
	b.Delta = delta
	if !before.Known() {
		return b, nil
	}
	bs, err := sign(before)
	if err != nil {
		return b, err
	}
	after, err := before.Add(delta)
	if err != nil {
		return b, err
	}
	as, err := sign(after)
	if err != nil {
		return b, err
	}
	if position != domain.Both && (bs < 0 || as < 0) {
		b.Quality, b.Reason = domain.QualityConflict, "hedge_side_crosses_zero"
		return b, nil
	}
	b.After, b.Closed, b.Opened = after, zero(), zero()
	b.Quality, b.Reason = domain.QualityKnown, ""
	ds, _ := sign(delta)
	abs := func(x domain.Decimal) (domain.Decimal, error) {
		if s, _ := sign(x); s < 0 {
			return zero().Sub(x)
		}
		return x, nil
	}
	switch {
	case bs == 0:
		b.Action, b.Opened = "open", qty
	case bs == ds:
		b.Action, b.Opened = "add", qty
	case as == 0:
		b.Action, b.Closed = "close", qty
	case as == bs:
		b.Action, b.Closed = "reduce", qty
	default:
		b.Action = "reverse"
		if b.Closed, err = abs(before); err != nil {
			return b, err
		}
		if b.Opened, err = abs(after); err != nil {
			return b, err
		}
	}
	return b, nil
}
