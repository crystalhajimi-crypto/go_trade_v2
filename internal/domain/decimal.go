package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
)

// Decimal is an immutable exact finite decimal. Its zero value is unknown, not 0.
// Wire format is a JSON string or null; input also accepts plain JSON numbers.
type Decimal struct{ text string }

const MaxDecimalDigits = 128
const MaxDecimalScale = 64

func ParseDecimal(s string) (Decimal, error) {
	if len(s) == 0 || len(s) > MaxDecimalDigits+2 {
		return Decimal{}, fmt.Errorf("invalid decimal length")
	}
	neg := strings.HasPrefix(s, "-")
	if neg {
		s = s[1:]
	}
	whole, frac, dot := strings.Cut(s, ".")
	if whole == "" || (dot && frac == "") || len(whole)+len(frac) > MaxDecimalDigits || len(frac) > MaxDecimalScale {
		return Decimal{}, fmt.Errorf("invalid decimal precision")
	}
	for _, c := range whole + frac {
		if c < '0' || c > '9' {
			return Decimal{}, fmt.Errorf("invalid decimal digit")
		}
	}
	whole = strings.TrimLeft(whole, "0")
	if whole == "" {
		whole = "0"
	}
	frac = strings.TrimRight(frac, "0")
	if frac != "" {
		whole += "." + frac
	}
	if neg && whole != "0" {
		whole = "-" + whole
	}
	return Decimal{text: whole}, nil
}

func (d Decimal) Known() bool { return d.text != "" }

// String returns the canonical text, or the empty string for unknown.
func (d Decimal) String() string { return d.text }
func (d Decimal) MarshalJSON() ([]byte, error) {
	if !d.Known() {
		return []byte("null"), nil
	}
	return json.Marshal(d.text)
}
func (d *Decimal) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if bytes.Equal(b, []byte("null")) {
		*d = Decimal{}
		return nil
	}
	s := string(b)
	if len(b) > 0 && b[0] == '"' {
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
	}
	next, err := ParseDecimal(s)
	if err == nil {
		*d = next
	}
	return err
}
func (d Decimal) scale() int { _, f, _ := strings.Cut(d.text, "."); return len(f) }
func operands(a, b Decimal) (*big.Rat, *big.Rat, error) {
	if !a.Known() || !b.Known() {
		return nil, nil, ErrMissing
	}
	x, _ := new(big.Rat).SetString(a.text)
	y, _ := new(big.Rat).SetString(b.text)
	return x, y, nil
}
func (d Decimal) Add(b Decimal) (Decimal, error) {
	x, y, e := operands(d, b)
	if e != nil {
		return Decimal{}, e
	}
	return resultDecimal(x.Add(x, y), max(d.scale(), b.scale()))
}
func (d Decimal) Sub(b Decimal) (Decimal, error) {
	x, y, e := operands(d, b)
	if e != nil {
		return Decimal{}, e
	}
	return resultDecimal(x.Sub(x, y), max(d.scale(), b.scale()))
}
func (d Decimal) Mul(b Decimal) (Decimal, error) {
	x, y, e := operands(d, b)
	if e != nil {
		return Decimal{}, e
	}
	s := d.scale() + b.scale()
	return resultDecimal(x.Mul(x, y), s)
}
func resultDecimal(r *big.Rat, scale int) (Decimal, error) {
	s := r.FloatString(scale)
	if scale > 0 {
		s = strings.TrimSuffix(strings.TrimRight(s, "0"), ".")
	}
	return ParseDecimal(s)
}
func (d Decimal) Cmp(b Decimal) (int, error) {
	x, y, e := operands(d, b)
	if e != nil {
		return 0, e
	}
	return x.Cmp(y), nil
}

// Quo rounds to the requested decimal places, ties away from zero. No implicit division precision.
func (d Decimal) Quo(b Decimal, scale int) (Decimal, error) {
	if scale < 0 || scale > MaxDecimalScale {
		return Decimal{}, fmt.Errorf("invalid division scale")
	}
	x, y, e := operands(d, b)
	if e != nil {
		return Decimal{}, e
	}
	if y.Sign() == 0 {
		return Decimal{}, fmt.Errorf("division by zero")
	}
	return resultDecimal(x.Quo(x, y), scale)
}
