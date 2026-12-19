package market

import (
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

type Statistic struct {
	SourceTime time.Time            `json:"source_time"`
	Fields     []Value              `json:"fields"`
	Times      domain.EvidenceTimes `json:"times"`
}
type statSlot struct {
	row      Statistic
	conflict bool
}
type StatisticWindow struct {
	Instrument domain.InstrumentKey `json:"instrument"`
	Dataset    Dataset              `json:"dataset"`
	AsOf       time.Time            `json:"as_of"`
	Quality    domain.Quality       `json:"quality"`
	Reason     string               `json:"reason,omitempty"`
	Expected   int                  `json:"expected"`
	Available  int                  `json:"available"`
	Rows       []Statistic          `json:"rows,omitempty"`
}
type statDef struct {
	path      string
	timeField string
	periodic  bool
	fields    []Field
	names     []string
}

func statisticDef(d Dataset) (statDef, bool) {
	decimal := func(path, unit string) Field { return dec(path, path, unit) }
	ratio := func() []Field {
		return []Field{decimal("longShortRatio", "ratio"), decimal("longAccount", "fraction"), decimal("shortAccount", "fraction")}
	}
	var x statDef
	switch d {
	case OpenInterest:
		x = statDef{"/fapi/v1/openInterest", "time", false, []Field{decimal("openInterest", "base")}, []string{"open_interest"}}
	case OIHistory:
		x = statDef{"/futures/data/openInterestHist", "timestamp", true, []Field{decimal("sumOpenInterest", "base"), decimal("sumOpenInterestValue", "quote")}, []string{"open_interest", "open_interest_notional"}}
	case GlobalRatio:
		x = statDef{"/futures/data/globalLongShortAccountRatio", "timestamp", true, ratio(), []string{"long_short_ratio", "long_account_fraction", "short_account_fraction"}}
	case TopAccountRatio:
		x = statDef{"/futures/data/topLongShortAccountRatio", "timestamp", true, ratio(), []string{"long_short_ratio", "long_account_fraction", "short_account_fraction"}}
	case TopPositionRatio:
		x = statDef{"/futures/data/topLongShortPositionRatio", "timestamp", true, ratio(), []string{"long_short_ratio", "long_position_fraction", "short_position_fraction"}}
	case TakerRatio:
		x = statDef{"/futures/data/takerlongshortRatio", "timestamp", true, []Field{decimal("buySellRatio", "ratio"), decimal("buyVol", "source_quantity"), decimal("sellVol", "source_quantity")}, []string{"taker_buy_sell_ratio", "taker_buy_volume", "taker_sell_volume"}}
	case Basis:
		x = statDef{"/futures/data/basis", "timestamp", true, []Field{decimal("basis", "quote/base"), decimal("basisRate", "fraction"), decimal("futuresPrice", "quote/base"), decimal("indexPrice", "quote/base")}, []string{"basis", "basis_rate", "futures_price", "index_price"}}
	case SettledFunding:
		x = statDef{"/fapi/v1/fundingRate", "fundingTime", false, []Field{decimal("fundingRate", "fraction"), optional(decimal("markPrice", "quote/base"))}, []string{"settled_funding_rate", "settlement_mark_price"}}
	default:
		return x, false
	}
	return x, true
}
func parseStats(d Dataset, c Contract, raw []byte, observed, available time.Time) ([]Statistic, error) {
	def, ok := statisticDef(d)
	if !ok {
		return nil, domain.ErrUnsupported
	}
	v, err := decode(raw)
	if err != nil {
		return nil, err
	}
	var rs []any
	if d == OpenInterest {
		if _, ok := v.(map[string]any); !ok {
			return nil, fmt.Errorf("unexpected OI object")
		}
		rs = []any{v}
	} else {
		var ok bool
		rs, ok = v.([]any)
		if !ok || len(rs) > l2StatCount {
			return nil, fmt.Errorf("invalid statistic array")
		}
	}
	out := make([]Statistic, 0, len(rs))
	seen := map[int64]bool{}
	for _, r := range rs {
		at, ok := atMS(r, def.timeField)
		if !ok || at.After(sourceTimeLimit(observed, available)) || seen[at.UnixMilli()] {
			return nil, fmt.Errorf("invalid/duplicate statistic timestamp")
		}
		seen[at.UnixMilli()] = true
		if d == Basis {
			if textAt(r, "pair") != c.Pair || textAt(r, "contractType") != c.Key.ContractType {
				return nil, fmt.Errorf("basis identity mismatch")
			}
		} else if d != TakerRatio {
			if textAt(r, "symbol") != c.Key.Symbol {
				return nil, fmt.Errorf("statistic symbol mismatch")
			}
		} else if s, ok := lookup(r, "symbol"); ok && s != c.Key.Symbol {
			return nil, fmt.Errorf("taker ratio identity mismatch")
		}
		if def.periodic && !at.Equal(at.Truncate(5*time.Minute)) {
			return nil, fmt.Errorf("statistic timestamp not aligned to 5m")
		}
		fs, valid := sampleFields(r, def.fields)
		if !valid {
			return nil, fmt.Errorf("invalid statistic field")
		}
		row := Statistic{SourceTime: at, Times: evidence(at, at, observed, available)}
		for i, f := range fs {
			q := domain.QualityKnown
			if f.Status != "observed" {
				q = domain.QualityMissing
			} else {
				val, ok := f.Value.(domain.Decimal)
				if !ok {
					return nil, fmt.Errorf("invalid statistic decimal")
				}
				// Basis and settled rates are signed. All quantity, price,
				// volume and ratio fields must be nonnegative.
				signed := d == Basis && (f.Path == "basis" || f.Path == "basisRate") || d == SettledFunding && f.Path == "fundingRate"
				if !signed && !nonnegative(val) {
					return nil, fmt.Errorf("negative statistic")
				}
				if f.Unit == "fraction" && (d == GlobalRatio || d == TopAccountRatio || d == TopPositionRatio) {
					one, _ := domain.ParseDecimal("1")
					if cmp, _ := val.Cmp(one); cmp > 0 {
						return nil, fmt.Errorf("invalid account/position fraction")
					}
				}
			}
			row.Fields = append(row.Fields, Value{Name: def.names[i], SourceField: f.Path, Kind: f.Kind, Unit: f.Unit, Quality: q, Reason: f.Reason, Value: f.Value})
		}
		out = append(out, row)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SourceTime.Before(out[j].SourceTime) })
	return out, nil
}
func mergeStats(old []statSlot, rows []Statistic) []statSlot {
	// The transient merge is also bounded: at most twice the retained count.
	byTime := map[int64]statSlot{}
	for _, s := range old {
		byTime[s.row.SourceTime.UnixMilli()] = s
	}
	for _, r := range rows {
		k := r.SourceTime.UnixMilli()
		if s, ok := byTime[k]; ok {
			if !reflect.DeepEqual(s.row.Fields, r.Fields) {
				s.conflict = true
				byTime[k] = s
			}
		} else {
			byTime[k] = statSlot{row: r}
		}
	}
	keys := make([]int64, 0, len(byTime))
	for k := range byTime {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	if len(keys) > l2StatCount {
		keys = keys[len(keys)-l2StatCount:]
	}
	out := make([]statSlot, 0, len(keys))
	for _, k := range keys {
		out = append(out, byTime[k])
	}
	return out
}
func statTTL(d Dataset) time.Duration {
	switch d {
	case OpenInterest:
		return 2 * time.Minute
	case SettledFunding:
		return 24 * time.Hour
	default:
		return 15 * time.Minute
	}
}
func statPeriod(d Dataset) time.Duration {
	switch d {
	case OpenInterest:
		return time.Minute
	case SettledFunding:
		return 15 * time.Minute
	default:
		return 5 * time.Minute
	}
}
func (l *L2) ReadStatistics(key domain.InstrumentKey, d Dataset, count int, asOf time.Time) StatisticWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	t := l.targets[key.Symbol]
	if t == nil || t.key != key || t.refs[d] == 0 {
		return StatisticWindow{Instrument: key, Dataset: d, AsOf: asOf, Quality: domain.QualityUnknown, Reason: "not_subscribed"}
	}
	return l.statisticsLocked(t, d, count, asOf)
}
func (l *L2) statisticsLocked(t *l2Target, d Dataset, count int, asOf time.Time) StatisticWindow {
	w := StatisticWindow{Instrument: t.key, Dataset: d, AsOf: asOf, Quality: domain.QualityUnknown}
	def, ok := statisticDef(d)
	if !ok || count < 1 || count > l2StatCount {
		w.Reason = "unsupported_dataset_or_window"
		return w
	}
	if asOf.IsZero() || asOf.After(l.engine.clock.Now()) || !l.targetValid(t, asOf) {
		w.Reason = "catalog_or_as_of_unavailable"
		return w
	}
	w.Expected = count
	if t.jobs[d].reason == "request_failed" || t.jobs[d].reason == "invalid_response" || t.jobs[d].reason == "empty_response" {
		w.Reason = t.jobs[d].reason
		return w
	}
	slots := t.stats[d]
	for i := len(slots) - 1; i >= 0 && len(w.Rows) < count; i-- {
		s := slots[i]
		if s.row.SourceTime.After(asOf) {
			continue
		}
		// Do not silently skip a newer unavailable publication or conflict to
		// make an apparently complete rolling series.
		if !s.row.Times.AvailableBy(asOf) {
			w.Reason = "sample_not_available_as_of"
			w.Rows = nil
			return w
		}
		if s.conflict {
			w.Quality = domain.QualityConflict
			w.Reason = "conflicting_statistic"
			w.Rows = nil
			return w
		}
		if len(w.Rows) == 0 && asOf.Sub(s.row.SourceTime) > statTTL(d) {
			w.Quality = domain.QualityStale
			w.Reason = "source_statistic_expired"
			return w
		}
		if def.periodic && len(w.Rows) > 0 && !s.row.SourceTime.Add(5*time.Minute).Equal(w.Rows[len(w.Rows)-1].SourceTime) {
			w.Quality = domain.QualityMissing
			w.Reason = "statistic_window_gap"
			w.Rows = nil
			return w
		}
		row := s.row
		row.Fields = append([]Value(nil), row.Fields...)
		w.Rows = append(w.Rows, row)
	}
	w.Available = len(w.Rows)
	for i, j := 0, len(w.Rows)-1; i < j; i, j = i+1, j-1 {
		w.Rows[i], w.Rows[j] = w.Rows[j], w.Rows[i]
	}
	if len(w.Rows) < count {
		w.Quality = domain.QualityMissing
		w.Reason = "insufficient_observed_samples"
		return w
	}
	w.Quality = domain.QualityKnown
	return w
}
