package legacy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

type fieldCheck struct {
	Field          string
	Value          *string
	Unit           *string
	Comparison     string
	LegacyStorage  string  `json:"-"`
	LegacyValue    *string `json:"-"`
	UnitExpected   bool    `json:"-"`
	LegacyUnit     *string `json:"-"`
	UnitComparable bool    `json:"-"`
}

type businessRow struct {
	Key, Revision, Source, SourceID, Dataset, RecordKey string
	Raw                                                 []byte
	RawKind                                             string
	ObservedAt                                          *string
	Fields                                              []fieldCheck
	Times                                               []timeCheck
	Issue                                               string
	Radar                                               radarRow
}

type rowCells map[string]archiveCell

func (c rowCells) text(name string) string {
	v := c[name]
	if v.Kind == "text" {
		return string(v.Bytes)
	}
	if v.Kind == "integer" {
		return v.Value
	}
	return ""
}

func hashParts(parts ...string) string {
	b, _ := json.Marshal(parts)
	return archiveHash(b)
}

// Decode objects without silently accepting duplicate field names. Original
// bytes are kept independently; no JSON reserialization is called raw evidence.
func rawObject(raw []byte) (map[string]json.RawMessage, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	tok, err := d.Token()
	if err != nil || tok != json.Delim('{') {
		return nil, fmt.Errorf("expected raw object")
	}
	m := map[string]json.RawMessage{}
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return nil, err
		}
		key, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("invalid object key")
		}
		if _, exists := m[key]; exists {
			return nil, fmt.Errorf("duplicate raw key")
		}
		var val json.RawMessage
		if err := d.Decode(&val); err != nil {
			return nil, err
		}
		m[key] = val
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, fmt.Errorf("trailing raw JSON")
	}
	return m, nil
}

func rawScalar(raw json.RawMessage) string {
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return ""
	}
	var s string
	if raw[0] == '"' {
		if json.Unmarshal(raw, &s) == nil {
			return s
		}
		return ""
	}
	var n json.Number
	if json.Unmarshal(raw, &n) == nil {
		return n.String()
	}
	return ""
}

func rawText(raw json.RawMessage) string {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return ""
}

func knownTime(s string) *string {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil || t.IsZero() {
		return nil
	}
	value := t.UTC().Format(time.RFC3339Nano)
	return &value
}

type timeCheck struct {
	Field   string
	Value   *string
	Quality string
}

func timeTextCheck(field, s string) timeCheck {
	out := timeCheck{Field: field, Quality: "missing"}
	if s != "" {
		out.Value = knownTime(s)
		out.Quality = "invalid"
		if out.Value != nil {
			out.Quality = "reported"
		}
	}
	return out
}

func timeMSCheck(field, s string) timeCheck {
	out := timeCheck{Field: field, Quality: "missing"}
	if s == "" {
		return out
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 || n > 253402300799999 {
		out.Quality = "invalid"
		return out
	}
	value := time.UnixMilli(n).UTC().Format(time.RFC3339Nano)
	out.Value, out.Quality = &value, "reported"
	return out
}

type fieldSpec struct{ raw, legacy, unit string }

var numericSpecs = map[string][]fieldSpec{
	"trader_snapshots":         {{"roi", "roi", ""}, {"pnl", "pnl", "pnlCurrency"}, {"mdd", "mdd", ""}, {"winRate", "win_rate", ""}, {"copierPnl", "copier_pnl", "copierPnlAsset"}, {"copyAum", "copy_aum", "copyAumAsset"}, {"currentCopyCount", "current_copy_count", ""}},
	"trader_detail_snapshots":  {{"marginBalance", "margin_balance", "marginBalanceAsset"}, {"copyAum", "copy_aum", "copyAumAsset"}, {"copierPnl", "copier_pnl", "copierPnlAsset"}, {"currentCopyCount", "current_copy_count", ""}, {"totalCopyCount", "total_copy_count", ""}},
	"positions":                {{"avgCost", "avg_cost", ""}, {"avgClosePrice", "avg_close_price", ""}, {"closingPnl", "closing_pnl", "pnlCurrency"}, {"maxOpenInterest", "max_open_interest", ""}, {"closedVolume", "closed_volume", ""}, {"leverage", "leverage", ""}, {"roi", "roi_raw", ""}},
	"position_revisions":       {{"avgCost", "", ""}, {"avgClosePrice", "", ""}, {"closingPnl", "", "pnlCurrency"}, {"maxOpenInterest", "", ""}, {"closedVolume", "", ""}, {"leverage", "", ""}, {"roi", "", ""}},
	"copier_snapshots":         {{"marginBalance", "margin_balance", "marginBalanceAsset"}, {"totalPnl", "total_pnl", "totalPnlAsset"}, {"totalRoi", "total_roi", ""}},
	"order_observations":       {{"executedQty", "", ""}, {"avgPrice", "", ""}, {"totalPnl", "", "pnlCurrency"}},
	"order_boundary_additions": {{"executedQty", "", ""}, {"avgPrice", "", ""}, {"totalPnl", "", "pnlCurrency"}},
	"order_fingerprints":       {{"executedQty", "executed_qty", ""}, {"avgPrice", "avg_price", ""}, {"totalPnl", "total_pnl", "pnlCurrency"}},
	"radar_records":            {{"quantity", "quantity", "quantityUnit"}, {"price", "price", ""}, {"beforeQuantity", "before_quantity", "quantityUnit"}, {"afterQuantity", "after_quantity", "quantityUnit"}, {"equity", "equity", ""}, {"marginBalance", "margin_balance", ""}, {"notional", "notional", ""}, {"unrealizedPnl", "unrealized_pnl", "pnlCurrency"}, {"realizedPnl", "realized_pnl", "pnlCurrency"}, {"estimatedPnl", "estimated_pnl", "pnlCurrency"}},
}

// Expand exponent notation as decimal text, never through float64.
func sourceDecimal(s string) (domain.Decimal, error) {
	i := strings.IndexAny(s, "eE")
	if i < 0 {
		return domain.ParseDecimal(s)
	}
	exp, err := strconv.Atoi(s[i+1:])
	if err != nil || exp < -192 || exp > 192 {
		return domain.Decimal{}, fmt.Errorf("invalid source exponent")
	}
	mantissa := s[:i]
	if _, err := domain.ParseDecimal(mantissa); err != nil {
		return domain.Decimal{}, err
	}
	sign := ""
	if strings.HasPrefix(mantissa, "-") {
		sign, mantissa = "-", mantissa[1:]
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	digits := whole + fraction
	point := len(whole) + exp
	switch {
	case point <= 0:
		s = sign + "0." + strings.Repeat("0", -point) + digits
	case point >= len(digits):
		s = sign + digits + strings.Repeat("0", point-len(digits))
	default:
		s = sign + digits[:point] + "." + digits[point:]
	}
	return domain.ParseDecimal(s)
}

func numericCheck(spec fieldSpec, c rowCells, raw map[string]json.RawMessage, kind string) fieldCheck {
	out := fieldCheck{Field: spec.raw, Comparison: "missing"}
	old := c[spec.legacy]
	out.LegacyStorage, out.UnitExpected = old.Kind, spec.unit != ""
	if old.Kind != "" && old.Kind != "null" {
		value := old.Value
		if old.Kind == "text" || old.Kind == "blob" {
			value = string(old.Bytes)
		}
		out.LegacyValue = &value
	}
	if spec.unit != "" {
		if unit := rawText(raw[spec.unit]); unit != "" {
			out.Unit = &unit
		}
		legacyUnit := map[string]string{"marginBalanceAsset": "margin_asset", "totalPnlAsset": "pnl_asset", "pnlCurrency": "pnl_currency", "quantityUnit": "quantity_unit"}[spec.unit]
		if legacyUnit != "" {
			if _, exists := c[legacyUnit]; exists {
				out.UnitComparable = true
				if unit := c.text(legacyUnit); unit != "" {
					out.LegacyUnit = &unit
				}
			}
		}
	}
	lexical := rawScalar(raw[spec.raw])
	if lexical == "" {
		if len(raw[spec.raw]) != 0 && !bytes.Equal(raw[spec.raw], []byte("null")) {
			out.Comparison = "invalid_raw"
		} else if old.Kind != "" && old.Kind != "null" {
			out.Comparison = "legacy_only_unverified"
		}
		return out
	}
	dec, err := sourceDecimal(lexical)
	if err != nil {
		out.Comparison = "invalid_raw"
		return out
	}
	value := dec.String()
	out.Value = &value
	if kind != "raw_json" {
		out.Value = nil
		out.Comparison = "derived_only_unverified"
		return out
	}
	switch old.Kind {
	case "", "null":
		out.Comparison = "raw_only"
	case "integer", "text":
		other, err := sourceDecimal(c.text(spec.legacy))
		if err != nil {
			out.Comparison = "invalid_legacy"
		} else if cmp, err := dec.Cmp(other); err == nil && cmp == 0 {
			out.Comparison = "exact_match"
		} else {
			out.Comparison = "mismatch"
		}
	case "real":
		bits, e1 := strconv.ParseUint(old.Value, 16, 64)
		n, e2 := strconv.ParseFloat(lexical, 64)
		if e1 == nil && e2 == nil && math.Float64bits(n) == bits {
			out.Comparison = "real_approx_match"
		} else {
			out.Comparison = "real_mismatch"
		}
	default:
		out.Comparison = "invalid_legacy"
	}
	return out
}

func mapBusinessRow(lineage, library string, table Table, row archiveRow) (businessRow, error) {
	return mapBusinessRowVersion(lineage, library, table, row, 2)
}

func mapBusinessRowVersion(lineage, library string, table Table, row archiveRow, version int) (businessRow, error) {
	out := businessRow{Revision: row.Digest, Dataset: table.Name}
	if archiveHash(row.Payload) != row.Digest {
		return out, fmt.Errorf("source row digest mismatch")
	}
	var cells []archiveCell
	if err := json.Unmarshal(row.Payload, &cells); err != nil {
		return out, err
	}
	if len(cells) != len(table.Columns) {
		return out, fmt.Errorf("source row width mismatch")
	}
	c := rowCells{}
	var pk []Column
	for i, col := range table.Columns {
		c[col.Name] = cells[i]
		if col.PrimaryKey > 0 {
			pk = append(pk, col)
		}
	}
	sort.Slice(pk, func(i, j int) bool { return pk[i].PrimaryKey < pk[j].PrimaryKey })
	parts := []string{lineage, library, table.Name}
	for _, col := range pk {
		v := c[col.Name]
		if v.Kind == "null" {
			out.Issue = "nullable_primary_key"
		}
		b, _ := json.Marshal(v)
		parts = append(parts, col.Name, string(b))
	}
	if len(pk) == 0 {
		out.Issue = "no_stable_primary_key"
	}
	out.Key = hashParts(parts...)
	out.Source, out.SourceID = c.text("source"), c.text("source_id")
	out.RecordKey = out.Key
	switch table.Name {
	case "positions", "position_revisions":
		out.Dataset, out.RecordKey = "position", c.text("position_id")
	case "order_observations", "order_boundary_additions", "order_fingerprints":
		out.Dataset, out.RecordKey = "order", c.text("fingerprint")
	case "radar_records":
		out.Dataset, out.RecordKey = "radar:"+c.text("kind"), c.text("record_key")
	case "radar_responses":
		out.Source = "911quant"
	}
	if out.SourceID != "" && out.Source == "" {
		out.Issue = "missing_source"
	}
	if out.RecordKey == "" {
		out.Issue = "missing_record_key"
	}
	if out.Source != "" && out.SourceID != "" {
		key := domain.SourceTraderKey{Source: domain.SourceID(out.Source), ExternalID: out.SourceID}
		if key.Validate() != nil {
			out.Issue = "invalid_source_identity"
		}
	}
	for _, name := range []string{"observed_at", "first_seen_at", "last_seen_at", "collected_at", "fetched_at", "started_at", "finished_at", "source_time", "detected_at"} {
		if _, exists := c[name]; !exists {
			continue
		}
		check := timeTextCheck(name, c.text(name))
		out.Times = append(out.Times, check)
		if (name == "observed_at" || name == "first_seen_at") && out.ObservedAt == nil {
			out.ObservedAt = check.Value
		}
	}
	for _, name := range []string{"order_time_ms", "update_time_ms", "opened_ms", "closed_ms", "updated_ms", "created_ms", "last_trade_ms", "started_ms"} {
		if _, exists := c[name]; exists {
			out.Times = append(out.Times, timeMSCheck(name, c.text(name)))
		}
	}
	var obj map[string]json.RawMessage
	for _, name := range []string{"raw_json", "raw_page_json", "canonical_json"} {
		if v, ok := c[name]; ok && v.Kind != "null" {
			out.Raw, out.RawKind = v.Bytes, name
			if v.Kind != "text" && v.Kind != "blob" || !json.Valid(v.Bytes) {
				out.Issue = "invalid_payload"
			} else if spec := numericSpecs[table.Name]; len(spec) > 0 {
				var err error
				obj, err = rawObject(v.Bytes)
				if err != nil {
					out.Issue = "invalid_raw_object"
				}
			}
			break
		}
	}
	if out.RawKind == "raw_json" && out.Dataset == "order" {
		out.Times = append(out.Times, timeMSCheck("raw_orderTime", rawScalar(obj["orderTime"])), timeMSCheck("raw_orderUpdateTime", rawScalar(obj["orderUpdateTime"])))
	}
	for _, spec := range numericSpecs[table.Name] {
		// Radar history/positions use distinct source field names.
		if table.Name == "radar_records" {
			if spec.raw == "quantity" && c.text("kind") == "history" {
				spec.raw = "closedQuantity"
			}
			if spec.raw == "price" && c.text("kind") == "history" {
				spec.raw = "exitPrice"
			}
			if spec.raw == "price" && c.text("kind") == "position" {
				spec.raw = "entryPrice"
			}
		}
		out.Fields = append(out.Fields, numericCheck(spec, c, obj, out.RawKind))
	}
	if version >= 2 && out.RawKind == "raw_json" {
		for _, pair := range extraTimePairs(table.Name) {
			if _, exists := c[pair[1]]; !exists {
				continue
			}
			value := rawScalar(obj[pair[0]])
			check := timeMSCheck("raw_"+pair[0], value)
			if table.Name == "radar_records" {
				check = timeTextCheck("raw_"+pair[0], value)
			}
			if t := knownTime(value); t != nil {
				check.Value, check.Quality = t, "reported"
			}
			out.Times = append(out.Times, check)
		}
	}
	if version >= 2 && library == "main" {
		out.Radar = radarMetadata(table, c)
		if table.Name == "radar_observations" && out.Radar.Valid && out.Issue == "" && out.RawKind == "" {
			out.Source, out.RawKind = "911quant", "relation"
		}
	}
	if table.Class == "source_evidence" && out.RawKind == "" {
		out.Issue = "missing_original_payload"
	}
	if strings.Contains(out.Dataset, "radar:") && c.text("kind") == "" {
		out.Issue = "missing_radar_kind"
	}
	return out, nil
}

func extraTimePairs(table string) [][2]string {
	switch table {
	case "trader_detail_snapshots":
		return [][2]string{{"startTime", "started_ms"}, {"lastTradeTime", "last_trade_ms"}}
	case "positions":
		return [][2]string{{"opened", "opened_ms"}, {"closed", "closed_ms"}, {"updateTime", "updated_ms"}}
	case "position_revisions":
		return [][2]string{{"updateTime", "updated_ms"}}
	case "copier_snapshots":
		return [][2]string{{"createTime", "created_ms"}}
	case "radar_records":
		return [][2]string{{"sourceTime", "source_time"}, {"detectedAt", "detected_at"}}
	default:
		return nil
	}
}
