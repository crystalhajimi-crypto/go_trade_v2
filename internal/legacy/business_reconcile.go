package legacy

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

func businessVersion(ctx context.Context, db *storage.DB) (int, error) {
	var n int
	err := db.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT version FROM m01_business_meta WHERE id=1").Scan(&n)
	})
	return n, err
}

type radarRow struct {
	Kind             string
	Response, Record int64
	Valid            bool
}

func radarMetadata(table Table, cells rowCells) radarRow {
	out := radarRow{Kind: table.Name}
	id := func(key string, allowZero bool) (int64, bool) {
		c := cells[key]
		v, err := strconv.ParseInt(c.Value, 10, 64)
		return v, c.Kind == "integer" && err == nil && (v > 0 || allowZero && v == 0)
	}
	switch table.Name {
	case "radar_observations":
		var a, b bool
		out.Response, a = id("response_id", false)
		out.Record, b = id("record_id", false)
		_, c := id("row_number", true)
		pk := map[string]int{}
		for _, col := range table.Columns {
			if col.PrimaryKey > 0 {
				pk[col.Name] = col.PrimaryKey
			}
		}
		out.Valid = a && b && c && len(pk) == 2 && pk["response_id"] == 1 && pk["row_number"] == 2
	case "radar_records":
		out.Record, out.Valid = id("id", false)
	case "radar_responses":
		out.Response, out.Valid = id("id", false)
	default:
		out.Kind = ""
	}
	return out
}

type RadarLinkReport struct {
	ObservationRows, Verified, InvalidObservation, MissingResponse, MissingRecord int64
	InvalidResponse, InvalidRecord                                                int64
	DistinctResponseRefs, DistinctRecordRefs                                      int64
}

type radarTracker struct {
	report                   RadarLinkReport
	responses, records       map[int64]bool
	responseRefs, recordRefs map[int64]int64
}

func newRadarTracker() *radarTracker {
	return &radarTracker{responses: map[int64]bool{}, records: map[int64]bool{}, responseRefs: map[int64]int64{}, recordRefs: map[int64]int64{}}
}

func (t *radarTracker) add(m businessRow) error {
	r := m.Radar
	switch r.Kind {
	case "radar_observations":
		t.report.ObservationRows++
		if !r.Valid || m.Issue != "" || m.RawKind != "relation" {
			t.report.InvalidObservation++
			return nil
		}
		t.responseRefs[r.Response]++
		t.recordRefs[r.Record]++
	case "radar_responses":
		if !r.Valid {
			return fmt.Errorf("invalid radar response primary key")
		}
		if _, exists := t.responses[r.Response]; exists {
			return fmt.Errorf("duplicate radar response primary key")
		}
		t.responses[r.Response] = m.Issue == "" && m.RawKind == "raw_json"
	case "radar_records":
		if !r.Valid {
			return fmt.Errorf("invalid radar record primary key")
		}
		if _, exists := t.records[r.Record]; exists {
			return fmt.Errorf("duplicate radar record primary key")
		}
		t.records[r.Record] = m.Issue == "" && m.RawKind == "raw_json"
	}
	// Bound the in-memory relationship inventory; fail rather than omit rows.
	if len(t.responses)+len(t.records)+len(t.responseRefs)+len(t.recordRefs) > 4000000 {
		return fmt.Errorf("radar relationship inventory exceeds offline limit")
	}
	return nil
}

func (t *radarTracker) finish() RadarLinkReport {
	r := t.report
	r.DistinctResponseRefs = int64(len(t.responseRefs))
	r.DistinctRecordRefs = int64(len(t.recordRefs))
	for id, n := range t.responseRefs {
		ok, exists := t.responses[id]
		if !exists {
			r.MissingResponse += n
		} else if !ok {
			r.InvalidResponse += n
		}
	}
	for id, n := range t.recordRefs {
		ok, exists := t.records[id]
		if !exists {
			r.MissingRecord += n
		} else if !ok {
			r.InvalidRecord += n
		}
	}
	// Missing/invalid parent counts may overlap. Only claim an exact verified
	// total if every relationship passed; otherwise the import cannot complete.
	if r.InvalidObservation+r.MissingResponse+r.MissingRecord+r.InvalidResponse+r.InvalidRecord == 0 {
		r.Verified = r.ObservationRows
	}
	return r
}

type ReconcileSummary struct {
	SourceRows, Mapped, Quarantined, RetainedOldOnly           int64
	Unaccounted                                                int64
	AmountStates, TimeStates, TimeComparisons, UnitComparisons map[string]int64
	UnknownUnits                                               int64
	NumericDifferences                                         []DifferenceSample
	TimeDifferences                                            []DifferenceSample
}

// Samples are bounded diagnostics; state counts remain exhaustive.
type DifferenceSample struct {
	Library, Table, RowKey, Revision, Field, State string
	RawValue, LegacyValue, Unit                    *string
	LegacyStorage                                  string
}

const differenceSampleLimit = 200

func classifyBusinessRow(ctx context.Context, out *BusinessReport, table ArchiveTable, row archiveRow, identities map[[2]string]bool, result *BusinessTableReport) (businessRow, error) {
	m, err := mapBusinessRowVersion(out.Lineage, table.Library, table.Table, row, businessFormat(ctx))
	if err != nil {
		return m, err
	}
	if table.Disposition == "quarantine" {
		m.Issue = "unknown_table"
	}
	if m.SourceID != "" && !identities[[2]string{m.Source, m.SourceID}] {
		m.Issue = "unmapped_source_identity"
	}
	if m.Issue != "" {
		m.Key = hashParts("quarantine", out.ImportID, table.Library, table.Table.Name, fmt.Sprint(row.Ordinal))
		result.Quarantined++
		out.IssueCounts[m.Issue]++
	} else {
		result.Mapped++
	}
	if out.radar != nil {
		if err := out.radar.add(m); err != nil {
			return m, err
		}
	}
	if out.Reconciliation.AmountStates == nil {
		out.Reconciliation.AmountStates = map[string]int64{}
		out.Reconciliation.TimeStates = map[string]int64{}
		out.Reconciliation.TimeComparisons = map[string]int64{}
		out.Reconciliation.UnitComparisons = map[string]int64{}
	}
	for _, f := range m.Fields {
		unit := "unknown"
		if f.Unit != nil {
			unit = *f.Unit
		}
		out.FieldChecks[m.Source+"/"+m.Dataset+"/"+f.Field+"/"+unit+"/"+f.Comparison]++
		out.Reconciliation.AmountStates[f.Comparison]++
		if f.UnitComparable {
			state := "not_comparable"
			if f.Unit != nil && f.LegacyUnit != nil {
				state = "match"
				if *f.Unit != *f.LegacyUnit {
					state = "mismatch"
				}
			}
			out.Reconciliation.UnitComparisons[m.Source+"/"+m.Dataset+"/"+f.Field+"/"+state]++
		}
		if f.UnitExpected && f.Value != nil && f.Unit == nil {
			out.Reconciliation.UnknownUnits++
		}
		switch f.Comparison {
		case "mismatch", "real_mismatch", "invalid_raw", "invalid_legacy":
			if len(out.Reconciliation.NumericDifferences) < differenceSampleLimit {
				out.Reconciliation.NumericDifferences = append(out.Reconciliation.NumericDifferences, DifferenceSample{
					Library: table.Library, Table: table.Table.Name, RowKey: m.Key, Revision: m.Revision, Field: f.Field, State: f.Comparison,
					RawValue: f.Value, LegacyValue: f.LegacyValue, Unit: f.Unit, LegacyStorage: f.LegacyStorage,
				})
			}
		}
	}
	times := map[string]*string{}
	for _, check := range m.Times {
		key := m.Source + "/" + table.Table.Name + "/" + check.Field
		out.TimeChecks[key+"/"+check.Quality]++
		out.Reconciliation.TimeStates[check.Quality]++
		times[check.Field] = check.Value
		if check.Value != nil {
			coverage := out.TimeCoverage[key]
			if coverage.Earliest == "" || compareTime(*check.Value, coverage.Earliest) < 0 {
				coverage.Earliest = *check.Value
			}
			if coverage.Latest == "" || compareTime(*check.Value, coverage.Latest) > 0 {
				coverage.Latest = *check.Value
			}
			out.TimeCoverage[key] = coverage
		}
	}
	pairs := [][2]string{{"orderTime", "order_time_ms"}, {"orderUpdateTime", "update_time_ms"}}
	pairs = append(pairs, extraTimePairs(table.Table.Name)...)
	for _, pair := range pairs {
		pair[0] = "raw_" + pair[0]
		a, exists := times[pair[0]]
		if !exists {
			continue
		}
		b := times[pair[1]]
		state := "not_comparable"
		if a != nil && b != nil {
			state = "match"
			if compareTime(*a, *b) != 0 {
				state = "mismatch"
			}
		}
		out.Reconciliation.TimeComparisons[m.Source+"/"+m.Dataset+"/"+strings.Join(pair[:], ":")+"/"+state]++
		if state == "mismatch" && len(out.Reconciliation.TimeDifferences) < differenceSampleLimit {
			out.Reconciliation.TimeDifferences = append(out.Reconciliation.TimeDifferences, DifferenceSample{
				Library: table.Library, Table: table.Table.Name, RowKey: m.Key, Revision: m.Revision,
				Field: strings.Join(pair[:], ":"), State: state, RawValue: a, LegacyValue: b,
			})
		}
	}
	return m, nil
}

func finishReconciliation(out *BusinessReport) error {
	for _, t := range out.Tables {
		out.Reconciliation.SourceRows += t.SourceRows
		out.Reconciliation.Mapped += t.Mapped
		out.Reconciliation.Quarantined += t.Quarantined
		if t.Disposition == "retain_old_only" {
			out.Reconciliation.RetainedOldOnly += t.SourceRows
		}
	}
	r := &out.Reconciliation
	r.Unaccounted = r.SourceRows - r.Mapped - r.Quarantined - r.RetainedOldOnly
	if r.Unaccounted != 0 {
		return fmt.Errorf("unaccounted source rows: %d", r.Unaccounted)
	}
	if out.radar != nil {
		out.RadarLinks = out.radar.finish()
		if out.RadarLinks.Verified != out.RadarLinks.ObservationRows {
			return fmt.Errorf("radar relationship verification failed: %+v", out.RadarLinks)
		}
	}
	return nil
}
