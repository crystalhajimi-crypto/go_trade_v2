package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

type businessReadback struct {
	row                 archiveRow
	mapped              businessRow
	evidenceID, rawHash string
	fields, times       []byte
}

func prepareBusinessReadback(row archiveRow, m businessRow) (businessReadback, error) {
	v := businessReadback{row: row, mapped: m}
	if m.Issue == "" && m.RawKind == "raw_json" && m.Source != "" && m.SourceID != "" && len(m.Raw) != 0 {
		v.rawHash = archiveHash(m.Raw)
		v.evidenceID = hashParts(m.Source, m.SourceID, m.Dataset, m.RecordKey, v.rawHash)
	}
	var err error
	v.fields, err = json.Marshal(m.Fields)
	if err != nil {
		return v, err
	}
	v.times, err = json.Marshal(m.Times)
	return v, err
}

func writeBusinessRow(ctx context.Context, tx *sql.Tx, importID, library, table string, v businessReadback) error {
	m := v.mapped
	payload, fields, times, raw := v.row.Payload, v.fields, v.times, m.Raw
	if businessFormat(ctx) >= 2 {
		var err error
		payload, err = packRevision(payload, raw, v.evidenceID != "")
		if err != nil {
			return err
		}
		fields, times, raw = packBlob(fields), packBlob(times), packBlob(raw)
	}
	if v.evidenceID != "" {
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_raw_evidence VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING", v.evidenceID, m.Source, m.SourceID, m.Dataset, m.RecordKey, v.rawHash, raw); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO m01_legacy_revision
(row_key,revision,library,table_name,source,source_id,dataset,record_key,observed_at,available_at,raw_kind,evidence_id,payload,field_checks,time_checks,issue)
VALUES(?,?,?,?,?,?,?,?,?,NULL,?,?,?,?,?,?) ON CONFLICT(row_key,revision) DO NOTHING`, m.Key, m.Revision, library, table, nullable(m.Source), nullable(m.SourceID), m.Dataset, m.RecordKey, m.ObservedAt, m.RawKind, nullable(v.evidenceID), payload, fields, times, m.Issue)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO m01_import_row VALUES(?,?,?,?,?,?) ON CONFLICT(import_id,library,table_name,ordinal) DO NOTHING", importID, library, table, v.row.Ordinal, m.Key, m.Revision)
	return err
}

// One bounded readback query replaces up to three SQL lookups per row.
// All former byte-level comparisons remain mandatory, including on resume.
const businessReadbackSQL = `
SELECT i.ordinal,i.row_key,i.revision,
 v.library,v.table_name,v.source,v.source_id,v.dataset,v.record_key,
 v.observed_at,v.available_at,v.raw_kind,v.evidence_id,v.payload,v.field_checks,v.time_checks,v.issue,
 e.id,e.source,e.source_id,e.dataset,e.record_key,e.raw_hash,e.payload
FROM m01_import_row i
CROSS JOIN m01_legacy_revision v
LEFT JOIN m01_raw_evidence e ON e.id=v.evidence_id
WHERE i.import_id=? AND i.library=? AND i.table_name=? AND i.ordinal BETWEEN ? AND ?
 AND v.row_key=i.row_key AND v.revision=i.revision
ORDER BY i.ordinal`

func verifyBusinessPage(ctx context.Context, q archiveQuery, importID, library, table string, page []businessReadback) error {
	rows, err := q.QueryContext(ctx, businessReadbackSQL, importID, library, table, page[0].row.Ordinal, page[len(page)-1].row.Ordinal)
	if err != nil {
		return err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var ordinal int64
		var key, revision, actualLib, actualTable, dataset, recordKey, kind, issue string
		var source, sourceID, observed, available, evidence sql.NullString
		var rawID, rawSource, rawSourceID, rawDataset, rawKey, rawHash sql.NullString
		var payload, fields, times, raw []byte
		if err := rows.Scan(&ordinal, &key, &revision,
			&actualLib, &actualTable, &source, &sourceID, &dataset, &recordKey,
			&observed, &available, &kind, &evidence, &payload, &fields, &times, &issue,
			&rawID, &rawSource, &rawSourceID, &rawDataset, &rawKey, &rawHash, &raw); err != nil {
			return err
		}
		if n >= len(page) {
			return fmt.Errorf("extra business readback row")
		}
		v := page[n]
		m := v.mapped
		if businessFormat(ctx) >= 2 {
			raw, err = unpackBlob(raw)
			if err != nil {
				return err
			}
			payload, err = unpackRevision(payload, raw)
			if err != nil {
				return err
			}
			fields, err = unpackBlob(fields)
			if err != nil {
				return err
			}
			times, err = unpackBlob(times)
			if err != nil {
				return err
			}
		}
		if ordinal != v.row.Ordinal || key != m.Key || revision != m.Revision {
			return fmt.Errorf("import locator conflict at ordinal %d", ordinal)
		}
		if actualLib != library || actualTable != table || !matchNullable(source, m.Source) ||
			!matchNullable(sourceID, m.SourceID) || dataset != m.Dataset || recordKey != m.RecordKey ||
			observed.Valid != (m.ObservedAt != nil) || m.ObservedAt != nil && observed.String != *m.ObservedAt ||
			available.Valid || kind != m.RawKind || !matchNullable(evidence, v.evidenceID) ||
			string(payload) != string(v.row.Payload) || string(fields) != string(v.fields) || string(times) != string(v.times) || issue != m.Issue {
			return fmt.Errorf("business revision conflict at ordinal %d", ordinal)
		}
		if !matchNullable(rawID, v.evidenceID) {
			return fmt.Errorf("raw evidence link conflict at ordinal %d", ordinal)
		}
		if v.evidenceID != "" && (!rawSource.Valid || rawSource.String != m.Source || !rawSourceID.Valid || rawSourceID.String != m.SourceID ||
			!rawDataset.Valid || rawDataset.String != m.Dataset || !rawKey.Valid || rawKey.String != m.RecordKey ||
			!rawHash.Valid || rawHash.String != v.rawHash || string(raw) != string(m.Raw)) {
			return fmt.Errorf("raw evidence conflict at ordinal %d", ordinal)
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if n != len(page) {
		return fmt.Errorf("business readback page row count mismatch")
	}
	return nil
}

func matchNullable(v sql.NullString, expected string) bool {
	return v.Valid == (expected != "") && v.String == expected
}
