package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

type CompactReport struct {
	BusinessReport
	PreviousBytes, CompactBytes int64
	PreviousSHA256              string
	PreviousRevisions           int64
	PreviousRawEvidence         int64
	CorrectedRadarLinks         int64
}

// CompactBusiness converts a completed single-snapshot v1 repository into
// a distinct v2 repository. The original is inspected read-only and is never
// overwritten. Existing destination receipts support restart with rechecks.
// A separate source-based BusinessPair verification is still required.
func CompactBusiness(ctx context.Context, source, destination, lineage string) (CompactReport, error) {
	var result CompactReport
	if err := separatePaths(source, destination); err != nil {
		return result, err
	}
	if lineage == "" {
		return result, fmt.Errorf("explicit lineage required")
	}
	var dst *storage.DB
	defer func() {
		if dst != nil {
			dst.Close()
		}
	}()
	err := inspect(ctx, source, func(src *sql.DB, hash string, size int64) error {
		result.PreviousSHA256, result.PreviousBytes = hash, size
		progress(ctx, "compact: inspect existing business database", 0, 0)
		var version, app, schema int
		var ddl, storedLineage string
		if err := src.QueryRowContext(ctx, "PRAGMA application_id").Scan(&app); err != nil {
			return err
		}
		if err := src.QueryRowContext(ctx, "PRAGMA user_version").Scan(&schema); err != nil {
			return err
		}
		if err := src.QueryRowContext(ctx, "SELECT version,ddl_hash,lineage FROM m01_business_meta WHERE id=1").Scan(&version, &ddl, &storedLineage); err != nil {
			return err
		}
		if app != 0x47545632 || schema != 1 || version != 1 || ddl != archiveHash([]byte(businessDDL)) || lineage != storedLineage {
			return fmt.Errorf("expected original M01 v1 repository and matching lineage")
		}
		var imports, complete int
		var importID string
		var report ArchiveReport
		if err := src.QueryRowContext(ctx, "SELECT count(*) FROM m01_business_import").Scan(&imports); err != nil {
			return err
		}
		if imports != 1 {
			return fmt.Errorf("compact currently requires exactly one completed snapshot import")
		}
		if err := src.QueryRowContext(ctx, "SELECT id,main_hash,holdings_hash,complete FROM m01_business_import").Scan(&importID, &report.MainSHA256, &report.HoldingsSHA256, &complete); err != nil {
			return err
		}
		if complete != 1 || importID != hashParts(lineage, report.MainSHA256, report.HoldingsSHA256) {
			return fmt.Errorf("incomplete or inconsistent original import")
		}
		proofs, identities, err := compactProofs(ctx, src, importID)
		if err != nil {
			return err
		}
		tables, err := compactTables(ctx, src, importID)
		if err != nil {
			return err
		}
		if err := src.QueryRowContext(ctx, "SELECT count(*) FROM m01_legacy_revision").Scan(&result.PreviousRevisions); err != nil {
			return err
		}
		if err := src.QueryRowContext(ctx, "SELECT count(*) FROM m01_raw_evidence").Scan(&result.PreviousRawEvidence); err != nil {
			return err
		}
		var receiptCount int64
		if err := src.QueryRowContext(ctx, "SELECT count(*) FROM m01_import_row").Scan(&receiptCount); err != nil {
			return err
		}
		if receiptCount != result.PreviousRevisions {
			return fmt.Errorf("original has unreferenced or multiply referenced revisions; manual review required")
		}
		result.BusinessReport = emptyBusinessReport(lineage, importID, 2)
		result.VerificationMode = "existing_v1_conversion"
		old := emptyBusinessReport(lineage, importID, 1)
		for _, p := range proofs {
			result.ProofReasons[p.Source+"/"+p.Reason]++
			if p.State == "pending_review" {
				result.PendingProofs = append(result.PendingProofs, p)
			}
		}
		dst, err = openBusiness(ctx, destination, lineage, false)
		if err != nil {
			return err
		}
		v, err := businessVersion(ctx, dst)
		if err != nil {
			return err
		}
		if v != 2 {
			return fmt.Errorf("compact destination must be a new v2 repository")
		}
		if err := dst.Query(ctx, func(c *sql.Conn) error {
			var n int
			if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_business_import WHERE id<>?", importID).Scan(&n); err != nil {
				return err
			}
			if n != 0 {
				return fmt.Errorf("destination has a different import")
			}
			return nil
		}); err != nil {
			return err
		}
		if err := beginBusinessImport(ctx, dst, importID, report, false); err != nil {
			return err
		}
		if err := saveHistoricalProofs(ctx, dst, importID, proofs, false, result.ProofCounts); err != nil {
			return err
		}
		oldCtx := context.WithValue(ctx, businessFormatKey{}, 1)
		newCtx := context.WithValue(ctx, businessFormatKey{}, 2)
		for _, table := range tables {
			tr, corrected, err := compactTable(oldCtx, newCtx, src, dst, &old, &result.BusinessReport, table, identities)
			if err != nil {
				return fmt.Errorf("%s/%s: %w", table.Library, table.Table.Name, err)
			}
			result.Tables = append(result.Tables, tr)
			result.CorrectedRadarLinks += corrected
		}
		if err := finishReconciliation(&result.BusinessReport); err != nil {
			return err
		}
		if result.Reconciliation.Mapped+result.Reconciliation.Quarantined != receiptCount {
			return fmt.Errorf("original receipt accounting mismatch")
		}
		progress(ctx, "compact: destination totals and proof links", 0, 0)
		return dst.Query(ctx, func(c *sql.Conn) error {
			for query, target := range map[string]*int64{
				"SELECT count(*) FROM m01_source_identity": &result.TotalIdentities,
				"SELECT count(*) FROM m01_raw_evidence":    &result.TotalRawEvidence,
				"SELECT count(*) FROM m01_legacy_revision": &result.TotalRevisions,
			} {
				if err := c.QueryRowContext(ctx, query).Scan(target); err != nil {
					return err
				}
			}
			if result.TotalIdentities != int64(len(proofs)) || result.TotalRawEvidence != result.PreviousRawEvidence || result.TotalRevisions != result.PreviousRevisions {
				return fmt.Errorf("compact changed identity, raw evidence or revision count")
			}
			var n int
			if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_import_table WHERE import_id=?", importID).Scan(&n); err != nil {
				return err
			}
			if n != len(tables) {
				return fmt.Errorf("compact table count mismatch")
			}
			return checkProofLinks(ctx, c, importID, proofs)
		})
	})
	if err != nil {
		return result, err
	}
	progress(ctx, "compact: destination integrity and foreign keys", 0, 0)
	if err := dst.Check(ctx); err != nil {
		return result, err
	}
	result.TargetIntegrityChecked = true
	if err := dst.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "UPDATE m01_business_import SET complete=1 WHERE id=?", result.ImportID)
		return err
	}); err != nil {
		return result, err
	}
	if err := dst.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT count(*) FROM m01_historical_eligibility").Scan(&result.TotalHistoricalEligible)
	}); err != nil {
		return result, err
	}
	if err := dst.Close(); err != nil {
		return result, err
	}
	dst = nil
	stat, err := os.Stat(destination)
	if err != nil {
		return result, err
	}
	result.CompactBytes = stat.Size()
	result.Complete = true
	progress(ctx, "compact: complete; independent source verification required", 0, 0)
	return result, nil
}

func emptyBusinessReport(lineage, importID string, version int) BusinessReport {
	out := BusinessReport{
		Lineage: lineage, ImportID: importID, FormatVersion: version,
		ProofCounts: map[string]int64{}, ProofReasons: map[string]int64{}, IssueCounts: map[string]int64{},
		FieldChecks: map[string]int64{}, TimeChecks: map[string]int64{}, TimeCoverage: map[string]TimeRange{},
	}
	if version >= 2 {
		out.radar = newRadarTracker()
	}
	return out
}

func compactProofs(ctx context.Context, src *sql.DB, importID string) ([]HistoricalProof, map[[2]string]bool, error) {
	rows, err := src.QueryContext(ctx, `SELECT p.source,p.source_id,p.state,p.proof,s.stable_id
FROM m01_historical_proof p JOIN m01_source_identity s ON s.source=p.source AND s.source_id=p.source_id
WHERE p.import_id=? ORDER BY p.source,p.source_id`, importID)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	var proofs []HistoricalProof
	ids := map[[2]string]bool{}
	for rows.Next() {
		var source, id, state, stable string
		var raw []byte
		if err := rows.Scan(&source, &id, &state, &raw, &stable); err != nil {
			return nil, nil, err
		}
		var p HistoricalProof
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, nil, err
		}
		keyJSON, err := json.Marshal(struct{ Source, ID string }{source, id})
		if err != nil {
			return nil, nil, err
		}
		if p.Source != source || p.SourceID != id || p.State != state || stable != archiveHash(keyJSON) {
			return nil, nil, fmt.Errorf("original proof or identity mismatch")
		}
		if err := validateProof(p); err != nil {
			return nil, nil, err
		}
		proofs = append(proofs, p)
		ids[[2]string{source, id}] = true
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	rows.Close()
	var n int
	if err := src.QueryRowContext(ctx, "SELECT count(*) FROM m01_source_identity").Scan(&n); err != nil {
		return nil, nil, err
	}
	if n != len(proofs) {
		return nil, nil, fmt.Errorf("original identity inventory incomplete")
	}
	return proofs, ids, nil
}

func compactTables(ctx context.Context, src *sql.DB, importID string) ([]ArchiveTable, error) {
	rows, err := src.QueryContext(ctx, "SELECT library,name,manifest FROM m01_import_table WHERE import_id=? ORDER BY library,name", importID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []ArchiveTable
	for rows.Next() {
		var t ArchiveTable
		var name string
		var manifest []byte
		if err := rows.Scan(&t.Library, &name, &manifest); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(manifest, &t.Table); err != nil {
			return nil, err
		}
		if t.Table.Name != name || t.Table.Class != Classify(name) || t.Table.Rows < 0 || t.Library != "main" && t.Library != "holdings" {
			return nil, fmt.Errorf("invalid original manifest")
		}
		t.Disposition = archiveDisposition(t.Table.Class)
		tables = append(tables, t)
	}
	return tables, rows.Err()
}

func compactTable(oldCtx, ctx context.Context, src *sql.DB, dst *storage.DB, old, out *BusinessReport, t ArchiveTable, ids map[[2]string]bool) (BusinessTableReport, int64, error) {
	result := BusinessTableReport{Library: t.Library, Name: t.Table.Name, SourceRows: t.Table.Rows, Disposition: t.Disposition}
	stage := "compact: " + t.Library + "/" + t.Table.Name
	total := t.Table.Rows
	if t.Disposition == "retain_old_only" {
		total = 0
	}
	progress(ctx, stage, 0, total)
	manifest, err := json.Marshal(t.Table)
	if err != nil {
		return result, 0, err
	}
	if err := dst.Write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_import_table VALUES(?,?,?,?) ON CONFLICT(import_id,library,name) DO NOTHING", out.ImportID, t.Library, t.Table.Name, manifest); err != nil {
			return err
		}
		var actual []byte
		if err := tx.QueryRowContext(ctx, "SELECT manifest FROM m01_import_table WHERE import_id=? AND library=? AND name=?", out.ImportID, t.Library, t.Table.Name).Scan(&actual); err != nil {
			return err
		}
		if string(actual) != string(manifest) {
			return fmt.Errorf("compact manifest mismatch")
		}
		return nil
	}); err != nil {
		return result, 0, err
	}
	var count int64
	if err := src.QueryRowContext(ctx, "SELECT count(*) FROM m01_import_row WHERE import_id=? AND library=? AND table_name=?", old.ImportID, t.Library, t.Table.Name).Scan(&count); err != nil {
		return result, 0, err
	}
	if count != total {
		return result, 0, fmt.Errorf("original table receipt count mismatch")
	}
	prefix, err := committedPrefix(ctx, dst, out.ImportID, t.Library, t.Table.Name, total)
	if err != nil {
		return result, 0, err
	}
	var previous, corrected int64
	var oldTable BusinessTableReport
	for previous < total {
		page, err := compactReadPage(ctx, src, old.ImportID, t, previous)
		if err != nil {
			return result, corrected, err
		}
		if len(page) == 0 {
			return result, corrected, fmt.Errorf("missing original page")
		}
		expected := make([]businessReadback, 0, len(page))
		mapped := make([]businessReadback, 0, len(page))
		for _, row := range page {
			if row.Ordinal != previous+1 {
				return result, corrected, fmt.Errorf("original receipt gap")
			}
			previous = row.Ordinal
			before, err := classifyBusinessRow(oldCtx, old, t, row, ids, &oldTable)
			if err != nil {
				return result, corrected, err
			}
			after, err := classifyBusinessRow(ctx, out, t, row, ids, &result)
			if err != nil {
				return result, corrected, err
			}
			if t.Table.Name == "radar_observations" && before.Issue == "missing_original_payload" && after.Issue == "" {
				corrected++
			}
			v, err := prepareBusinessReadback(row, before)
			if err != nil {
				return result, corrected, err
			}
			expected = append(expected, v)
			v, err = prepareBusinessReadback(row, after)
			if err != nil {
				return result, corrected, err
			}
			mapped = append(mapped, v)
		}
		if err := verifyBusinessPage(oldCtx, src, old.ImportID, t.Library, t.Table.Name, expected); err != nil {
			return result, corrected, err
		}
		if err := businessPage(ctx, dst, previous <= prefix, func(q archiveQuery, tx *sql.Tx) error {
			if tx != nil {
				for _, v := range mapped {
					if err := writeBusinessRow(ctx, tx, out.ImportID, t.Library, t.Table.Name, v); err != nil {
						return err
					}
				}
			}
			return verifyBusinessPage(ctx, q, out.ImportID, t.Library, t.Table.Name, mapped)
		}); err != nil {
			return result, corrected, err
		}
		progress(ctx, stage, previous, total)
	}
	if n, err := committedPrefix(ctx, dst, out.ImportID, t.Library, t.Table.Name, total); err != nil || n != total {
		return result, corrected, fmt.Errorf("destination receipt count mismatch: %d/%d: %v", n, total, err)
	}
	return result, corrected, nil
}

func compactReadPage(ctx context.Context, src *sql.DB, importID string, t ArchiveTable, after int64) ([]archiveRow, error) {
	rows, err := src.QueryContext(ctx, `SELECT i.ordinal,i.revision,v.payload
FROM m01_import_row i CROSS JOIN m01_legacy_revision v
WHERE i.import_id=? AND i.library=? AND i.table_name=? AND i.ordinal>?
 AND v.row_key=i.row_key AND v.revision=i.revision ORDER BY i.ordinal LIMIT ?`, importID, t.Library, t.Table.Name, after, archivePageRows)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var page []archiveRow
	size := 0
	for rows.Next() {
		var row archiveRow
		if err := rows.Scan(&row.Ordinal, &row.Digest, &row.Payload); err != nil {
			return nil, err
		}
		if len(row.Payload) > archivePageBytes {
			return nil, fmt.Errorf("original row exceeds page limit")
		}
		if size+len(row.Payload) > archivePageBytes {
			break
		}
		page = append(page, row)
		size += len(row.Payload)
	}
	return page, rows.Err()
}
