package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

// Versioned M01 offline repository. The public SQLite migration registry is
// intentionally unchanged; runtime registration is a separate coordinated step.
const businessDDL = `
CREATE TABLE m01_business_meta (
 id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL,
 ddl_hash TEXT NOT NULL, lineage TEXT NOT NULL
);
CREATE TABLE m01_business_import (
 id TEXT PRIMARY KEY, main_hash TEXT NOT NULL, holdings_hash TEXT NOT NULL,
 complete INTEGER NOT NULL CHECK(complete IN (0,1))
);
CREATE TABLE m01_source_identity (
 source TEXT NOT NULL, source_id TEXT NOT NULL, stable_id TEXT NOT NULL UNIQUE,
 PRIMARY KEY(source,source_id)
);
CREATE TABLE m01_raw_evidence (
 id TEXT PRIMARY KEY, source TEXT NOT NULL, source_id TEXT NOT NULL,
 dataset TEXT NOT NULL, record_key TEXT NOT NULL, raw_hash TEXT NOT NULL,
 payload BLOB NOT NULL,
 UNIQUE(source,source_id,dataset,record_key,raw_hash),
 FOREIGN KEY(source,source_id) REFERENCES m01_source_identity(source,source_id)
);
CREATE TABLE m01_legacy_revision (
 row_key TEXT NOT NULL, revision TEXT NOT NULL, library TEXT NOT NULL,
 table_name TEXT NOT NULL, source TEXT, source_id TEXT, dataset TEXT NOT NULL,
 record_key TEXT NOT NULL, observed_at TEXT, available_at TEXT,
 raw_kind TEXT NOT NULL, evidence_id TEXT REFERENCES m01_raw_evidence(id),
 payload BLOB NOT NULL, field_checks BLOB NOT NULL, time_checks BLOB NOT NULL, issue TEXT NOT NULL,
 PRIMARY KEY(row_key,revision),
 CHECK(available_at IS NULL)
);
CREATE INDEX m01_revision_source ON m01_legacy_revision(source,source_id,dataset,observed_at);
CREATE INDEX m01_revision_evidence ON m01_legacy_revision(evidence_id);
CREATE INDEX m01_raw_source_hash ON m01_raw_evidence(source,source_id,raw_hash);
CREATE TABLE m01_import_table (
 import_id TEXT NOT NULL REFERENCES m01_business_import(id),
 library TEXT NOT NULL, name TEXT NOT NULL, manifest BLOB NOT NULL,
 PRIMARY KEY(import_id,library,name)
);
CREATE TABLE m01_import_row (
 import_id TEXT NOT NULL, library TEXT NOT NULL, table_name TEXT NOT NULL,
 ordinal INTEGER NOT NULL, row_key TEXT NOT NULL, revision TEXT NOT NULL,
 PRIMARY KEY(import_id,library,table_name,ordinal),
 FOREIGN KEY(import_id,library,table_name) REFERENCES m01_import_table(import_id,library,name),
 FOREIGN KEY(row_key,revision) REFERENCES m01_legacy_revision(row_key,revision)
);
CREATE INDEX m01_import_revision ON m01_import_row(row_key,revision,import_id);
CREATE TABLE m01_historical_proof (
 import_id TEXT NOT NULL REFERENCES m01_business_import(id),
 source TEXT NOT NULL, source_id TEXT NOT NULL, state TEXT NOT NULL,
 proof BLOB NOT NULL,
 PRIMARY KEY(import_id,source,source_id),
 FOREIGN KEY(source,source_id) REFERENCES m01_source_identity(source,source_id)
);
CREATE VIEW m01_historical_eligibility AS
 SELECT DISTINCT p.source,p.source_id FROM m01_historical_proof p
 JOIN m01_business_import i ON i.id=p.import_id
 WHERE i.complete=1 AND p.state='historical_verified';
`

type BusinessTableReport struct {
	Library     string
	Name        string
	Disposition string
	SourceRows  int64
	Mapped      int64
	Quarantined int64
}

type TimeRange struct {
	Earliest string
	Latest   string
}

type BusinessReport struct {
	ImportID                string
	Lineage                 string
	Tables                  []BusinessTableReport
	ProofCounts             map[string]int64
	ProofReasons            map[string]int64
	PendingProofs           []HistoricalProof
	FieldChecks             map[string]int64
	TimeChecks              map[string]int64
	TimeCoverage            map[string]TimeRange
	IssueCounts             map[string]int64
	TotalRevisions          int64
	TotalRawEvidence        int64
	TotalIdentities         int64
	TotalHistoricalEligible int64
	Complete                bool
}

func separatePaths(paths ...string) error {
	for i, p := range paths {
		a, err := os.Stat(p)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		for _, other := range paths[:i] {
			b, err := os.Stat(other)
			if err == nil && os.SameFile(a, b) {
				return fmt.Errorf("source, staging and business paths must be distinct")
			}
			if err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// BusinessPair verifies the original two snapshots against the completed
// archive before importing. The explicit lineage identifies successive copies
// of the SAME legacy database, not independent installations with reused IDs.
func BusinessPair(ctx context.Context, mainPath, holdingsPath, stagePath, destination, lineage string, verifyOnly bool) (BusinessReport, error) {
	var out BusinessReport
	if strings.TrimSpace(lineage) != lineage || lineage == "" || len(lineage) > 128 || strings.ContainsAny(lineage, "\r\n\t") {
		return out, fmt.Errorf("invalid explicit legacy lineage")
	}
	if err := separatePaths(mainPath, holdingsPath, stagePath, destination); err != nil {
		return out, err
	}
	report, err := ArchivePair(ctx, mainPath, holdingsPath, stagePath, true)
	if err != nil {
		return out, err
	}
	mapping, err := MappingPlan(ctx, mainPath)
	if err != nil {
		return out, err
	}
	if mapping.DatabaseSHA256 != report.MainSHA256 {
		return out, fmt.Errorf("source changed")
	}
	var proofs []HistoricalProof
	err = inspect(ctx, mainPath, func(db *sql.DB, hash string, _ int64) error {
		if hash != report.MainSHA256 {
			return fmt.Errorf("source changed before proof review")
		}
		var e error
		proofs, e = historicalProofs(ctx, db, mapping)
		return e
	})
	if err != nil {
		return out, err
	}
	out = BusinessReport{
		ImportID: hashParts(lineage, report.MainSHA256, report.HoldingsSHA256), Lineage: lineage,
		ProofCounts: map[string]int64{}, ProofReasons: map[string]int64{}, FieldChecks: map[string]int64{}, IssueCounts: map[string]int64{},
		TimeChecks: map[string]int64{}, TimeCoverage: map[string]TimeRange{},
	}
	for _, proof := range proofs {
		out.ProofReasons[proof.Source+"/"+proof.Reason]++
		if proof.State == "pending_review" {
			out.PendingProofs = append(out.PendingProofs, proof)
		}
	}
	dst, err := openBusiness(ctx, destination, lineage, verifyOnly)
	if err != nil {
		return out, err
	}
	defer dst.Close()
	if err := beginBusinessImport(ctx, dst, out.ImportID, report, verifyOnly); err != nil {
		return out, err
	}
	if err := saveHistoricalProofs(ctx, dst, out.ImportID, proofs, verifyOnly, out.ProofCounts); err != nil {
		return out, err
	}
	identities := map[[2]string]bool{}
	for _, c := range mapping.Candidates {
		identities[[2]string{c.Source, c.SourceID}] = true
	}
	for _, item := range []struct{ name, path, hash string }{
		{"main", mainPath, report.MainSHA256}, {"holdings", holdingsPath, report.HoldingsSHA256},
	} {
		err := inspect(ctx, item.path, func(src *sql.DB, hash string, _ int64) error {
			if hash != item.hash {
				return fmt.Errorf("source changed before import")
			}
			for _, t := range report.Tables {
				if t.Library != item.name {
					continue
				}
				result, err := businessTable(ctx, src, dst, &out, t, identities, verifyOnly)
				if err != nil {
					return fmt.Errorf("%s/%s: %w", item.name, t.Table.Name, err)
				}
				out.Tables = append(out.Tables, result)
			}
			return nil
		})
		if err != nil {
			return out, err
		}
	}
	if err := dst.Check(ctx); err != nil {
		return out, err
	}
	err = dst.Query(ctx, func(c *sql.Conn) error {
		var n int
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_import_table WHERE import_id=?", out.ImportID).Scan(&n); err != nil {
			return err
		}
		if n != len(out.Tables) {
			return fmt.Errorf("manifest count mismatch")
		}
		for _, proof := range proofs {
			if proof.State != "historical_verified" {
				continue
			}
			var matches int
			if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_import_row i JOIN m01_legacy_revision v ON v.row_key=i.row_key AND v.revision=i.revision JOIN m01_raw_evidence e ON e.id=v.evidence_id WHERE i.import_id=? AND e.source=? AND e.source_id=? AND e.raw_hash=?", out.ImportID, proof.Source, proof.SourceID, proof.RawSHA256).Scan(&matches); err != nil {
				return err
			}
			if matches == 0 {
				return fmt.Errorf("historical proof has no imported raw evidence")
			}
		}
		for query, target := range map[string]*int64{
			"SELECT count(*) FROM m01_source_identity": &out.TotalIdentities,
			"SELECT count(*) FROM m01_raw_evidence":    &out.TotalRawEvidence,
			"SELECT count(*) FROM m01_legacy_revision": &out.TotalRevisions,
		} {
			if err := c.QueryRowContext(ctx, query).Scan(target); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	if !verifyOnly {
		err = dst.Write(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, "UPDATE m01_business_import SET complete=1 WHERE id=?", out.ImportID)
			return err
		})
		if err != nil {
			return out, err
		}
	}
	err = dst.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT count(*) FROM m01_historical_eligibility").Scan(&out.TotalHistoricalEligible)
	})
	if err != nil {
		return out, err
	}
	out.Complete = true
	return out, nil
}

func openBusiness(ctx context.Context, path, lineage string, verifyOnly bool) (*storage.DB, error) {
	_, statErr := os.Lstat(path)
	fresh := os.IsNotExist(statErr)
	if statErr != nil && !fresh {
		return nil, statErr
	}
	var db *storage.DB
	var err error
	if fresh && !verifyOnly {
		db, err = storage.Create(ctx, path)
	} else {
		db, err = storage.Open(ctx, path)
	}
	if err != nil {
		return nil, err
	}
	if fresh {
		err = db.Write(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, businessDDL); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, "INSERT INTO m01_business_meta VALUES(1,1,?,?)", archiveHash([]byte(businessDDL)), lineage)
			return err
		})
	} else {
		err = db.Query(ctx, func(c *sql.Conn) error {
			var version int
			var ddl, storedLineage string
			if err := c.QueryRowContext(ctx, "SELECT version,ddl_hash,lineage FROM m01_business_meta WHERE id=1").Scan(&version, &ddl, &storedLineage); err != nil {
				return err
			}
			if version != 1 || ddl != archiveHash([]byte(businessDDL)) || storedLineage != lineage {
				return fmt.Errorf("business schema or lineage mismatch")
			}
			return nil
		})
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func beginBusinessImport(ctx context.Context, db *storage.DB, id string, report ArchiveReport, verifyOnly bool) error {
	check := func(q archiveQuery) error {
		var main, holdings string
		var complete int
		if err := q.QueryRowContext(ctx, "SELECT main_hash,holdings_hash,complete FROM m01_business_import WHERE id=?", id).Scan(&main, &holdings, &complete); err != nil {
			return err
		}
		if main != report.MainSHA256 || holdings != report.HoldingsSHA256 || verifyOnly && complete != 1 {
			return fmt.Errorf("import identity or completion mismatch")
		}
		return nil
	}
	if verifyOnly {
		return db.Query(ctx, func(c *sql.Conn) error { return check(c) })
	}
	return db.Write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_business_import VALUES(?,?,?,0) ON CONFLICT(id) DO NOTHING", id, report.MainSHA256, report.HoldingsSHA256); err != nil {
			return err
		}
		if err := check(tx); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "UPDATE m01_business_import SET complete=0 WHERE id=?", id)
		return err
	})
}

func saveHistoricalProofs(ctx context.Context, db *storage.DB, id string, proofs []HistoricalProof, verifyOnly bool, counts map[string]int64) error {
	for start := 0; start < len(proofs); start += archivePageRows {
		end := min(start+archivePageRows, len(proofs))
		page := proofs[start:end]
		err := businessPage(ctx, db, verifyOnly, func(q archiveQuery, tx *sql.Tx) error {
			for _, p := range page {
				if err := validateProof(p); err != nil {
					return err
				}
				keyJSON, err := json.Marshal(struct{ Source, ID string }{p.Source, p.SourceID})
				if err != nil {
					return err
				}
				stableID := archiveHash(keyJSON)
				proof, err := json.Marshal(p)
				if err != nil {
					return err
				}
				if tx != nil {
					if _, err := tx.ExecContext(ctx, "INSERT INTO m01_source_identity VALUES(?,?,?) ON CONFLICT(source,source_id) DO NOTHING", p.Source, p.SourceID, stableID); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, "INSERT INTO m01_historical_proof VALUES(?,?,?,?,?) ON CONFLICT(import_id,source,source_id) DO NOTHING", id, p.Source, p.SourceID, p.State, proof); err != nil {
						return err
					}
				}
				var actualID, state string
				var actual []byte
				if err := q.QueryRowContext(ctx, "SELECT stable_id FROM m01_source_identity WHERE source=? AND source_id=?", p.Source, p.SourceID).Scan(&actualID); err != nil {
					return err
				}
				if err := q.QueryRowContext(ctx, "SELECT state,proof FROM m01_historical_proof WHERE import_id=? AND source=? AND source_id=?", id, p.Source, p.SourceID).Scan(&state, &actual); err != nil {
					return err
				}
				if actualID != stableID || state != p.State || string(actual) != string(proof) {
					return fmt.Errorf("identity or proof conflict")
				}
				counts[p.State]++
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return db.Query(ctx, func(c *sql.Conn) error {
		var n int
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_historical_proof WHERE import_id=?", id).Scan(&n); err != nil {
			return err
		}
		if n != len(proofs) {
			return fmt.Errorf("proof count mismatch")
		}
		return nil
	})
}

func businessPage(ctx context.Context, db *storage.DB, verifyOnly bool, fn func(archiveQuery, *sql.Tx) error) error {
	if verifyOnly {
		return db.Query(ctx, func(c *sql.Conn) error { return fn(c, nil) })
	}
	return db.Write(ctx, func(tx *sql.Tx) error { return fn(tx, tx) })
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func businessTable(ctx context.Context, src *sql.DB, dst *storage.DB, out *BusinessReport, table ArchiveTable, identities map[[2]string]bool, verifyOnly bool) (BusinessTableReport, error) {
	result := BusinessTableReport{Library: table.Library, Name: table.Table.Name, Disposition: table.Disposition, SourceRows: table.Table.Rows}
	manifest, err := json.Marshal(table.Table)
	if err != nil {
		return result, err
	}
	err = businessPage(ctx, dst, verifyOnly, func(q archiveQuery, tx *sql.Tx) error {
		if tx != nil {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_import_table VALUES(?,?,?,?) ON CONFLICT(import_id,library,name) DO NOTHING", out.ImportID, table.Library, table.Table.Name, manifest); err != nil {
				return err
			}
		}
		var actual []byte
		if err := q.QueryRowContext(ctx, "SELECT manifest FROM m01_import_table WHERE import_id=? AND library=? AND name=?", out.ImportID, table.Library, table.Table.Name).Scan(&actual); err != nil {
			return err
		}
		if string(actual) != string(manifest) {
			return fmt.Errorf("business manifest mismatch")
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	if table.Disposition != "retain_old_only" {
		err = scanArchiveRows(ctx, src, table.Table, func(page []archiveRow) error {
			return businessPage(ctx, dst, verifyOnly, func(q archiveQuery, tx *sql.Tx) error {
				for _, row := range page {
					m, err := mapBusinessRow(out.Lineage, table.Library, table.Table, row)
					if err != nil {
						return err
					}
					if table.Disposition == "quarantine" {
						m.Issue = "unknown_table"
					}
					if m.SourceID != "" && !identities[[2]string{m.Source, m.SourceID}] {
						m.Issue = "unmapped_source_identity"
					}
					if m.Issue != "" {
						// No speculative cross-snapshot identity for unresolved rows.
						m.Key = hashParts("quarantine", out.ImportID, table.Library, table.Table.Name, fmt.Sprint(row.Ordinal))
						result.Quarantined++
						out.IssueCounts[m.Issue]++
					} else {
						result.Mapped++
					}
					for _, f := range m.Fields {
						unit := "unknown"
						if f.Unit != nil {
							unit = *f.Unit
						}
						out.FieldChecks[m.Source+"/"+m.Dataset+"/"+f.Field+"/"+unit+"/"+f.Comparison]++
					}
					for _, check := range m.Times {
						key := m.Source + "/" + table.Table.Name + "/" + check.Field
						out.TimeChecks[key+"/"+check.Quality]++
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
					if err := storeBusinessRow(ctx, q, tx, out.ImportID, table.Library, table.Table.Name, row, m); err != nil {
						return err
					}
				}
				return nil
			})
		})
		if err != nil {
			return result, err
		}
		if result.Mapped+result.Quarantined != result.SourceRows {
			return result, fmt.Errorf("source accounting mismatch")
		}
	}
	err = dst.Query(ctx, func(c *sql.Conn) error {
		var n int64
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_import_row WHERE import_id=? AND library=? AND table_name=?", out.ImportID, table.Library, table.Table.Name).Scan(&n); err != nil {
			return err
		}
		if n != result.Mapped+result.Quarantined {
			return fmt.Errorf("business row count mismatch")
		}
		return nil
	})
	return result, err
}

func storeBusinessRow(ctx context.Context, q archiveQuery, tx *sql.Tx, importID, library, table string, row archiveRow, m businessRow) error {
	var evidenceID string
	if m.Issue == "" && m.RawKind == "raw_json" && m.Source != "" && m.SourceID != "" && len(m.Raw) != 0 {
		rawHash := archiveHash(m.Raw)
		evidenceID = hashParts(m.Source, m.SourceID, m.Dataset, m.RecordKey, rawHash)
		if tx != nil {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_raw_evidence VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING", evidenceID, m.Source, m.SourceID, m.Dataset, m.RecordKey, rawHash, m.Raw); err != nil {
				return err
			}
		}
		var source, id, dataset, key, hash string
		var payload []byte
		if err := q.QueryRowContext(ctx, "SELECT source,source_id,dataset,record_key,raw_hash,payload FROM m01_raw_evidence WHERE id=?", evidenceID).Scan(&source, &id, &dataset, &key, &hash, &payload); err != nil {
			return err
		}
		if source != m.Source || id != m.SourceID || dataset != m.Dataset || key != m.RecordKey || hash != rawHash || string(payload) != string(m.Raw) {
			return fmt.Errorf("raw evidence conflict")
		}
	}
	fields, err := json.Marshal(m.Fields)
	if err != nil {
		return err
	}
	times, err := json.Marshal(m.Times)
	if err != nil {
		return err
	}
	if tx != nil {
		_, err := tx.ExecContext(ctx, `INSERT INTO m01_legacy_revision
(row_key,revision,library,table_name,source,source_id,dataset,record_key,observed_at,available_at,raw_kind,evidence_id,payload,field_checks,time_checks,issue)
VALUES(?,?,?,?,?,?,?,?,?,NULL,?,?,?,?,?,?) ON CONFLICT(row_key,revision) DO NOTHING`, m.Key, m.Revision, library, table, nullable(m.Source), nullable(m.SourceID), m.Dataset, m.RecordKey, m.ObservedAt, m.RawKind, nullable(evidenceID), row.Payload, fields, times, m.Issue)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO m01_import_row VALUES(?,?,?,?,?,?) ON CONFLICT(import_id,library,table_name,ordinal) DO NOTHING", importID, library, table, row.Ordinal, m.Key, m.Revision); err != nil {
			return err
		}
	}
	var payload, actualFields, actualTimes []byte
	var actualLib, actualTable, dataset, recordKey, kind, issue string
	var source, sourceID, observed, available, evidence sql.NullString
	err = q.QueryRowContext(ctx, `SELECT library,table_name,source,source_id,dataset,record_key,observed_at,available_at,raw_kind,evidence_id,payload,field_checks,time_checks,issue
FROM m01_legacy_revision WHERE row_key=? AND revision=?`, m.Key, m.Revision).Scan(&actualLib, &actualTable, &source, &sourceID, &dataset, &recordKey, &observed, &available, &kind, &evidence, &payload, &actualFields, &actualTimes, &issue)
	if err != nil {
		return err
	}
	if actualLib != library || actualTable != table || source.String != m.Source || source.Valid != (m.Source != "") ||
		sourceID.String != m.SourceID || sourceID.Valid != (m.SourceID != "") || dataset != m.Dataset || recordKey != m.RecordKey ||
		observed.Valid != (m.ObservedAt != nil) || m.ObservedAt != nil && observed.String != *m.ObservedAt ||
		available.Valid || kind != m.RawKind || evidence.String != evidenceID || evidence.Valid != (evidenceID != "") ||
		string(payload) != string(row.Payload) || string(actualFields) != string(fields) || string(actualTimes) != string(times) || issue != m.Issue {
		return fmt.Errorf("business revision conflict")
	}
	var key, revision string
	if err := q.QueryRowContext(ctx, "SELECT row_key,revision FROM m01_import_row WHERE import_id=? AND library=? AND table_name=? AND ordinal=?", importID, library, table, row.Ordinal).Scan(&key, &revision); err != nil {
		return err
	}
	if key != m.Key || revision != m.Revision {
		return fmt.Errorf("import locator conflict")
	}
	return nil
}
