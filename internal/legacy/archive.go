package legacy

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

// The archive is an offline staging database, not the live evidence repository.
// Its version is local to M01: no shared schema migration number is allocated.
const archiveDDL = `
CREATE TABLE m01_archive_meta (
 id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL,
 ddl_hash TEXT NOT NULL, main_hash TEXT NOT NULL, holdings_hash TEXT NOT NULL,
 complete INTEGER NOT NULL CHECK(complete IN (0,1))
);
CREATE TABLE m01_archive_tables (
 library TEXT NOT NULL, name TEXT NOT NULL, manifest BLOB NOT NULL,
 PRIMARY KEY(library,name)
);
CREATE TABLE m01_archive_rows (
 library TEXT NOT NULL, name TEXT NOT NULL, ordinal INTEGER NOT NULL,
 digest TEXT NOT NULL, payload BLOB NOT NULL,
 PRIMARY KEY(library,name,ordinal),
 FOREIGN KEY(library,name) REFERENCES m01_archive_tables(library,name)
);
CREATE TABLE m01_archive_candidates (
 source TEXT NOT NULL, source_id TEXT NOT NULL, stable_id TEXT NOT NULL UNIQUE,
 payload BLOB NOT NULL, review BLOB NOT NULL,
 PRIMARY KEY(source,source_id)
);
`

const archiveVersion = 1
const archivePageRows = 128
const archivePageBytes = 8 << 20

type ArchiveTable struct {
	Library     string
	Table       Table
	Disposition string
	Archived    int64
}

type ArchiveReport struct {
	MainSHA256     string
	HoldingsSHA256 string
	Tables         []ArchiveTable
	CandidateCount map[string]int
	PendingReview  []CandidateReview
	Complete       bool
}

// Each value is tagged with the actual SQLite storage class. Text and blobs
// retain bytes (JSON base64); REAL retains IEEE bits, not invented decimals.
type archiveCell struct {
	Kind  string
	Value string
	Bytes []byte
}

type archiveRow struct {
	Ordinal int64
	Digest  string
	Payload []byte
}

func archiveHash(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func archiveDisposition(class string) string {
	switch class {
	case "source_evidence", "identity_or_provenance":
		return "archive_evidence"
	case "unknown_review":
		return "quarantine"
	default:
		return "retain_old_only"
	}
}

// ArchivePair accepts only the inspected offline schema pair. It is deliberately
// bound to their exact hashes: a different snapshot must use a different archive
// until cross-snapshot evidence identities have been reviewed.
func ArchivePair(ctx context.Context, mainPath, holdingsPath, destination string, verifyOnly bool) (ArchiveReport, error) {
	return archivePair(ctx, mainPath, holdingsPath, destination, verifyOnly, nil, false)
}

func archivePair(ctx context.Context, mainPath, holdingsPath, destination string, verifyOnly bool, mapped *Mapping, manifestOnly bool) (ArchiveReport, error) {
	var out ArchiveReport
	progress(ctx, "archive: audit main snapshot", 0, 0)
	main, err := Audit(ctx, mainPath)
	if err != nil {
		return out, err
	}
	progress(ctx, "archive: audit holdings snapshot", 0, 0)
	holdings, err := Audit(ctx, holdingsPath)
	if err != nil {
		return out, err
	}
	if main.UserVersion != 17 || holdings.UserVersion != 0 || main.ApplicationID != 0 || holdings.ApplicationID != 0 ||
		main.ForeignKeyViolations != 0 || holdings.ForeignKeyViolations != 0 || main.SHA256 == holdings.SHA256 {
		return out, fmt.Errorf("unexpected legacy snapshot pair; review schema and integrity first")
	}
	progress(ctx, "archive: candidate inventory", 0, 0)
	mapping, err := mappingFromReport(ctx, mainPath, main)
	if err != nil {
		return out, err
	}
	if mapping.DatabaseSHA256 != main.SHA256 {
		return out, fmt.Errorf("main snapshot changed")
	}
	if mapped != nil {
		*mapped = mapping
	}
	progress(ctx, "archive: candidate review", 0, 0)
	reviews, err := reviewCandidates(ctx, mainPath, mapping)
	if err != nil {
		return out, err
	}
	out.MainSHA256, out.HoldingsSHA256 = main.SHA256, holdings.SHA256
	out.PendingReview = reviews
	out.CandidateCount = map[string]int{}
	db, err := openArchive(ctx, destination, main.SHA256, holdings.SHA256, verifyOnly)
	if err != nil {
		return out, err
	}
	defer db.Close()
	for _, input := range []struct {
		name, path string
		report     Report
	}{{"main", mainPath, main}, {"holdings", holdingsPath, holdings}} {
		err = inspect(ctx, input.path, func(src *sql.DB, hash string, _ int64) error {
			if hash != input.report.SHA256 {
				return fmt.Errorf("snapshot changed after preflight")
			}
			for _, table := range input.report.Tables {
				result, err := archiveTable(ctx, src, db, input.name, table, verifyOnly, manifestOnly)
				if err != nil {
					return fmt.Errorf("%s/%s: %w", input.name, table.Name, err)
				}
				out.Tables = append(out.Tables, result)
			}
			return nil
		})
		if err != nil {
			return out, err
		}
	}
	progress(ctx, "archive: compare candidate rows", 0, 0)
	if err := archiveCandidates(ctx, db, mapping, reviews, verifyOnly, out.CandidateCount); err != nil {
		return out, err
	}
	progress(ctx, "archive: integrity and foreign keys", 0, 0)
	if err := db.Check(ctx); err != nil {
		return out, err
	}
	err = db.Query(ctx, func(c *sql.Conn) error {
		var count int
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_archive_tables").Scan(&count); err != nil {
			return err
		}
		if count != len(out.Tables) {
			return fmt.Errorf("unexpected table manifest count")
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	if !verifyOnly {
		err = db.Write(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, "UPDATE m01_archive_meta SET complete=1 WHERE id=1")
			return err
		})
		if err != nil {
			return out, err
		}
	}
	if manifestOnly {
		progress(ctx, "archive: manifest preflight complete; row comparison follows", 0, 0)
	} else {
		progress(ctx, "archive: complete", 0, 0)
	}
	out.Complete = true
	return out, nil
}

func openArchive(ctx context.Context, path, mainHash, holdingsHash string, verifyOnly bool) (*storage.DB, error) {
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
			if _, err := tx.ExecContext(ctx, archiveDDL); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, "INSERT INTO m01_archive_meta VALUES(1,?,?,?,?,0)",
				archiveVersion, archiveHash([]byte(archiveDDL)), mainHash, holdingsHash)
			return err
		})
	} else {
		err = db.Query(ctx, func(c *sql.Conn) error {
			var version, complete int
			var ddl, main, holdings string
			if err := c.QueryRowContext(ctx, "SELECT version,ddl_hash,main_hash,holdings_hash,complete FROM m01_archive_meta WHERE id=1").
				Scan(&version, &ddl, &main, &holdings, &complete); err != nil {
				return err
			}
			if version != archiveVersion || ddl != archiveHash([]byte(archiveDDL)) || main != mainHash || holdings != holdingsHash {
				return fmt.Errorf("archive version or snapshot binding mismatch")
			}
			if verifyOnly && complete != 1 {
				return fmt.Errorf("archive not completed; resume import first")
			}
			return nil
		})
		if err == nil && !verifyOnly {
			err = db.Write(ctx, func(tx *sql.Tx) error {
				_, err := tx.ExecContext(ctx, "UPDATE m01_archive_meta SET complete=0 WHERE id=1")
				return err
			})
		}
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

type archiveQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func archiveTable(ctx context.Context, src *sql.DB, dst *storage.DB, library string, table Table, verifyOnly, manifestOnly bool) (ArchiveTable, error) {
	out := ArchiveTable{Library: library, Table: table, Disposition: archiveDisposition(table.Class)}
	stage := "archive: " + library + "/" + table.Name
	progress(ctx, stage, 0, table.Rows)
	manifest, err := json.Marshal(out)
	if err != nil {
		return out, err
	}
	check := func(q archiveQuery) error {
		var actual []byte
		if err := q.QueryRowContext(ctx, "SELECT manifest FROM m01_archive_tables WHERE library=? AND name=?", library, table.Name).Scan(&actual); err != nil {
			return err
		}
		if string(actual) != string(manifest) {
			return fmt.Errorf("table manifest mismatch")
		}
		return nil
	}
	if verifyOnly {
		err = dst.Query(ctx, func(c *sql.Conn) error { return check(c) })
	} else {
		err = dst.Write(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_archive_tables VALUES(?,?,?) ON CONFLICT(library,name) DO NOTHING", library, table.Name, manifest); err != nil {
				return err
			}
			return check(tx)
		})
	}
	if err != nil {
		return out, err
	}
	if out.Disposition != "retain_old_only" && manifestOnly {
		out.Archived = table.Rows // count only; caller compares every payload in its combined pass
	} else if out.Disposition != "retain_old_only" {
		err = scanArchiveRows(ctx, src, table, func(page []archiveRow) error {
			err := archivePage(ctx, dst, library, table.Name, page, verifyOnly)
			if err == nil {
				out.Archived += int64(len(page))
				progress(ctx, stage, out.Archived, table.Rows)
			}
			return err
		})
		if err != nil {
			return out, err
		}
		if out.Archived != table.Rows {
			return out, fmt.Errorf("source count mismatch")
		}
	}
	err = dst.Query(ctx, func(c *sql.Conn) error {
		var count int64
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_archive_rows WHERE library=? AND name=?", library, table.Name).Scan(&count); err != nil {
			return err
		}
		if count != out.Archived {
			return fmt.Errorf("destination count mismatch")
		}
		return nil
	})
	if err == nil {
		if manifestOnly {
			progress(ctx, stage+" manifest checked", 0, 0)
		} else {
			progress(ctx, stage+" checked", out.Archived, table.Rows)
		}
	}
	return out, err
}

func scanArchiveRows(ctx context.Context, src *sql.DB, table Table, consume func([]archiveRow) error) error {
	var fields, order []string
	var pk []Column
	names := map[string]bool{}
	for _, col := range table.Columns {
		q := ident(col.Name)
		fields = append(fields, "typeof("+q+")", "CASE WHEN typeof("+q+") IN ('text','blob') THEN CAST("+q+" AS BLOB) ELSE "+q+" END")
		names[strings.ToLower(col.Name)] = true
		if col.PrimaryKey > 0 {
			pk = append(pk, col)
		}
	}
	sort.Slice(pk, func(i, j int) bool { return pk[i].PrimaryKey < pk[j].PrimaryKey })
	for _, col := range pk {
		order = append(order, ident(col.Name))
	}
	// Rowid disambiguates nullable composite keys and preserves no-PK rows.
	for _, alias := range []string{"_rowid_", "rowid", "oid"} {
		if names[alias] {
			continue
		}
		probe, err := src.QueryContext(ctx, "SELECT "+alias+" FROM "+ident(table.Name)+" LIMIT 0")
		if err == nil {
			probe.Close()
			order = append(order, alias)
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if len(fields) == 0 || len(order) == 0 {
		return fmt.Errorf("no deterministic row locator; manual schema review required")
	}
	rows, err := src.QueryContext(ctx, "SELECT "+strings.Join(fields, ",")+" FROM "+ident(table.Name)+" ORDER BY "+strings.Join(order, ","))
	if err != nil {
		return err
	}
	defer rows.Close()
	var page []archiveRow
	var ordinal int64
	pageBytes := 0
	for rows.Next() {
		values := make([]any, len(fields))
		ptrs := make([]any, len(values))
		for i := range values {
			ptrs[i] = &values[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		cells := make([]archiveCell, len(table.Columns))
		for i := range cells {
			kind, ok := values[i*2].(string)
			if !ok {
				return fmt.Errorf("invalid SQLite storage class")
			}
			cell, err := encodeCell(kind, values[i*2+1])
			if err != nil {
				return err
			}
			cells[i] = cell
		}
		payload, err := json.Marshal(cells)
		if err != nil {
			return err
		}
		if len(payload) > archivePageBytes {
			return fmt.Errorf("row exceeds archive page byte limit")
		}
		if len(page) == archivePageRows || pageBytes+len(payload) > archivePageBytes {
			if err := consume(page); err != nil {
				return err
			}
			page, pageBytes = nil, 0
		}
		ordinal++
		page = append(page, archiveRow{ordinal, archiveHash(payload), payload})
		pageBytes += len(payload)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(page) != 0 {
		return consume(page)
	}
	return nil
}

func encodeCell(kind string, v any) (archiveCell, error) {
	c := archiveCell{Kind: kind}
	switch kind {
	case "null":
		if v == nil {
			return c, nil
		}
	case "integer":
		if n, ok := v.(int64); ok {
			c.Value = strconv.FormatInt(n, 10)
			return c, nil
		}
	case "real":
		if n, ok := v.(float64); ok {
			c.Value = strconv.FormatUint(math.Float64bits(n), 16)
			return c, nil
		}
	case "text", "blob":
		if b, ok := v.([]byte); ok {
			c.Bytes = b
			return c, nil
		}
		if s, ok := v.(string); ok {
			c.Bytes = []byte(s)
			return c, nil
		}
	}
	return c, fmt.Errorf("unexpected storage value for %s: %T", kind, v)
}

func archivePage(ctx context.Context, db *storage.DB, library, name string, page []archiveRow, verifyOnly bool) error {
	check := func(q archiveQuery) error {
		rows, err := q.QueryContext(ctx, "SELECT ordinal,digest,payload FROM m01_archive_rows WHERE library=? AND name=? AND ordinal BETWEEN ? AND ? ORDER BY ordinal", library, name, page[0].Ordinal, page[len(page)-1].Ordinal)
		if err != nil {
			return err
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			var ordinal int64
			var digest string
			var payload []byte
			if err := rows.Scan(&ordinal, &digest, &payload); err != nil {
				return err
			}
			if n >= len(page) || ordinal != page[n].Ordinal || digest != page[n].Digest || string(payload) != string(page[n].Payload) {
				return fmt.Errorf("archive row %d conflicts with source", ordinal)
			}
			n++
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if n != len(page) {
			return fmt.Errorf("archive page row count mismatch")
		}
		return nil
	}
	if verifyOnly {
		return db.Query(ctx, func(c *sql.Conn) error { return check(c) })
	}
	return db.Write(ctx, func(tx *sql.Tx) error {
		for _, row := range page {
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_archive_rows VALUES(?,?,?,?,?) ON CONFLICT(library,name,ordinal) DO NOTHING", library, name, row.Ordinal, row.Digest, row.Payload); err != nil {
				return err
			}
		}
		return check(tx)
	})
}
