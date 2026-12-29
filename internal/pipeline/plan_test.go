package pipeline

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func explainPlan(t *testing.T, db *sql.DB, q string, args ...any) string {
	rows, e := db.Query("EXPLAIN QUERY PLAN "+q, args...)
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	var out string
	for rows.Next() {
		var x, y, z int
		var s string
		if err := rows.Scan(&x, &y, &z, &s); err != nil {
			t.Fatal(err)
		}
		out += s + "\n"
	}
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	return out
}
func TestArchiveIndexedPlan(t *testing.T) {
	d := openFixture(t, filepath.Join(t.TempDir(), "d.db"))
	defer d.Close()
	execTest(t, d, upstreamDDL(t, "internal/legacy/business.go", "businessDDL"))
	plan := explainPlan(t, d, archiveEvidenceSQL, "import", "import", 0)
	t.Log(plan)
	for _, key := range []string{"m01_revision_evidence (evidence_id=?)", "m01_import_revision (row_key=? AND revision=? AND import_id=?)"} {
		if strings.Count(plan, key) != 2 {
			t.Fatalf("missing indexed lookup %s: %s", key, plan)
		}
	}
}

func TestArchiveRejectMissingLink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive.db")
	makeArchive(t, path, []byte(`{"symbol":"BTCUSDT"}`))
	db := openFixture(t, path)
	execTest(t, db, "DELETE FROM m01_import_row WHERE row_key='row'")
	db.Close()
	var log strings.Builder
	_, err := Build(t.Context(), Options{Archive: path, Output: filepath.Join(dir, "result.db"), Progress: &log})
	if err == nil || !strings.Contains(err.Error(), "hash/link mismatch") || !strings.Contains(log.String(), "archive revisions 1/1 (100.00%)") {
		t.Fatalf("err=%v progress=%s", err, log.String())
	}
}
