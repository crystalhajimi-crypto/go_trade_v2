package legacy

import (
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

func TestIndexedProofLinksAndCommittedPrefix(t *testing.T) {
	ctx := context.Background()
	db, err := openBusiness(ctx, filepath.Join(t.TempDir(), "large-plan.db"), "fixture-lineage", false)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Synthetic evidence at a scale larger than the ordinary unit fixture.
	// No source IDs or payloads from the user's actual database are used.
	const total = 20000
	err = db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.Exec(`
INSERT INTO m01_business_import VALUES('fixture','main-hash','holdings-hash',0);
INSERT INTO m01_source_identity VALUES('binance_copy','fixture-id','stable-fixture');
INSERT INTO m01_import_table VALUES('fixture','main','fixture-table',X'00');
WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<20000)
INSERT INTO m01_raw_evidence
SELECT printf('e%05d',x),'binance_copy','fixture-id','fixture-data',printf('key%05d',x),printf('hash%05d',x),X'01' FROM n;
WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<20000)
INSERT INTO m01_legacy_revision
(row_key,revision,library,table_name,source,source_id,dataset,record_key,raw_kind,evidence_id,payload,field_checks,time_checks,issue)
SELECT printf('r%05d',x),'rev','main','fixture-table','binance_copy','fixture-id','fixture-data',printf('key%05d',x),'raw_json',printf('e%05d',x),X'01',X'02',X'03','' FROM n;
WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<20000)
INSERT INTO m01_import_row SELECT 'fixture','main','fixture-table',x,printf('r%05d',x),'rev' FROM n;`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Query(ctx, func(c *sql.Conn) error {
		rows, err := c.QueryContext(ctx, "EXPLAIN QUERY PLAN "+proofLinkSQL, "binance_copy", "fixture-id", "hash20000", "fixture")
		if err != nil {
			return err
		}
		var plan strings.Builder
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				rows.Close()
				return err
			}
			plan.WriteString(detail + "\n")
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		for _, index := range []string{"m01_raw_source_hash", "m01_revision_evidence", "m01_import_revision"} {
			if !strings.Contains(plan.String(), index) {
				t.Fatalf("missing index %s in query plan:\n%s", index, plan.String())
			}
		}
		if strings.Contains(plan.String(), "SCAN ") {
			t.Fatal("proof query unexpectedly scans a table", plan.String())
		}
		p := HistoricalProof{Source: "binance_copy", SourceID: "fixture-id", State: "historical_verified", RawSHA256: "hash20000"}
		if err := checkProofLinks(ctx, c, "fixture", []HistoricalProof{p}); err != nil {
			t.Fatal(err)
		}
		if err := checkProofLinks(ctx, c, "unrelated-import", []HistoricalProof{p}); err == nil {
			t.Fatal("cross-import proof accepted")
		}
		p.RawSHA256 = "not-present"
		if err := checkProofLinks(ctx, c, "fixture", []HistoricalProof{p}); err == nil {
			t.Fatal("missing evidence accepted")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := committedPrefix(ctx, db, "fixture", "main", "fixture-table", total); err != nil || got != total {
		t.Fatal(got, err)
	}
	if err := db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.Exec("DELETE FROM m01_import_row WHERE import_id='fixture' AND ordinal=100")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := committedPrefix(ctx, db, "fixture", "main", "fixture-table", total); err == nil {
		t.Fatal("gapped committed prefix accepted")
	}
}

func TestProgressKeepsReportSeparate(t *testing.T) {
	var out bytes.Buffer
	ctx, stop := WithProgress(context.Background(), &out)
	progress(ctx, "test stage", 0, 10)
	progress(ctx, "test stage", 10, 10)
	stop()
	if !strings.Contains(out.String(), "test stage 10/10 (100.0%)") || !strings.Contains(out.String(), "elapsed") {
		t.Fatal(out.String())
	}
}
