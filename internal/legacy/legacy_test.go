package legacy

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func fixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`
CREATE TABLE trader_sources(source TEXT,source_id TEXT,trader_id TEXT,PRIMARY KEY(source,source_id));
CREATE TABLE collection_runs(id INTEGER PRIMARY KEY,source TEXT,kind TEXT,time_range TEXT,sort_type TEXT,sort_order TEXT,status TEXT,stop_reason TEXT,started_at TEXT,finished_at TEXT,first_total INTEGER,last_total INTEGER,saved_count INTEGER,duplicate_count INTEGER,page_size INTEGER,pages INTEGER,request_json TEXT);
CREATE TABLE ranking_publications(run_id INTEGER PRIMARY KEY,top_n INTEGER,deep_n INTEGER);
CREATE TABLE trader_snapshots(run_id INTEGER,source TEXT,source_id TEXT,time_range TEXT,rank_number INTEGER,raw_json TEXT,PRIMARY KEY(run_id,source,source_id));
CREATE TABLE radar_records(id INTEGER PRIMARY KEY,source TEXT,source_id TEXT,raw_json TEXT);
CREATE TABLE radar_responses(id INTEGER PRIMARY KEY,run_id INTEGER,raw_json TEXT);
CREATE TABLE radar_observations(record_id INTEGER,response_id INTEGER);
CREATE TABLE pool_memberships(id INTEGER PRIMARY KEY,trader_id TEXT);
CREATE TABLE unknown_table(value TEXT);
CREATE INDEX test_rank ON trader_snapshots(rank_number);
INSERT INTO collection_runs VALUES(1,'binance_copy','ranking','90D','PNL','DESC','success','top_limit','2026-01-01','2026-01-02',1000,1000,1000,0,30,34,'{"portfolioType":"PUBLIC","timeRange":"90D","dataType":"PNL","order":"DESC","pageNumber":1,"pageSize":30,"favoriteOnly":0,"hideFull":0,"nickname":"","userAsset":0}');
INSERT INTO ranking_publications VALUES(1,1000,100);
INSERT INTO collection_runs(id,source,kind,status) VALUES(2,'911quant','radar','success'),(3,'binance_copy','ranking','failed'),(4,'911quant','radar','failed'),(5,'binance_copy','ranking','success');
INSERT INTO trader_sources VALUES('911quant','radar1','shared'),('911quant','radar2','other'),('binance_copy','outside','shared'),('binance_copy','older','older');
INSERT INTO radar_records VALUES(1,'911quant','radar1','{}'),(2,'911quant','radar2','{}');
INSERT INTO radar_responses VALUES(1,2,'{}'),(2,4,'{}');
INSERT INTO radar_observations VALUES(1,1),(2,2);
INSERT INTO pool_memberships VALUES(1,'shared');
INSERT INTO trader_snapshots VALUES(3,'binance_copy','outside','90D',1,'{}'),(5,'binance_copy','older','90D',1,'{}');
INSERT INTO unknown_table VALUES(NULL);
PRAGMA user_version=17;`)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for i := 1; i <= 1000; i++ {
		id := fmt.Sprintf("b%04d", i)
		if _, err := tx.Exec("INSERT INTO trader_sources VALUES('binance_copy',?,?)", id, id); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec("INSERT INTO trader_snapshots VALUES(1,'binance_copy',?,'90D',?,'{}')", id, i); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestAuditBackupAndMap(t *testing.T) {
	ctx := context.Background()
	path := fixture(t)
	report, err := Audit(ctx, path)
	if err != nil || !report.IntegrityOK || report.UserVersion != 17 || report.ForeignKeyViolations != 0 {
		t.Fatal(report, err)
	}
	found := false
	for _, tab := range report.Tables {
		if tab.Name == "trader_snapshots" {
			found = tab.Rows == 1002 && tab.Class == "source_evidence" && tab.InvalidJSON["raw_json"] == 0
		}
	}
	if !found {
		t.Fatal("ranking table not inventoried")
	}
	mapping, err := MappingPlan(ctx, path)
	if err != nil || mapping.DatabaseSHA256 != report.SHA256 {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, c := range mapping.Candidates {
		counts[c.Qualification]++
		if c.SourceID == "outside" && c.Qualification != "unverified" {
			t.Fatal("manual or linked identity granted qualification")
		}
		if c.SourceID == "older" && (c.Qualification != "unverified" || c.HistoricalRankRows != 1) {
			t.Fatal("older rank evidence lost")
		}
	}
	if counts["historical_top100_candidate"] != 100 || counts["historical_911quant_candidate"] != 1 || counts["unverified"] != 903 {
		t.Fatal(counts)
	}
	backup := filepath.Join(t.TempDir(), "backup.db")
	b, err := Backup(ctx, path, backup)
	if err != nil || b.SHA256 != report.SHA256 {
		t.Fatal(b, err)
	}
	if _, err := Backup(ctx, path, backup); err == nil {
		t.Fatal("overwrite permitted")
	}
	restored := filepath.Join(t.TempDir(), "restored.db")
	if _, err := Backup(ctx, backup, restored); err != nil {
		t.Fatal(err)
	}
	after, err := Audit(ctx, path)
	if err != nil || after.SHA256 != report.SHA256 {
		t.Fatal("original changed", err)
	}
	if err := os.WriteFile(path+"-wal", []byte("unsafe"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Audit(ctx, path); !errors.Is(err, ErrSidecar) {
		t.Fatal(err)
	}
	if _, err := Backup(ctx, path, filepath.Join(t.TempDir(), "bad.db")); !errors.Is(err, ErrSidecar) {
		t.Fatal(err)
	}
	if _, err := Audit(ctx, filepath.Join(t.TempDir(), "missing.db")); err == nil {
		t.Fatal("missing DB accepted")
	}
}

func TestClassification(t *testing.T) {
	for name, want := range map[string]string{"radar_records": "source_evidence", "order_fingerprints": "identity_or_provenance", "research_profiles": "derived_recompute", "scheduler_jobs": "system_reconcile", "future_table": "unknown_review"} {
		if got := Classify(name); got != want {
			t.Fatal(name, got)
		}
	}
}
