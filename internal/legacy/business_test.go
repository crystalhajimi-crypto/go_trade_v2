package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

func businessFixture(t *testing.T) string {
	t.Helper()
	path := fixture(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`UPDATE collection_runs SET started_at='2026-01-01T00:00:00Z',finished_at='2026-01-01T01:00:00Z' WHERE id=1;
UPDATE trader_snapshots SET raw_json=json_object('leadPortfolioId',source_id,'pnl','0.1234567890123456789') WHERE run_id=1;
ALTER TABLE radar_records ADD COLUMN kind TEXT;
ALTER TABLE radar_records ADD COLUMN record_key TEXT;
ALTER TABLE radar_responses ADD COLUMN endpoint TEXT;
ALTER TABLE radar_responses ADD COLUMN collected_at TEXT;
UPDATE collection_runs SET time_range='global' WHERE kind='radar';
UPDATE radar_records SET kind='trader',record_key='profile',raw_json=json_object('id',source_id);
UPDATE radar_responses SET endpoint='traders',collected_at='2026-01-02T00:00:00Z';
UPDATE radar_responses SET raw_json='{"traders":[{"id":"radar1"}]}' WHERE id=1;
UPDATE radar_responses SET raw_json='{"traders":[{"id":"radar2"}]}' WHERE id=2;
ALTER TABLE radar_observations RENAME TO old_observations;
CREATE TABLE radar_observations(response_id INTEGER NOT NULL REFERENCES radar_responses(id),row_number INTEGER NOT NULL,record_id INTEGER NOT NULL REFERENCES radar_records(id),PRIMARY KEY(response_id,row_number));
INSERT INTO radar_observations SELECT response_id,0,record_id FROM old_observations;
DROP TABLE old_observations;`)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestBusinessPairCrossSnapshot(t *testing.T) {
	ctx := context.Background()
	main, holdings := businessFixture(t), holdingsFixture(t)
	stage := filepath.Join(t.TempDir(), "stage.db")
	dest := filepath.Join(t.TempDir(), "business.db")
	if _, err := ArchivePair(ctx, main, holdings, stage, false); err != nil {
		t.Fatal(err)
	}
	first, err := BusinessPair(ctx, main, holdings, stage, dest, "same-old-db", false)
	if err != nil {
		t.Fatal(err)
	}
	if !first.Complete || first.TotalHistoricalEligible != 101 || first.ProofCounts["historical_verified"] != 101 ||
		first.ProofCounts["pending_review"] != 1 || first.ProofCounts["not_confirmed"] != 902 {
		t.Fatal(first.ProofCounts)
	}
	// Simulate interruption after committed pages: the final receipt suffix
	// is absent while deduplicated rows from earlier work remain. The old
	// database layout is reused, and the existing prefix is checked read-only.
	partial, err := openBusiness(ctx, dest, "same-old-db", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := partial.Write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.Exec("UPDATE m01_business_import SET complete=0 WHERE id=?", first.ImportID); err != nil {
			return err
		}
		_, err := tx.Exec("DELETE FROM m01_import_row WHERE import_id=? AND library='main' AND table_name='trader_snapshots' AND ordinal>128", first.ImportID)
		return err
	}); err != nil {
		partial.Close()
		t.Fatal(err)
	}
	if err := partial.Close(); err != nil {
		t.Fatal(err)
	}
	repeat, err := BusinessPair(ctx, main, holdings, stage, dest, "same-old-db", false)
	if err != nil || repeat.TotalRevisions != first.TotalRevisions || repeat.TotalRawEvidence != first.TotalRawEvidence {
		t.Fatal("repeat changed records", err)
	}
	if _, err := BusinessPair(ctx, main, holdings, stage, dest, "same-old-db", true); err != nil {
		t.Fatal(err)
	}
	if _, err := BusinessPair(ctx, main, holdings, stage, dest, "other-db", false); err == nil {
		t.Fatal("different lineage accepted")
	}
	if _, err := BusinessPair(ctx, main, holdings, stage, stage, "same-old-db", false); err == nil {
		t.Fatal("stage as destination accepted")
	}
	// Another consistent snapshot of the same legacy lineage contains one
	// revised rank row. The original and the revision must both survive.
	next := filepath.Join(t.TempDir(), "main-next.db")
	if _, err := Backup(ctx, main, next); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("sqlite", next)
	if err != nil {
		t.Fatal(err)
	}
	_, err = raw.Exec("UPDATE trader_snapshots SET raw_json=json_set(raw_json,'$.pnl','0.2') WHERE run_id=1 AND source_id='b0001'")
	if err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	stage2 := filepath.Join(t.TempDir(), "stage2.db")
	if _, err := ArchivePair(ctx, next, holdings, stage2, false); err != nil {
		t.Fatal(err)
	}
	second, err := BusinessPair(ctx, next, holdings, stage2, dest, "same-old-db", false)
	if err != nil {
		t.Fatal(err)
	}
	if second.TotalRawEvidence != first.TotalRawEvidence+1 || second.TotalIdentities != first.TotalIdentities {
		t.Fatal("raw revision or source identity dedup incorrect", first.TotalRawEvidence, second.TotalRawEvidence)
	}
	if _, err := BusinessPair(ctx, main, holdings, stage, dest, "same-old-db", true); err != nil {
		t.Fatal("prior revision disappeared", err)
	}
	db, err := storage.Open(ctx, dest)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Query(ctx, func(c *sql.Conn) error {
		var n int
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_legacy_revision WHERE table_name='trader_snapshots' AND source_id='b0001'").Scan(&n); err != nil {
			return err
		}
		if n != 2 {
			t.Fatalf("expected two preserved revisions, got %d", n)
		}
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM m01_legacy_revision WHERE available_at IS NOT NULL").Scan(&n); err != nil {
			return err
		}
		if n != 0 {
			t.Fatal("invented historical availability")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.Exec("UPDATE m01_legacy_revision SET field_checks=X'00' WHERE source_id='b0001'")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := BusinessPair(ctx, next, holdings, stage2, dest, "same-old-db", true); err == nil {
		t.Fatal("tampered field checks verified")
	}
}

func TestNumericEvidenceChecks(t *testing.T) {
	raw, err := rawObject([]byte(`{"totalPnl":"0.1","pnlCurrency":"USD","zero":0,"bad":true}`))
	if err != nil {
		t.Fatal(err)
	}
	spec := fieldSpec{"totalPnl", "amount", "pnlCurrency"}
	check := numericCheck(spec, rowCells{"amount": {Kind: "real", Value: "3fb999999999999a"}}, raw, "raw_json")
	if check.Comparison != "real_approx_match" || check.Value == nil || *check.Value != "0.1" || check.Unit == nil || *check.Unit != "USD" {
		t.Fatal(check)
	}
	if got := numericCheck(spec, rowCells{"amount": {Kind: "text", Bytes: []byte("0.1000000000001")}}, raw, "raw_json"); got.Comparison != "mismatch" {
		t.Fatal(got)
	}
	if got := numericCheck(spec, rowCells{"amount": {Kind: "text", Bytes: []byte("0.1")}}, nil, "raw_json"); got.Value != nil || got.Comparison != "legacy_only_unverified" {
		t.Fatal(got)
	}
	if got := numericCheck(fieldSpec{"zero", "", ""}, nil, raw, "raw_json"); got.Value == nil || *got.Value != "0" {
		t.Fatal(got)
	}
	if got := numericCheck(fieldSpec{"bad", "", ""}, nil, raw, "raw_json"); got.Value != nil || got.Comparison != "invalid_raw" {
		t.Fatal(got)
	}
	for _, item := range []struct{ input, want string }{{"1.234e-5", "0.00001234"}, {"-2.5E+2", "-250"}, {"0e3", "0"}} {
		value, err := sourceDecimal(item.input)
		if err != nil || value.String() != item.want {
			t.Fatal(item, value, err)
		}
	}
	if _, err := sourceDecimal("1e99999"); err == nil {
		t.Fatal("unbounded exponent accepted")
	}
	if _, err := rawObject([]byte(`{"id":1,"id":2}`)); err == nil {
		t.Fatal("duplicate raw key accepted")
	}
}

func TestProofFailsClosed(t *testing.T) {
	ctx := context.Background()
	path := businessFixture(t)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// A single bad identity in the complete ranking invalidates the batch.
	_, err = db.Exec("UPDATE trader_snapshots SET raw_json='{}' WHERE run_id=1 AND rank_number=999")
	if err != nil {
		t.Fatal(err)
	}
	ranks, err := rankingProofs(ctx, db)
	if err != nil || len(ranks) != 0 {
		t.Fatal(ranks, err)
	}
	if radarContains("traders", "trader", "1", []byte(`{"id":1}`), []byte(`{"traders":[{"id":2}]}`)) {
		t.Fatal("unrelated radar response accepted")
	}
	if radarContains("events", "trader", "1", []byte(`{"id":1}`), []byte(`[{"id":1}]`)) {
		t.Fatal("wrong endpoint evidence accepted")
	}
	row := HistoricalProof{Source: "binance_copy", SourceID: "x", State: "historical_verified"}
	if err := validateProof(row); err == nil {
		t.Fatal("missing proof accepted")
	}
	if _, err := json.Marshal(row); err != nil {
		t.Fatal(err)
	}
}
