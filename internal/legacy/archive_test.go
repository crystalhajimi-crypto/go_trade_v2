package legacy

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

func holdingsFixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "holdings.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`CREATE TABLE research_positions(id INTEGER PRIMARY KEY);
INSERT INTO research_positions VALUES(1);
CREATE TABLE future_evidence(id TEXT PRIMARY KEY, amount REAL, exact TEXT, note TEXT, binary BLOB, absent TEXT);
INSERT INTO future_evidence VALUES('x',0.1,'1234567890.00000001',CAST(X'FF00' AS TEXT),X'00FF',NULL);
CREATE TABLE bag(value TEXT);
INSERT INTO bag VALUES('same'),('same'),(NULL);`)
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestArchivePairAndVerify(t *testing.T) {
	ctx := context.Background()
	main, holdings := fixture(t), holdingsFixture(t)
	dest := filepath.Join(t.TempDir(), "archive.db")
	first, err := ArchivePair(ctx, main, holdings, dest, false)
	if err != nil {
		t.Fatal(err)
	}
	if !first.Complete || first.CandidateCount["historical_top100_candidate"] != 100 ||
		first.CandidateCount["historical_911quant_candidate"] != 1 ||
		first.CandidateCount["pending_review"] != 1 || first.CandidateCount["unverified"] != 902 {
		t.Fatal(first.CandidateCount, first.Complete)
	}
	if len(first.PendingReview) != 1 || first.PendingReview[0].SourceID != "older" ||
		len(first.PendingReview[0].Ranks) != 1 || first.PendingReview[0].Ranks[0].Published {
		t.Fatal("unpublished rank not preserved", first.PendingReview)
	}
	for _, tab := range first.Tables {
		switch tab.Table.Name {
		case "research_positions":
			if tab.Archived != 0 || tab.Disposition != "retain_old_only" || tab.Table.Rows != 1 {
				t.Fatal(tab)
			}
		case "future_evidence":
			if tab.Archived != 1 || tab.Disposition != "quarantine" {
				t.Fatal(tab)
			}
		case "bag":
			if tab.Archived != 3 {
				t.Fatal(tab)
			}
		}
	}
	second, err := ArchivePair(ctx, main, holdings, dest, false)
	if err != nil || !second.Complete {
		t.Fatal(err)
	}
	if _, err := ArchivePair(ctx, main, holdings, dest, true); err != nil {
		t.Fatal(err)
	}
	db, err := storage.Open(ctx, dest)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Query(ctx, func(c *sql.Conn) error {
		var payload []byte
		if err := c.QueryRowContext(ctx, "SELECT payload FROM m01_archive_rows WHERE library='holdings' AND name='future_evidence'").Scan(&payload); err != nil {
			return err
		}
		var cells []archiveCell
		if err := json.Unmarshal(payload, &cells); err != nil {
			return err
		}
		if len(cells) != 6 || cells[1].Kind != "real" || cells[1].Value != "3fb999999999999a" ||
			string(cells[2].Bytes) != "1234567890.00000001" || string(cells[3].Bytes) != "\xff\x00" ||
			string(cells[4].Bytes) != "\x00\xff" || cells[5].Kind != "null" {
			t.Fatal(cells)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	err = db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.Exec("UPDATE m01_archive_rows SET payload=X'00' WHERE library='holdings' AND name='future_evidence'")
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := ArchivePair(ctx, main, holdings, dest, true); err == nil {
		t.Fatal("corruption accepted")
	}
	if _, err := ArchivePair(ctx, main, holdings, dest, false); err == nil {
		t.Fatal("conflict overwritten")
	}
	if _, err := ArchivePair(ctx, main, holdings, main, false); err == nil {
		t.Fatal("source accepted as destination")
	}
	after, err := Audit(ctx, main)
	if err != nil || after.SHA256 != first.MainSHA256 {
		t.Fatal("legacy source changed", err)
	}
}

func TestArchiveResumeAndSafety(t *testing.T) {
	ctx := context.Background()
	main, holdings := fixture(t), holdingsFixture(t)
	dest := filepath.Join(t.TempDir(), "archive.db")
	m, err := Audit(ctx, main)
	if err != nil {
		t.Fatal(err)
	}
	h, err := Audit(ctx, holdings)
	if err != nil {
		t.Fatal(err)
	}
	db, err := openArchive(ctx, dest, m.SHA256, h.SHA256, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := ArchivePair(ctx, main, holdings, dest, true); err == nil {
		t.Fatal("incomplete archive verified")
	}
	if _, err := ArchivePair(ctx, main, holdings, dest, false); err != nil {
		t.Fatal(err)
	}
	if _, err := openArchive(ctx, dest, m.SHA256+"different", h.SHA256, false); err == nil {
		t.Fatal("different snapshot accepted")
	}
	if err := os.WriteFile(main+"-wal", []byte("unsafe"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ArchivePair(ctx, main, holdings, dest, false); err == nil {
		t.Fatal("source sidecar accepted")
	}
}
