package legacy

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCompactCodec(t *testing.T) {
	raw := []byte(`{"value":"` + strings.Repeat("abcd", 2000) + `"}`)
	cells := []archiveCell{{Kind: "integer", Value: "1"}, {Kind: "text", Bytes: raw}, {Kind: "blob", Bytes: []byte{0, 255, 1}}, {Kind: "null"}}
	payload, err := json.Marshal(cells)
	if err != nil {
		t.Fatal(err)
	}
	stored := packBlob(raw)
	decoded, err := unpackBlob(stored)
	if err != nil || !bytes.Equal(decoded, raw) || len(stored) >= len(raw) {
		t.Fatal("raw compression failed", err)
	}
	packed, err := packRevision(payload, raw, true)
	if err != nil || !bytes.HasPrefix(packed, refTag) {
		t.Fatal("expected raw reference", err)
	}
	restored, err := unpackRevision(packed, decoded)
	if err != nil || !bytes.Equal(restored, payload) || archiveHash(restored) != archiveHash(payload) {
		t.Fatal("revision bytes changed", err)
	}
	if _, err := unpackRevision(packed, nil); err == nil {
		t.Fatal("missing referenced bytes accepted")
	}
	if _, err := unpackBlob(append(append([]byte{}, stored...), 1)); err == nil {
		t.Fatal("trailing compressed data accepted")
	}
}

func TestCompactExistingV1(t *testing.T) {
	ctx := context.Background()
	main, holdings := businessFixture(t), holdingsFixture(t)
	stage := filepath.Join(t.TempDir(), "stage.db")
	original := filepath.Join(t.TempDir(), "original.db")
	target := filepath.Join(t.TempDir(), "compact.db")
	if _, err := ArchivePair(ctx, main, holdings, stage, false); err != nil {
		t.Fatal(err)
	}
	// Explicitly construct the prior format and mapper, including the
	// incorrect quarantine classification, to exercise compatibility.
	db, err := openBusiness(ctx, original, "fixture", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Write(ctx, func(tx *sql.Tx) error {
		_, err := tx.Exec("UPDATE m01_business_meta SET version=1 WHERE id=1")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	old, err := BusinessPair(ctx, main, holdings, stage, original, "fixture", false)
	if err != nil || old.IssueCounts["missing_original_payload"] != 2 {
		t.Fatal(old.IssueCounts, err)
	}
	hash, _, err := fingerprint(ctx, original)
	if err != nil {
		t.Fatal(err)
	}
	next, err := CompactBusiness(ctx, original, target, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	if !next.Complete || next.CorrectedRadarLinks != 2 || next.RadarLinks.Verified != 2 ||
		next.IssueCounts["missing_original_payload"] != 0 || next.TotalHistoricalEligible != old.TotalHistoricalEligible ||
		next.TotalRawEvidence != old.TotalRawEvidence || next.TotalRevisions != old.TotalRevisions {
		t.Fatal("incorrect conversion", next.RadarLinks, next.CorrectedRadarLinks, next.IssueCounts)
	}
	if after, _, err := fingerprint(ctx, original); err != nil || after != hash {
		t.Fatal("original changed", err)
	}
	verified, err := BusinessPair(ctx, main, holdings, stage, target, "fixture", true)
	if err != nil || !verified.Complete || verified.RadarLinks.Verified != 2 || verified.Reconciliation.Unaccounted != 0 {
		t.Fatal("independent verification failed", err)
	}
	seeds, err := ReadRuntimeSeeds(ctx, target)
	if err != nil || int64(len(seeds.Items)) != verified.TotalIdentities || seeds.Lineage != "fixture" || seeds.SHA256 == "" {
		t.Fatal("verified compact seed failed", err)
	}
	qualified, pending := 0, 0
	for _, item := range seeds.Items {
		if item.Proof.State == "historical_verified" {
			qualified++
		}
		if item.Proof.State == "pending_review" {
			pending++
		}
	}
	if int64(qualified) != verified.TotalHistoricalEligible || pending != 1 {
		t.Fatal("runtime seed invented or lost qualification", qualified, pending)
	}
	if _, err := ReadRuntimeSeeds(ctx, original); err == nil {
		t.Fatal("uncompacted source accepted")
	}
	repeated, err := CompactBusiness(ctx, original, target, "fixture")
	if err != nil || repeated.TotalRevisions != next.TotalRevisions || repeated.TotalRawEvidence != next.TotalRawEvidence {
		t.Fatal("repeat conversion changed counts", err)
	}
	review, err := ReviewPending(ctx, main, stage)
	if err != nil || len(review.Candidates) != 1 || review.Candidates[0].State != "pending_review" ||
		len(review.Candidates[0].Ranks) != 1 || review.Candidates[0].Ranks[0].Rows != 1 {
		t.Fatal("pending evidence missing", review, err)
	}
	if _, err := CompactBusiness(ctx, original, original, "fixture"); err == nil {
		t.Fatal("source overwrite allowed")
	}
	if _, err := os.Stat(target); err != nil {
		t.Fatal(err)
	}
}

func TestRadarLinkRejectsMissingParent(t *testing.T) {
	tracker := newRadarTracker()
	m := businessRow{Radar: radarRow{Kind: "radar_observations", Response: 1, Record: 2, Valid: true}, RawKind: "relation"}
	if err := tracker.add(m); err != nil {
		t.Fatal(err)
	}
	out := BusinessReport{radar: tracker}
	if err := finishReconciliation(&out); err == nil || out.RadarLinks.MissingResponse != 1 || out.RadarLinks.MissingRecord != 1 {
		t.Fatal("orphan relationship accepted", out.RadarLinks)
	}
}
