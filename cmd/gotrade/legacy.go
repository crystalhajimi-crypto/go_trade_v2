package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/legacy"
)

func runLegacy(parent context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-help" || args[0] == "--help" {
		fmt.Fprintln(stdout, "legacy audit|map <offline-db>; legacy backup|verify <offline-db> <backup-db>; legacy archive|archive-verify <main-db> <holdings-db> <staging-db>; legacy evidence-import|evidence-verify <main-db> <holdings-db> <staging-db> <business-db> <lineage>; legacy evidence-compact <existing-v1-db> <compact-v2-db> <lineage>; legacy pending-review <main-db> <staging-db>")
		return 0
	}
	if args[0] == "archive" || args[0] == "archive-verify" {
		return runArchive(parent, args, stdout, stderr)
	}
	if args[0] == "evidence-import" || args[0] == "evidence-verify" {
		return runBusiness(parent, args, stdout, stderr)
	}
	if args[0] == "evidence-compact" || args[0] == "pending-review" {
		return runEvidenceReview(parent, args, stdout, stderr)
	}
	want := 2
	switch args[0] {
	case "backup", "verify":
		want = 3
	case "audit", "map":
	default:
		fmt.Fprintln(stderr, "unknown legacy command")
		return 2
	}
	if len(args) != want {
		fmt.Fprintln(stderr, "invalid legacy arguments")
		return 2
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Minute)
	defer cancel()
	var result any
	var err error
	switch args[0] {
	case "audit":
		result, err = legacy.Audit(ctx, args[1])
	case "map":
		result, err = legacy.MappingPlan(ctx, args[1])
	case "backup":
		result, err = legacy.Backup(ctx, args[1], args[2])
	case "verify":
		result, err = verifyLegacy(ctx, args[1], args[2])
	}
	if err != nil {
		fmt.Fprintf(stderr, "legacy operation failed: %v\n", err)
		return 1
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(result); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func verifyLegacy(ctx context.Context, a, b string) (legacy.Report, error) {
	first, err := legacy.Audit(ctx, a)
	if err != nil {
		return legacy.Report{}, err
	}
	second, err := legacy.Audit(ctx, b)
	if err != nil {
		return legacy.Report{}, err
	}
	if first.SHA256 != second.SHA256 || first.Bytes != second.Bytes || first.ForeignKeyViolations != 0 || second.ForeignKeyViolations != 0 {
		return legacy.Report{}, fmt.Errorf("backup mismatch or foreign key violations")
	}
	return second, nil
}
