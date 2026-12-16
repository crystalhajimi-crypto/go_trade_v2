package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/legacy"
)

func runArchive(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) != 4 {
		fmt.Fprintln(stderr, "legacy archive|archive-verify <main-db> <holdings-db> <staging-db>")
		return 2
	}
	ctx, stop := legacy.WithProgress(ctx, stderr)
	defer stop()
	report, err := legacy.ArchivePair(ctx, args[1], args[2], args[3], args[0] == "archive-verify")
	stop()
	if err != nil {
		fmt.Fprintf(stderr, "offline archive operation failed: %v\n", err)
		return 1
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runBusiness(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) != 6 {
		fmt.Fprintln(stderr, "legacy evidence-import|evidence-verify <main-db> <holdings-db> <staging-db> <business-db> <lineage>")
		return 2
	}
	ctx, stop := legacy.WithProgress(ctx, stderr)
	defer stop()
	report, err := legacy.BusinessPair(ctx, args[1], args[2], args[3], args[4], args[5], args[0] == "evidence-verify")
	stop()
	if err != nil {
		fmt.Fprintf(stderr, "offline evidence operation failed: %v\n", err)
		return 1
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func runEvidenceReview(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if args[0] == "evidence-compact" && len(args) != 4 || args[0] == "pending-review" && len(args) != 3 {
		fmt.Fprintln(stderr, "legacy evidence-compact <existing-v1-db> <compact-v2-db> <lineage>; legacy pending-review <main-db> <staging-db>")
		return 2
	}
	ctx, stop := legacy.WithProgress(ctx, stderr)
	defer stop()
	var result any
	var err error
	if args[0] == "evidence-compact" {
		result, err = legacy.CompactBusiness(ctx, args[1], args[2], args[3])
	} else {
		result, err = legacy.ReviewPending(ctx, args[1], args[2])
	}
	stop()
	if err != nil {
		fmt.Fprintf(stderr, "offline evidence operation failed: %v\n", err)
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
