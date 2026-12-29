// m03audit builds and audits immutable retrospective M03 publications.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/pipeline"
)

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: m03audit evidence-review|spot-check|full-review|position-review|estimate|position-fields|preflight|build|audit|inspect|accept|replay|activate|rollback -archive <snapshot> -runtime <snapshot> -out <new publication.db>")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	previous := fs.String("previous", "", "optional earlier v3 full-review JSON for spot-check")
	minimum := fs.Int("min-copiers", 30, "minimum unique portfolios per complete cohort")
	reportPath := fs.String("report", "", "new UTF-8 acceptance JSON file, without shell transcoding")
	existing := fs.Bool("existing-only", false, "require both existing publications, never build")
	archive := fs.String("archive", "", "static M01 compact format-2 snapshot")
	runtime := fs.String("runtime", "", "static M01 runtime-v2 backup")
	out := fs.String("out", "", "M03 publication path (build requires new file)")
	resume := fs.Bool("resume", false, "persist private checkpoints next to output")
	base := fs.String("base", "", "verified earlier M03 publication with the same frozen archive")
	receipts := fs.String("receipts", "", "verified availability evidence JSONL, never inferred from observations")
	asOf := fs.String("as-of", "", "RFC3339 decision cutoff")
	cat := fs.String("catalog", "", "private M03 publication catalog")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if (*out == "" && args[0] != "rollback" && args[0] != "preflight" && args[0] != "position-fields") || fs.NArg() != 0 {
		return fmt.Errorf("explicit output path required")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	start := time.Now()
	go func() {
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-tick.C:
				fmt.Fprintf(os.Stderr, "m03 heartbeat command=%s elapsed=%s UTC=%s Beijing=%s\n", args[0], now.Sub(start).Round(time.Second), now.UTC().Format(time.RFC3339), now.In(time.FixedZone("CST", 8*3600)).Format(time.RFC3339))
			}
		}
	}()
	if args[0] == "spot-check" {
		if *reportPath == "" || *runtime != "" || *archive != "" || *existing || *resume || *asOf != "" || *receipts != "" || *cat != "" || *base != "" {
			return fmt.Errorf("spot-check requires -out research.db -report existing-v4-or-v5.json [-previous v3.json]")
		}
		a, e := pipeline.SpotCheck(ctx, *out, *reportPath, *previous)
		if e != nil {
			return e
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(a)
	}
	if *previous != "" {
		return fmt.Errorf("-previous only for spot-check")
	}
	studyMode := args[0] == "estimate" || args[0] == "position-review"
	if studyMode && (*reportPath == "" || *asOf != "" || *archive != "" || *runtime != "" || *receipts != "") {
		return fmt.Errorf("position review requires -out existing-research.db -report new-private.json only")
	}
	if args[0] == "full-review" {
		if *runtime == "" || *reportPath == "" || *archive != "" || *receipts != "" || *asOf != "" || *resume || *base != "" || *cat != "" {
			return fmt.Errorf("full-review requires -runtime frozen-backup -out existing-research.db -report new-private.json")
		}
		studyMode = true
	}
	if (*reportPath != "" && !studyMode || *existing) && args[0] != "accept" {
		return fmt.Errorf("report and existing-only require accept")
	}
	opt := pipeline.Options{Archive: *archive, Runtime: *runtime, Output: *out, Progress: os.Stderr, Resume: *resume, Base: *base}
	var report any
	var err error
	switch args[0] {
	case "full-review":
		f, ps, v, e := pipeline.FullReview(ctx, *out, *runtime, *minimum, os.Stderr)
		if e != nil {
			return e
		}
		if v.Digest != f.Summary.Digest || v.Publication != f.Summary.Publication {
			return fmt.Errorf("publication changed")
		}
		fmt.Fprintln(os.Stderr, "3/3 Write private research report", *reportPath)
		if e = writeReport(*reportPath, map[string]any{"Followers": f, "Positions": ps, "PositionReview": v}); e != nil {
			return e
		}
		report = map[string]any{"Followers": f.Summary, "Positions": v}
	case "position-review":
		fmt.Fprintln(os.Stderr, "Verifying existing research and independent result. No rebuild.")
		study, summary, e := pipeline.ReviewPositionStudy(ctx, *out)
		if e != nil {
			return e
		}
		if e = writeReport(*reportPath, study); e != nil {
			return e
		}
		fmt.Fprintln(os.Stderr, "Private report:", *reportPath)
		report = summary
	case "estimate":
		study, e := pipeline.EstimatePositions(ctx, *out)
		if e != nil {
			return e
		}
		if e = writeReport(*reportPath, study); e != nil {
			return e
		}
		return json.NewEncoder(os.Stdout).Encode(study.Counts)
	case "position-fields":
		report, err = pipeline.ProbePositionFields(ctx, opt)
	case "evidence-review":
		if *archive == "" || *runtime == "" || *resume || *existing || *base != "" || *cat != "" || (*receipts == "") != (*asOf == "") {
			return fmt.Errorf("evidence-review requires -archive -runtime -out and optionally both -receipts and -as-of")
		}
		var cut time.Time
		if *asOf != "" {
			cut, err = time.Parse(time.RFC3339Nano, *asOf)
			if err != nil {
				return err
			}
		}
		report, err = pipeline.EvidenceReview(ctx, opt, *receipts, cut)
	case "preflight":
		report, err = pipeline.Preflight(ctx, opt)
	case "accept":
		opt.Resume = true
		opt.ExistingOnly = *existing
		report, err = pipeline.Accept(ctx, opt, *receipts)
	case "activate", "rollback":
		if *cat == "" {
			return fmt.Errorf("catalog path required")
		}
		report, err = pipeline.Activate(ctx, *cat, *out, args[0] == "rollback")
	case "replay":
		cut, e := time.Parse(time.RFC3339Nano, *asOf)
		if e != nil {
			return e
		}
		report, err = pipeline.ReplayFile(ctx, *out, *receipts, cut)
	case "build":
		report, err = pipeline.Build(ctx, opt)
	case "audit":
		report, err = pipeline.Audit(ctx, opt)
	case "inspect":
		if *archive != "" || *runtime != "" {
			return fmt.Errorf("inspect only accepts -out; use audit for inputs")
		}
		report, err = pipeline.Inspect(ctx, *out)
	default:
		return fmt.Errorf("unsupported command")
	}
	if err != nil {
		return err
	}
	if *reportPath != "" && !studyMode {
		return writeReport(*reportPath, report)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}
func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "m03audit:", err)
		os.Exit(1)
	}
}

// Keep original UTF-8 bytes even under Windows PowerShell legacy code pages.
func writeReport(path string, report any) error {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(data, '\n'))
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		_ = os.Remove(path)
	}
	return err
}
