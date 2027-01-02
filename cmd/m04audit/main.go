// m04audit generates an unpublished, private M04 retrospective report.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/traderresearch"
)

func run(args []string) error {
	fs := flag.NewFlagSet("m04audit", flag.ContinueOnError)
	research := fs.String("research", "", "existing frozen M03 research.db (pair required)")
	runtime := fs.String("runtime", "", "matching frozen M01 runtime backup")
	out := fs.String("report", "", "new private JSON path, under audit-output")
	ref := fs.String("reference", "", "RFC3339 retrospective window reference, not availability")
	if e := fs.Parse(args); e != nil {
		return e
	}
	at, e := time.Parse(time.RFC3339Nano, *ref)
	if e != nil || *research == "" || *runtime == "" || *out == "" || fs.NArg() != 0 {
		return fmt.Errorf("require -research -runtime -reference -report")
	}
	// Restrict output to ignored audit-output to avoid committing private IDs.
	root, e := filepath.Abs("audit-output")
	if e != nil {
		return e
	}
	dest, e := filepath.Abs(*out)
	if e != nil {
		return e
	}
	rel, e := filepath.Rel(root, dest)
	if e != nil || rel == "." || rel == ".." || filepath.IsAbs(rel) || len(rel) > 3 && rel[:3] == ".."+string(os.PathSeparator) {
		return fmt.Errorf("report must be within audit-output")
	}
	if filepath.Ext(dest) != ".json" {
		return fmt.Errorf("report suffix must be .json")
	}
	if _, e = os.Lstat(dest); !os.IsNotExist(e) {
		return fmt.Errorf("report path exists or unavailable")
	}
	if e = os.MkdirAll(filepath.Dir(dest), 0700); e != nil {
		return e
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	go func() {
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case t := <-tick.C:
				fmt.Fprintln(os.Stderr, "M04 running", t.UTC().Format(time.RFC3339))
			}
		}
	}()
	r, e := traderresearch.Run(ctx, *research, *runtime, at, os.Stderr)
	if e != nil {
		return e
	}
	tmp, e := os.CreateTemp(filepath.Dir(dest), ".m04-*.tmp")
	if e != nil {
		return e
	}
	defer os.Remove(tmp.Name())
	enc := json.NewEncoder(tmp)
	enc.SetIndent("", "  ")
	e = enc.Encode(r)
	if e == nil {
		e = tmp.Sync()
	}
	if c := tmp.Close(); e == nil {
		e = c
	}
	if e != nil {
		return e
	}
	if e = os.Link(tmp.Name(), dest); e != nil {
		return e
	}
	// Anonymous aggregate only; detailed trader/portfolio identifiers are private.
	type day struct {
		Cutoff                      time.Time
		Initial, Screened, Selected int
		Status                      string
	}
	days := []day{}
	for _, d := range r.Daily {
		days = append(days, day{d.CutoffUTC, d.Top100, len(d.Screened), len(d.Top10), d.Status})
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"version": r.Version, "m03_position_version": r.M03PositionVersion, "m03_follower_version": r.M03FollowerVersion, "publication": r.Publication, "digest": r.Digest, "status": r.Status, "profiles": len(r.Profiles), "batches": len(r.Batches), "days": days, "decision_eligible": r.DecisionEligible, "real_acceptance": r.RealAcceptance})
}
func main() {
	if e := run(os.Args[1:]); e != nil {
		fmt.Fprintln(os.Stderr, "m04audit:", e)
		os.Exit(1)
	}
}
