// m03audit builds and audits immutable retrospective M03 publications.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/pipeline"
)

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: m03audit build|audit|inspect -archive <snapshot> -runtime <snapshot> -out <new publication.db>")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	archive := fs.String("archive", "", "static M01 compact format-2 snapshot")
	runtime := fs.String("runtime", "", "static M01 runtime-v2 backup")
	out := fs.String("out", "", "M03 publication path (build requires new file)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if *out == "" || fs.NArg() != 0 {
		return fmt.Errorf("explicit output path required")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	opt := pipeline.Options{Archive: *archive, Runtime: *runtime, Output: *out, Progress: os.Stderr}
	var report pipeline.Report
	var err error
	switch args[0] {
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
