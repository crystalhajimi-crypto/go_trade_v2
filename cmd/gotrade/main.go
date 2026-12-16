package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/config"
)

const version = "0.7.0-dev"

func run(args []string, stdout, stderr io.Writer, lookup func(string) (string, bool)) int {
	return runContext(context.Background(), args, stdout, stderr, lookup)
}

func runContext(ctx context.Context, args []string, stdout, stderr io.Writer, lookup func(string) (string, bool)) int {
	if len(args) > 0 && args[0] == "m01" {
		return runM01(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "legacy" {
		return runLegacy(ctx, args[1:], stdout, stderr)
	}
	if len(args) > 0 && args[0] == "db" {
		return runDB(ctx, args[1:], stdout, stderr)
	}
	flags := flag.NewFlagSet("gotrade", flag.ContinueOnError)
	flags.SetOutput(stderr)
	showVersion := flags.Bool("version", false, "print GoTrade version")
	check := flags.Bool("check-config", false, "validate configuration without starting services")
	path := flags.String("config", "", "path to non-secret JSON configuration")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || (*showVersion && (*check || *path != "")) {
		fmt.Fprintln(stderr, "invalid arguments")
		return 2
	}
	if *showVersion {
		fmt.Fprintln(stdout, "GoTrade", version)
		return 0
	}
	cfg, err := config.Load(*path, lookup)
	if err != nil {
		fmt.Fprintf(stderr, "configuration invalid: %v\n", err)
		return 1
	}
	if *check {
		fmt.Fprintf(stdout, "configuration valid: mode=%s (budgets declared, not enforced)\n", cfg.Mode)
		return 0
	}
	fmt.Fprintln(stdout, "GoTrade V2: foundation only; no collectors or trading enabled; use db for explicit storage commands.")
	flags.PrintDefaults()
	return 0
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := runContext(ctx, os.Args[1:], os.Stdout, os.Stderr, os.LookupEnv)
	stop()
	os.Exit(code)
}
