package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/config"
)

const version = "0.3.0-dev"

func run(args []string, stdout, stderr io.Writer, lookup func(string) (string, bool)) int {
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
	fmt.Fprintln(stdout, "GoTrade V2: foundation only; no collectors, storage or trading enabled.")
	flags.PrintDefaults()
	return 0
}
func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, os.LookupEnv)) }
