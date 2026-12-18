package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

func TestPlanAndNoSideEffects(t *testing.T) {
	var out, stderr bytes.Buffer
	parent := filepath.Join(t.TempDir(), "absent")
	code := run(context.Background(), []string{"-symbol", "BTCUSDT", "-dataset", "trade_klines", "-start", "2025-01-01", "-end", "2025-01-03", "-temp-parent", parent}, &out, &stderr)
	if code != 0 {
		t.Fatal(code, stderr.String())
	}
	var r market.HistoryReport
	if e := json.Unmarshal(out.Bytes(), &r); e != nil || r.Status != "not_run" || r.Requests != 0 || len(r.Plan) != 2 || len(r.Parts) != 0 {
		t.Fatal(r, e)
	}
	if _, e := os.Stat(parent); !errors.Is(e, os.ErrNotExist) {
		t.Fatal(e)
	}
}
func TestInvalidParametersAndCleanup(t *testing.T) {
	var out, stderr bytes.Buffer
	for _, args := range [][]string{{}, {"-fetch", "-cleanup"}, {"-symbol", "BTCUSDT", "-dataset", "depth", "-start", "2025-01-01", "-end", "2025-01-02"}, {"-cleanup", "-symbol", "BTCUSDT"}} {
		if c := run(context.Background(), args, &out, &stderr); c != 2 {
			t.Fatal(args, c)
		}
	}
	out.Reset()
	stderr.Reset()
	if c := run(context.Background(), []string{"-cleanup", "-temp-parent", t.TempDir()}, &out, &stderr); c != 0 {
		t.Fatal(c, stderr.String())
	}
}

func TestFetchLeaseConflict(t *testing.T) {
	t.Chdir(t.TempDir())
	lease, err := market.AcquireNetworkLease("cache")
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	var out, stderr bytes.Buffer
	parent := filepath.Join(t.TempDir(), "absent")
	if c := run(context.Background(), []string{"-fetch", "-symbol", "BTCUSDT", "-start", "2025-01-01", "-end", "2025-01-02", "-temp-parent", parent}, &out, &stderr); c != 1 {
		t.Fatal(c, stderr.String())
	}
	var r market.HistoryReport
	if err := json.Unmarshal(out.Bytes(), &r); err != nil || r.Status != "failed" || r.Requests != 0 || r.Rows != 0 || r.Reason == "" {
		t.Fatal(err, r)
	}
	if _, err := os.Stat(parent); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("history scratch created before lease", err)
	}
}
