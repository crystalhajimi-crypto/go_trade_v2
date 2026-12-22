package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
)

func TestCLIPlan(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"-scope", "ws", "-only", "mark_stream"}, &stdout, &stderr); code != 0 {
		t.Fatalf("code %d: %s", code, stderr.String())
	}
	var report market.Report
	if e := json.Unmarshal(stdout.Bytes(), &report); e != nil || report.Live || len(report.Results) != 1 || report.Results[0].Status != "not_run" {
		t.Fatalf("%+v %v", report, e)
	}
}
func TestCLIBadArguments(t *testing.T) {
	for _, args := range [][]string{{"-scope", "private"}, {"-window", "45s"}, {"-symbol", "btc"}, {"-only", "unknown"}, {"unexpected"}} {
		var out, err bytes.Buffer
		if code := run(context.Background(), args, &out, &err); code != 2 {
			t.Fatalf("%v = %d", args, code)
		}
	}
}

func TestLiveProbeLeaseConflict(t *testing.T) {
	t.Chdir(t.TempDir())
	lease, err := market.AcquireNetworkLease("cache")
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	var out, stderr bytes.Buffer
	if code := run(context.Background(), []string{"-live", "-only", "server_time"}, &out, &stderr); code != 1 || out.Len() != 0 || !strings.Contains(stderr.String(), "lease busy") {
		t.Fatal(code, out.String(), stderr.String())
	}
}
