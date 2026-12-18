package main

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/market"
	"os"
	"strings"
	"testing"
	"time"
)

func TestDryRun(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(context.Background(), nil, &out, &errOut); code != 0 {
		t.Fatal(code, errOut.String())
	}
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if r.Live || r.Status != "not_run" || r.Final.Symbols != 0 || r.Final.Market.Connections != 0 || r.Final.Public.Connections != 0 {
		t.Fatal(r)
	}
}
func TestInvalidDuration(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"-duration", "1s", "-live"}, &out, &errOut); code != 2 {
		t.Fatal(code)
	}
}

func TestL2DryRunAndValidation(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(context.Background(), []string{"-symbols", "BTCUSDT,ETHUSDT", "-stats"}, &out, &errOut); code != 0 {
		t.Fatal(code, errOut.String())
	}
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if r.Live || r.Status != "not_run" || r.L2Final == nil || r.L2Final.RestRequests != 0 || r.L2Final.Connections != 0 || r.L2Final.TargetCount != 0 || len(r.RequestedSymbols) != 2 {
		t.Fatal(r)
	}
	for _, args := range [][]string{{"-stats"}, {"-symbols", "BTCUSDT,BTCUSDT"}, {"-symbols", "BTCUSDT/ETHUSDT"}, {"-symbols", "btcusdt"}} {
		out.Reset()
		errOut.Reset()
		if code := run(context.Background(), args, &out, &errOut); code != 2 {
			t.Fatal(args, code)
		}
	}
}

func TestL3DryRunAndValidation(t *testing.T) {
	var out, stderr bytes.Buffer
	if c := run(context.Background(), []string{"-symbols", "BTCUSDT", "-l3"}, &out, &stderr); c != 0 {
		t.Fatal(c, stderr.String())
	}
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if r.Live || r.Status != "not_run" || r.L2Final != nil || r.L3Final == nil || r.L3Final.RESTRequests != 0 || r.L3Final.Flow.Connections != 0 || r.L3Final.Depth.Connections != 0 || r.L3Final.TargetCount != 0 || r.Final.ReservedBytes != 13<<20 {
		t.Fatal(r)
	}
	for _, args := range [][]string{{"-l3"}, {"-l3", "-symbols", "BTCUSDT", "-stats"}, {"-l3", "-symbols", "A,B,C,D,E"}} {
		out.Reset()
		stderr.Reset()
		if c := run(context.Background(), args, &out, &stderr); c != 2 {
			t.Fatal(args, c, stderr.String())
		}
	}
}

func TestIntegratedDryRunAndValidation(t *testing.T) {
	var out, stderr bytes.Buffer
	t.Chdir(t.TempDir())
	if code := run(context.Background(), []string{"-symbols", "BTCUSDT", "-integrated", "-stats"}, &out, &stderr); code != 0 {
		t.Fatal(code, stderr.String())
	}
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if r.Status != "not_run" || !r.RequestedIntegrated || !r.RequestedL3 || r.L2Final == nil || r.L3Final == nil || r.Final.ReservedBytes != 22<<20 || r.Observation.Samples != 0 || r.Observation.StartedAt != nil || stderr.Len() != 0 {
		t.Fatal(r, stderr.String())
	}
	if _, err := os.Stat("cache"); !os.IsNotExist(err) {
		t.Fatal("dry run created cache", err)
	}
	for _, args := range [][]string{{"-integrated"}, {"-integrated", "-l3", "-symbols", "BTCUSDT"}, {"-integrated", "-symbols", "A,B,C,D,E"}, {"-heartbeat", "500ms"}, {"-heartbeat", "2h"}} {
		out.Reset()
		stderr.Reset()
		if c := run(context.Background(), args, &out, &stderr); c != 2 {
			t.Fatal(args, c, stderr.String())
		}
	}
}

func TestLiveLeaseConflictBeforeNetwork(t *testing.T) {
	t.Chdir(t.TempDir())
	lease, err := market.AcquireNetworkLease("cache")
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	var out, stderr bytes.Buffer
	if c := run(context.Background(), []string{"-live", "-symbols", "BTCUSDT", "-integrated"}, &out, &stderr); c != 1 {
		t.Fatal(c, stderr.String())
	}
	var r report
	if err := json.Unmarshal(out.Bytes(), &r); err != nil {
		t.Fatal(err)
	}
	if r.Status != "failed" || r.Observation.StartedAt != nil || r.Final.Market.Connections != 0 || r.Final.Public.Connections != 0 || r.Error == "" {
		t.Fatal(r)
	}
}

func TestNoSamplesIsNotSuccessAndHeartbeatIsSeparate(t *testing.T) {
	e, err := market.NewEngine(domain.RealClock{}, 512)
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	r := report{Live: true}
	code := observe(context.Background(), time.Second, 0, e, nil, nil, &r, &stderr, func(ctx context.Context) error { <-ctx.Done(); return nil })
	if code != 1 || r.Status != "observation_incomplete" || r.Observation.Termination != "duration_elapsed" || !r.Observation.ShutdownClean || r.Observation.CompleteSamples != 0 || r.Observation.FinishedAt == nil || !strings.Contains(stderr.String(), "marketengine started:") {
		t.Fatal(code, r, stderr.String())
	}
}

func TestObservedRequiresExactTargets(t *testing.T) {
	s := &market.L2Status{Connected: true, Targets: []market.L2TargetStatus{{Symbol: "ETHUSDT", WSRows: 1, BackfillRows: 1, RecentComplete: map[string]int{"1m": 1}}}}
	if l2Observed(s, []string{"BTCUSDT"}, false) || !l2Observed(s, []string{"ETHUSDT"}, false) {
		t.Fatal(s)
	}
	s.Connected = false
	if l2Observed(s, []string{"ETHUSDT"}, false) {
		t.Fatal("disconnected status passed")
	}
}
