package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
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
