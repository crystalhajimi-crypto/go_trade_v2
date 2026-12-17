package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestRun(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{{[]string{"-version"}, 0, version}, {[]string{"-check-config"}, 0, "configuration valid"}, {nil, 0, "foundation only"}, {[]string{"-help"}, 0, ""}, {[]string{"-bad"}, 2, ""}, {[]string{"extra"}, 2, ""}, {[]string{"-version", "-check-config"}, 2, ""}} {
		var out, err bytes.Buffer
		if code := run(tc.args, &out, &err, nil); code != tc.code || !strings.Contains(out.String(), tc.out) {
			t.Fatalf("%v => %d %s %s", tc.args, code, &out, &err)
		}
	}
	var out, err bytes.Buffer
	if run([]string{"-check-config"}, &out, &err, func(k string) (string, bool) { return "true", k == "GOTRADE_REAL_TRADING_ENABLED" }) != 1 {
		t.Fatal("unsafe configuration accepted")
	}
}

func TestM01DeepRequiresExplicitLiveAndValidArguments(t *testing.T) {
	for _, args := range [][]string{
		{"m01", "deep-tick", "does-not-exist.db", "binance_copy"},
		{"m01", "dispatch", "does-not-exist.db", "binance_copy", "5", "3"},
		{"m01", "worker", "does-not-exist.db", "911quant", "5", "3", "1h"},
		{"m01", "takeover-source", "does-not-exist.db", "old", "911quant"},
		{"m01", "deep-enqueue", "does-not-exist.db", "id", "binance_copy", "subject", "orders"},
	} {
		var out, err bytes.Buffer
		if code := run(args, &out, &err, nil); code != 1 || strings.Contains(err.String(), "not an M01 runtime database") {
			t.Fatalf("%v code=%d: %s", args, code, err.String())
		}
	}
	var out, err bytes.Buffer
	if code := run([]string{"m01", "-help"}, &out, &err, nil); code != 0 || !strings.Contains(out.String(), "m01 worker") || !strings.Contains(out.String(), "deep-audit") {
		t.Fatal(code, out.String(), err.String())
	}
}
