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
