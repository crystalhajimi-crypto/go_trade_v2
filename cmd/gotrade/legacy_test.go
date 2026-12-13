package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/storage"
)

func TestLegacyCLI(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "fixture.db")
	var out, stderr bytes.Buffer
	if code := run([]string{"db", "init", p}, &out, &stderr, nil); code != 0 {
		t.Fatal(code, stderr.String())
	}
	for _, tc := range []struct {
		args []string
		code int
	}{
		{[]string{"legacy", "audit", p}, 0},
		{[]string{"legacy", "backup", p, filepath.Join(dir, "copy.db")}, 0},
		{[]string{"legacy", "verify", p, filepath.Join(dir, "copy.db")}, 0},
		{[]string{"legacy", "map", p}, 1},
		{[]string{"legacy", "audit", filepath.Join(dir, "missing.db")}, 1},
		{[]string{"legacy", "backup", p, p}, 1},
		{[]string{"legacy", "bad", p}, 2},
	} {
		out.Reset()
		stderr.Reset()
		if got := run(tc.args, &out, &stderr, nil); got != tc.code {
			t.Fatalf("%v: %d %s %s", tc.args, got, out.String(), stderr.String())
		}
		if tc.args[1] == "audit" && tc.code == 0 && !strings.Contains(out.String(), "IntegrityOK") {
			t.Fatal("missing audit JSON")
		}
	}
	if storage.SchemaVersion != 1 {
		t.Fatal("unexpected schema change")
	}
}
