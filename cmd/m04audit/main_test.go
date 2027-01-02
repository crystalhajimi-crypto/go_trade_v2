package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNoOutputOnInvalidInput(t *testing.T) {
	old, e := os.Getwd()
	if e != nil {
		t.Fatal(e)
	}
	if e = os.Chdir(t.TempDir()); e != nil {
		t.Fatal(e)
	}
	defer os.Chdir(old)
	args := []string{"-research", "missing.db", "-runtime", "missing-runtime.db", "-reference", "2026-12-29T00:00:00Z", "-report"}
	for _, p := range []string{"outside.json", filepath.Join("audit-output", "bad.json")} {
		if e = run(append(append([]string{}, args...), p)); e == nil {
			t.Fatal("invalid input accepted")
		}
		if _, e = os.Stat(p); !os.IsNotExist(e) {
			t.Fatal("unexpected output", e)
		}
	}
}
