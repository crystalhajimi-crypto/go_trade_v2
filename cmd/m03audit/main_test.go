package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"unicode/utf8"
)

func TestReportUTF8(t *testing.T) {
	p := filepath.Join(t.TempDir(), "报告 1.json")
	type sample struct{ Unit string }
	want := sample{"币"}
	if err := writeReport(p, want); err != nil {
		t.Fatal(err)
	}
	if err := writeReport(p, sample{"wrong"}); err == nil {
		t.Fatal("report overwritten")
	}
	data, err := os.ReadFile(p)
	var got sample
	if err != nil || !utf8.Valid(data) || json.Unmarshal(data, &got) != nil || got != want {
		t.Fatal(err, string(data))
	}
}
