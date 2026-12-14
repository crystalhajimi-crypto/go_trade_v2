package main

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestDBCommands(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "new.db")
	backup := filepath.Join(dir, "backup.db")
	restore := filepath.Join(dir, "restored.db")
	for _, tc := range []struct {
		args []string
		code int
	}{
		{[]string{"db", "check", path}, 1},
		{[]string{"db", "init", path}, 0},
		{[]string{"db", "init", path}, 1},
		{[]string{"db", "check", path}, 0},
		{[]string{"db", "backup", path, backup}, 0},
		{[]string{"db", "restore", backup, restore}, 0},
		{[]string{"db", "check", restore}, 0},
		{[]string{"db", "recover", restore}, 0},
		{[]string{"db", "restore", backup, path}, 1},
		{[]string{"db", "bad", path}, 2},
	} {
		var out, err bytes.Buffer
		if code := run(tc.args, &out, &err, nil); code != tc.code {
			t.Fatalf("%v => %d, expected %d: %s %s", tc.args, code, tc.code, &out, &err)
		}
	}
}
