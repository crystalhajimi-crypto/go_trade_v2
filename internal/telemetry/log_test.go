package telemetry

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "system.log")
	l, err := Open(path, 1024)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 40; i++ {
		l.Logger().Info("task", "id", i, "detail", strings.Repeat("x", 120))
	}
	if _, err := l.Write([]byte(strings.Repeat("x", 1025))); err == nil {
		t.Fatal("oversize record accepted")
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Write([]byte("closed")); err == nil {
		t.Fatal("write after close")
	}
	for _, p := range []string{path, path + ".1"} {
		f, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		st, err := f.Stat()
		if err != nil || st.Size() > 1024 {
			f.Close()
			t.Fatal(st, err)
		}
		scan := bufio.NewScanner(f)
		for scan.Scan() {
			if !json.Valid(scan.Bytes()) {
				f.Close()
				t.Fatal("invalid JSON log")
			}
		}
		err = scan.Err()
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
}
