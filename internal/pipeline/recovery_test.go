package pipeline

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func pair(t *testing.T, dir string) Options {
	a := filepath.Join(dir, "a.db")
	r := filepath.Join(dir, "r.db")
	raw := []byte(`{"symbol":"BTCUSDT","market":"UM","contractType":"PERPETUAL","side":"SELL","positionSide":"BOTH","quantityUnit":"BTC","executedQty":"5","avgPrice":"3.01","totalPnl":"-1.004","pnlCurrency":"USDT","orderTime":1700000000000,"orderUpdateTime":1700000000001}`)
	seed := makeArchive(t, a, raw)
	makeRuntime(t, r, seed, raw, false)
	return Options{Archive: a, Runtime: r, Output: filepath.Join(dir, "result.db"), Resume: true, batch: 1}
}
func TestProcessRecovery(t *testing.T) {
	if dir := os.Getenv("M03_CRASH_FIXTURE"); dir != "" {
		o := Options{Archive: filepath.Join(dir, "a.db"), Runtime: filepath.Join(dir, "r.db"), Output: filepath.Join(dir, "result.db"), Resume: true, batch: 1}
		o.hook = func(c cursor) error {
			if c.phase == "evidence" && c.done == 1 {
				os.Exit(63)
			}
			return nil
		}
		_, e := Build(t.Context(), o)
		t.Fatal("failed to reach crash point", e)
	}
	dir := t.TempDir()
	o := pair(t, dir)
	cmd := exec.Command(os.Args[0], "-test.run=^TestProcessRecovery$")
	cmd.Env = append(os.Environ(), "M03_CRASH_FIXTURE="+dir)
	err := cmd.Run()
	var code *exec.ExitError
	if !errors.As(err, &code) || code.ExitCode() != 63 {
		t.Fatal(err)
	}
	if _, err = os.Stat(o.Output); !os.IsNotExist(err) {
		t.Fatal("partial visible")
	}
	wrong := o
	wrong.Runtime = ""
	if _, err = Build(t.Context(), wrong); err == nil {
		t.Fatal("different inputs resumed")
	}
	var log bytes.Buffer
	o.Progress = &log
	r, err := Build(t.Context(), o)
	if err != nil || !strings.Contains(log.String(), "resuming evidence rows=1") || r.Counts["order"] != 1 || r.Counts["movement"] != 1 || r.Counts["balance_fact"] != 1 {
		t.Fatal(err, log.String(), r)
	}
	a, err := Audit(t.Context(), o)
	if err != nil || !a.RebuildVerified {
		t.Fatal(err)
	}
	if _, err = Audit(t.Context(), wrong); err == nil {
		t.Fatal("verified wrong inputs")
	}
}
func TestCheckpointPhases(t *testing.T) {
	for _, phase := range []string{"revisions", "runtime", "derive", "digest"} {
		t.Run(phase, func(t *testing.T) {
			o := pair(t, t.TempDir())
			o.hook = func(c cursor) error {
				if c.phase == phase && (c.done > 0 || phase == "digest") {
					return context.Canceled
				}
				return nil
			}
			if _, e := Build(t.Context(), o); !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
			o.hook = nil
			if _, e := Build(t.Context(), o); e != nil {
				t.Fatal(e)
			}
			if _, e := Audit(t.Context(), o); e != nil {
				t.Fatal(e)
			}
		})
	}
}
func TestIncrementalPartition(t *testing.T) {
	dir := t.TempDir()
	o := pair(t, dir)
	first := o
	first.Runtime = ""
	first.Output = filepath.Join(dir, "base.db")
	if _, e := Build(t.Context(), first); e != nil {
		t.Fatal(e)
	}
	o.Base = first.Output
	if _, e := Build(t.Context(), o); e != nil {
		t.Fatal(e)
	}
	if _, e := Audit(t.Context(), o); e != nil {
		t.Fatal(e)
	}
}
