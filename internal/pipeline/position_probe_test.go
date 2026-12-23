package pipeline

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPositionProbe(t *testing.T) {
	o := completeSample(t, t.TempDir())
	p, e := ProbePositionFields(t.Context(), o)
	if e != nil {
		t.Fatal(e)
	}
	if p["runtime/binance_copy/order"].Rows != 3 || p["runtime/911quant/event"].Signals["pair_candidate_open"] != 1 || p["archive/binance_copy/order"] == nil {
		t.Fatal(p)
	}
	p.add("runtime", "binance_copy", "position", map[string]any{"side": "Short", "secretID": "private_value", "closedVolume": "1250", "maxOpenInterest": "850"})
	g := p["runtime/binance_copy/position"]
	if g.Signals["side_SHORT"] != 1 || g.Signals["numeric_snapshot_qty"] != 0 {
		t.Fatal(g)
	}
	b, _ := json.Marshal(p)
	if strings.Contains(string(b), "private_value") {
		t.Fatal("value exposed")
	}
}
