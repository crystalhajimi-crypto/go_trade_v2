package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	c, e := Load("", nil)
	if e != nil || c != Default() {
		t.Fatal(c, e)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	write := func(s string) {
		t.Helper()
		if e := os.WriteFile(path, []byte(s), 0600); e != nil {
			t.Fatal(e)
		}
	}
	write(`{"mode":"simulation","market_cache_mib":128}`)
	c, e = Load(path, func(k string) (string, bool) { return "256", k == "GOTRADE_MARKET_CACHE_MIB" })
	if e != nil || c.Mode != "simulation" || c.MarketCacheMiB != 256 || c.HistoryTempMiB != 2048 {
		t.Fatal(c, e)
	}
	for _, s := range []string{`null`, `[]`, `{"mode":null}`, `{"Mode":"research"}`, `{"mode":"research","mode":"backtest"}`, `{"mode":"live"}`, `{"market_cache_mib":0}`, `{"market_cache_mib":1.5}`, `{"real_trading_enabled":true}`, `{"persist_market_snapshots":true}`, `{} {}`, `{"bad":1}`, `{`, strings.Repeat(" ", maxConfigBytes+1)} {
		write(s)
		if _, e := Load(path, nil); e == nil {
			t.Errorf("accepted invalid config %q", s[:min(len(s), 100)])
		}
	}
	for _, k := range []string{"GOTRADE_REAL_TRADING_ENABLED", "GOTRADE_PERSIST_MARKET_SNAPSHOTS", "GOTRADE_MARKET_CACHE_MIB", "GOTRADE_MODE"} {
		if _, e := Load("", func(key string) (string, bool) { return "true", key == k }); e == nil {
			t.Errorf("accepted %s", k)
		}
	}
	if _, e := Load(path+".missing", nil); e == nil {
		t.Fatal("missing config accepted")
	}
}
