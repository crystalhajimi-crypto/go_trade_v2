package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

// Config contains only non-secret bootstrap settings; budgets are declarations, not enforced allocators.
type Config struct {
	Mode                   string `json:"mode"`
	MarketCacheMiB         int64  `json:"market_cache_mib"`
	HistoryTempMiB         int64  `json:"history_temp_mib"`
	PersistMarketSnapshots bool   `json:"persist_market_snapshots"`
	RealTradingEnabled     bool   `json:"real_trading_enabled"`
}

func Default() Config { return Config{Mode: "research", MarketCacheMiB: 512, HistoryTempMiB: 2048} }
func (c Config) Validate() error {
	if c.Mode != "research" && c.Mode != "backtest" && c.Mode != "simulation" {
		return fmt.Errorf("unsupported mode")
	}
	if c.MarketCacheMiB <= 0 || c.HistoryTempMiB <= 0 || c.MarketCacheMiB > 1<<30 || c.HistoryTempMiB > 1<<30 {
		return fmt.Errorf("invalid resource budget")
	}
	if c.RealTradingEnabled || c.PersistMarketSnapshots {
		return fmt.Errorf("real trading and continuous market snapshots are not supported")
	}
	return nil
}

const maxConfigBytes = 1 << 20

// Load applies defaults, strict JSON file, then explicit GOTRADE_* environment overrides.
func Load(path string, lookup func(string) (string, bool)) (Config, error) {
	c := Default()
	if path != "" {
		f, err := os.Open(path)
		if err != nil {
			return Config{}, err
		}
		defer f.Close()
		b, err := io.ReadAll(io.LimitReader(f, maxConfigBytes+1))
		if err != nil {
			return Config{}, err
		}
		if len(b) > maxConfigBytes {
			return Config{}, fmt.Errorf("config too large")
		}
		// Decode fields individually to reject duplicate keys, nulls and misspellings.
		dec := json.NewDecoder(bytes.NewReader(b))
		tok, err := dec.Token()
		if err != nil || tok != json.Delim('{') {
			return Config{}, fmt.Errorf("config must be a JSON object")
		}
		seen := map[string]bool{}
		fields := map[string]any{"mode": &c.Mode, "market_cache_mib": &c.MarketCacheMiB, "history_temp_mib": &c.HistoryTempMiB, "persist_market_snapshots": &c.PersistMarketSnapshots, "real_trading_enabled": &c.RealTradingEnabled}
		for dec.More() {
			key, err := dec.Token()
			if err != nil {
				return Config{}, err
			}
			k, ok := key.(string)
			target, exists := fields[k]
			if !ok || !exists || seen[k] {
				return Config{}, fmt.Errorf("unknown or duplicate config key %q", k)
			}
			seen[k] = true
			var raw json.RawMessage
			if err := dec.Decode(&raw); err != nil {
				return Config{}, err
			}
			if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
				return Config{}, fmt.Errorf("null config field %q", k)
			}
			if err := json.Unmarshal(raw, target); err != nil {
				return Config{}, err
			}
		}
		if _, err := dec.Token(); err != nil {
			return Config{}, err
		}
		if _, err := dec.Token(); err != io.EOF {
			return Config{}, fmt.Errorf("trailing config data")
		}
	}
	// Reject unsafe file settings even if an environment override would mask them.
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	if lookup != nil {
		if v, ok := lookup("GOTRADE_MODE"); ok {
			c.Mode = v
		}
		for _, p := range []struct {
			k string
			v *int64
		}{{"GOTRADE_MARKET_CACHE_MIB", &c.MarketCacheMiB}, {"GOTRADE_HISTORY_TEMP_MIB", &c.HistoryTempMiB}} {
			if v, ok := lookup(p.k); ok {
				n, e := strconv.ParseInt(v, 10, 64)
				if e != nil {
					return Config{}, fmt.Errorf("invalid %s", p.k)
				}
				*p.v = n
			}
		}
		for _, p := range []struct {
			k string
			v *bool
		}{{"GOTRADE_REAL_TRADING_ENABLED", &c.RealTradingEnabled}, {"GOTRADE_PERSIST_MARKET_SNAPSHOTS", &c.PersistMarketSnapshots}} {
			if v, ok := lookup(p.k); ok {
				switch strings.ToLower(v) {
				case "true":
					*p.v = true
				case "false":
					*p.v = false
				default:
					return Config{}, fmt.Errorf("invalid %s", p.k)
				}
			}
		}
	}
	if err := c.Validate(); err != nil {
		return Config{}, err
	}
	return c, nil
}
