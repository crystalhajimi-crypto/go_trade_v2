package collector

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const (
	hourMS        = int64(3600000)
	maxGuardBytes = 4 << 20
)

type guardConfig struct {
	IntervalSeconds int `json:"interval_seconds"`
	HourlyLimit     int `json:"hourly_limit"`
}

type oldConfig struct {
	guardConfig
	Radar     *guardConfig              `json:"911quant"`
	Binance   *guardConfig              `json:"binance"`
	Endpoints map[string]map[string]int `json:"endpoint_hourly_limits"`
}

type oldGuard struct {
	Requests          []int64            `json:"requests_ms"`
	EndpointRequests  map[string][]int64 `json:"endpoint_requests_ms"`
	EndpointSince     int64              `json:"endpoint_since_ms"`
	RiskRequests      []int64            `json:"risk_requests_ms"`
	BlockUntil        int64              `json:"block_until_ms"`
	BlockReason       string             `json:"block_reason"`
	Failures          int                `json:"failures"`
	TransportFailures int                `json:"transport_failures"`
}

type ownerFile struct {
	Instance    string
	RuntimePath string
}

func statePath(root string) string {
	return filepath.Join(root, "data", "collection_guard.json")
}

func configPath(root string) string {
	return filepath.Join(root, "configs", "collection.guard.json")
}

func lockPath(root string) string {
	return filepath.Join(root, "data", "collection_guard.lock")
}

func sourceStatePath(root, source string) string {
	if source == Radar {
		return filepath.Join(root, "data", "collection_guard_911quant.json")
	}
	return statePath(root)
}
func sourceLockPath(root, source string) string {
	if source == Radar {
		return filepath.Join(root, "data", "collection_guard_911quant.lock")
	}
	return lockPath(root)
}

func readRegular(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxBytes {
		return nil, fmt.Errorf("not a bounded regular file: %s", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil || int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("invalid file size or read: %s", path)
	}
	return raw, nil
}

// JSON decoding of Go structs is case-insensitive; reject ambiguous keys
// at every object level of the guard documents, including endpoint budgets.
func guardObject(raw []byte, depth int) error {
	if depth > 8 {
		return fmt.Errorf("guard JSON nesting too deep")
	}
	m, err := uniqueObject(raw)
	if err != nil {
		return err
	}
	for k, v := range m {
		if k != strings.ToLower(k) {
			return fmt.Errorf("noncanonical guard key")
		}
		v = bytes.TrimSpace(v)
		if len(v) > 0 && v[0] == '{' {
			if err := guardObject(v, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func parseOldGuard(configRaw, stateRaw []byte, now int64) (guardConfig, int, oldGuard, error) {
	return parseSourceGuard(configRaw, stateRaw, now, Binance)
}

func parseSourceGuard(configRaw, stateRaw []byte, now int64, source string) (guardConfig, int, oldGuard, error) {
	var cfg oldConfig
	var st oldGuard
	if err := guardObject(configRaw, 0); err != nil {
		return guardConfig{}, 0, st, err
	}
	dec := json.NewDecoder(bytes.NewReader(configRaw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return guardConfig{}, 0, st, err
	}
	c := cfg.guardConfig
	if cfg.Binance != nil {
		c = *cfg.Binance
	}
	family := "binance"
	if source == Radar {
		if cfg.Radar == nil {
			return c, 0, st, fmt.Errorf("explicit 911quant guard config required")
		}
		c = *cfg.Radar
		family = Radar
	}
	if c.IntervalSeconds < 5 || c.IntervalSeconds > 3600 || c.HourlyLimit < 1 || c.HourlyLimit > 500 {
		return c, 0, st, fmt.Errorf("unknown/invalid legacy source guard settings")
	}
	endpointLimit := c.HourlyLimit
	for name, limit := range cfg.Endpoints[family] {
		if name == "" || limit < 1 || limit > 500 {
			return c, 0, st, fmt.Errorf("invalid legacy endpoint budget")
		}
		if name == Ranking && source == Binance {
			endpointLimit = min(endpointLimit, limit)
		}
	}
	if err := guardObject(stateRaw, 0); err != nil {
		return c, 0, st, err
	}
	dec = json.NewDecoder(bytes.NewReader(stateRaw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&st); err != nil {
		return c, 0, st, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(stateRaw, &fields); err != nil {
		return c, 0, st, err
	}
	for _, field := range []string{"requests_ms", "block_until_ms", "block_reason", "failures"} {
		if value, present := fields[field]; !present || (field != "requests_ms" && bytes.Equal(bytes.TrimSpace(value), []byte("null"))) {
			return c, 0, st, fmt.Errorf("missing legacy guard field %s", field)
		}
	}
	if st.BlockUntil < 0 || st.Failures < 0 || st.TransportFailures < 0 ||
		st.TransportFailures > st.Failures || st.EndpointSince < 0 || st.EndpointSince > now {
		return c, 0, st, fmt.Errorf("invalid legacy guard state")
	}
	history := make(map[int64]int)
	validate := func(times []int64, subset bool) error {
		var previous int64
		counts := make(map[int64]int)
		for _, at := range times {
			if at <= 0 || at > now || at < previous {
				return fmt.Errorf("legacy request timestamps unordered or future")
			}
			previous = at
			if at > now-hourMS {
				counts[at]++
			}
		}
		for at, n := range counts {
			if subset && n > history[at] {
				return fmt.Errorf("legacy endpoint history not reconciled to source history")
			}
			if !subset {
				history[at] = n
			}
		}
		return nil
	}
	if err := validate(st.Requests, false); err != nil {
		return c, 0, st, err
	}
	for _, times := range st.EndpointRequests {
		if err := validate(times, true); err != nil {
			return c, 0, st, err
		}
	}
	if err := validate(st.RiskRequests, true); err != nil {
		return c, 0, st, err
	}
	return c, endpointLimit, st, nil
}

func writeSynced(path string, raw []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	return errors.Join(err, closeErr)
}

// Takeover requires the operator to stop all old writers. It refuses an
// existing sentinel, missing or ambiguous history, or unknown clock. The
// retained marker is deliberately NOT the old owner-v2 marker: the audited
// legacy guard rejects it instead of deleting it. Never remove a preexisting
// old lock or claim compatibility with arbitrary old versions.
func (s *Store) Takeover(ctx context.Context, root string, oldStopped bool) error {
	return s.TakeoverSource(ctx, root, Binance, oldStopped)
}

func (s *Store) TakeoverSource(ctx context.Context, root, source string, oldStopped bool) error {
	if source != Binance && source != Radar {
		return fmt.Errorf("unknown source")
	}

	if !oldStopped {
		return fmt.Errorf("%w: explicitly confirm all old writers stopped", ErrBlocked)
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	abs, err = filepath.EvalSymlinks(abs)
	if err != nil {
		return err
	}
	// Check availability before creating the permanent exclusion marker.
	var existing int
	if err := s.db.Query(ctx, func(c *sql.Conn) error {
		return c.QueryRowContext(ctx, "SELECT count(*) FROM m01_guard WHERE source=?", source).Scan(&existing)
	}); err != nil {
		return err
	}
	if existing != 0 {
		return fmt.Errorf("%w: takeover already recorded", ErrConflict)
	}
	cfgRaw, err := readRegular(configPath(abs), maxGuardBytes)
	if err != nil {
		return err
	}
	oldRaw, err := readRegular(sourceStatePath(abs, source), maxGuardBytes)
	if err != nil {
		return err
	}
	if _, _, _, err := parseSourceGuard(cfgRaw, oldRaw, s.clock.Now().UnixMilli(), source); err != nil {
		return err
	}
	lock := sourceLockPath(abs, source)
	if err := os.Mkdir(lock, 0700); err != nil {
		return fmt.Errorf("%w: old guard sentinel exists or cannot be acquired: %v", ErrBlocked, err)
	}
	// A crash at any later boundary leaves a protective sentinel and no
	// permission to send; no automatic deletion/recovery of unknown locks.
	owner, _ := json.Marshal(ownerFile{Instance: s.instance, RuntimePath: s.path})
	if err := writeSynced(filepath.Join(lock, "gotrade-v2-owner.json"), owner); err != nil {
		return err
	}
	// Read after exclusion: an old writer may have changed history before
	// we acquired the sentinel. Preserve the latest exact bytes.
	cfg2, err := readRegular(configPath(abs), maxGuardBytes)
	if err != nil {
		return err
	}
	old2, err := readRegular(sourceStatePath(abs, source), maxGuardBytes)
	if err != nil {
		return err
	}
	if !bytes.Equal(cfgRaw, cfg2) || !bytes.Equal(oldRaw, old2) {
		return fmt.Errorf("%w: old guard changed during takeover; preserve sentinel for review", ErrBlocked)
	}
	now := s.clock.Now().UnixMilli()
	cfg, endpoint, old, err := parseSourceGuard(cfg2, old2, now, source)
	if err != nil {
		return err
	}
	seal, err := randomID()
	if err != nil {
		return err
	}
	if err := writeSynced(filepath.Join(lock, "gotrade-v2-seal"), []byte(seal)); err != nil {
		return err
	}
	return s.db.Write(ctx, func(tx *sql.Tx) error {
		blocked := old.BlockReason != "" && old.BlockUntil == 0
		blockUntil := old.BlockUntil
		if old.Failures >= 3 && old.BlockReason == "" {
			blockUntil = max(blockUntil, now+hourMS)
		}
		// A known, nonempty durable history can be adopted directly. An empty
		// history is more ambiguous; conservatively wait a full rolling window.
		ready := now
		if len(old.Requests) == 0 {
			ready += hourMS
		}
		reserve := 0
		if source == Binance {
			reserve = min(cfg.HourlyLimit, Pages+6)
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO m01_guard
(source,root,state_hash,config_hash,legacy_state,legacy_config,min_interval_ms,hourly_limit,endpoint_limit,
ranking_reserve,ready_ms,last_clock_ms,block_until_ms,blocked,failures,seal)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, source, abs, digest(old2), digest(cfg2), old2, cfg2,
			int64(cfg.IntervalSeconds)*1000, cfg.HourlyLimit, endpoint, reserve,
			ready, now, blockUntil, blocked, old.Failures, seal)
		if err != nil {
			return err
		}
		for i, at := range old.Requests {
			id := fmt.Sprintf("legacy:%06d:%d", i, at)
			if source == Radar {
				id = "radar:" + id
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO m01_request(id,source,endpoint,at_ms,outcome) VALUES(?,?,?,?,'legacy')", id, source, "legacy", at); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) verifyHandoff(g guard) error {
	lock := sourceLockPath(g.root, g.source)
	info, err := os.Lstat(lock)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: exclusion marker missing", ErrBlocked)
	}
	raw, err := readRegular(filepath.Join(lock, "gotrade-v2-owner.json"), 4096)
	if err != nil {
		return err
	}
	var owner ownerFile
	if err := json.Unmarshal(raw, &owner); err != nil || owner.Instance != s.instance || owner.RuntimePath != s.path {
		return fmt.Errorf("%w: wrong runtime path or instance", ErrBlocked)
	}
	seal, err := readRegular(filepath.Join(lock, "gotrade-v2-seal"), 1024)
	if err != nil || string(seal) != g.seal {
		return fmt.Errorf("%w: reservation seal mismatch; reconcile backup or interrupted handoff", ErrBlocked)
	}
	files, err := os.ReadDir(lock)
	if err != nil {
		return err
	}
	names := make([]string, 0, len(files))
	for _, f := range files {
		names = append(names, f.Name())
	}
	sort.Strings(names)
	if len(names) != 2 || names[0] != "gotrade-v2-owner.json" || names[1] != "gotrade-v2-seal" {
		return fmt.Errorf("%w: unexpected exclusion marker contents", ErrBlocked)
	}
	cfg, err := readRegular(configPath(g.root), maxGuardBytes)
	if err != nil || digest(cfg) != g.configHash {
		return fmt.Errorf("%w: old config changed", ErrBlocked)
	}
	state, err := readRegular(sourceStatePath(g.root, g.source), maxGuardBytes)
	if err != nil || digest(state) != g.stateHash {
		return fmt.Errorf("%w: old state changed", ErrBlocked)
	}
	return nil
}

// Publish the external reservation seal after committing the durable debit and
// BEFORE any HTTP request. A crash between the two is intentionally blocked,
// including an older restored DB at the same path. No debit is refunded.
func (s *Store) publishSeal(g guard, next string) error {
	if err := s.verifyHandoff(g); err != nil {
		return err
	}
	dir := sourceLockPath(g.root, g.source)
	p := filepath.Join(dir, "seal-pending-"+next)
	if err := writeSynced(p, []byte(next)); err != nil {
		return err
	}
	if err := os.Rename(p, filepath.Join(dir, "gotrade-v2-seal")); err != nil {
		return err
	}
	g.seal = next
	return s.verifyHandoff(g)
}

// GuardInspection exposes only summary data. It does not acquire a lock,
// initialize state, authorize a request or expose raw request timestamps.
type GuardInspection struct {
	Source               string
	EndpointHourlyLimits map[string]int
	IntervalSeconds      int
	HourlyLimit          int
	RankingHourlyLimit   int
	RecordedRequests     int
	RecentRequests       int
	Failures             int
	BlockUntilMS         int64
	IndefiniteBlock      bool
	SentinelExists       bool
	EmptyHistoryWait     bool
}

func InspectGuard(root string, now int64) (GuardInspection, error) {
	return InspectSourceGuard(root, Binance, now)
}

func InspectSourceGuard(root, source string, now int64) (GuardInspection, error) {
	var out GuardInspection
	if source != Binance && source != Radar {
		return out, fmt.Errorf("unknown source")
	}
	rawConfig, err := readRegular(configPath(root), maxGuardBytes)
	if err != nil {
		return out, err
	}
	rawState, err := readRegular(sourceStatePath(root, source), maxGuardBytes)
	if err != nil {
		return out, err
	}
	c, endpoint, old, err := parseSourceGuard(rawConfig, rawState, now, source)
	if err != nil {
		return out, err
	}
	out.Source = source
	out.IntervalSeconds, out.HourlyLimit = c.IntervalSeconds, c.HourlyLimit
	var config oldConfig
	if err := json.Unmarshal(rawConfig, &config); err != nil {
		return out, err
	}
	family := "binance"
	if source == Radar {
		family = Radar
	} else {
		out.RankingHourlyLimit = endpoint
	}
	out.EndpointHourlyLimits = map[string]int{}
	for name, limit := range config.Endpoints[family] {
		out.EndpointHourlyLimits[name] = min(c.HourlyLimit, limit)
	}
	out.RecordedRequests, out.Failures, out.BlockUntilMS = len(old.Requests), old.Failures, old.BlockUntil
	out.IndefiniteBlock = old.BlockReason != "" && old.BlockUntil == 0
	out.EmptyHistoryWait = len(old.Requests) == 0
	for _, at := range old.Requests {
		if at > now-hourMS {
			out.RecentRequests++
		}
	}
	if _, err := os.Lstat(sourceLockPath(root, source)); err == nil {
		out.SentinelExists = true
	} else if !os.IsNotExist(err) {
		return out, err
	}
	return out, nil
}
