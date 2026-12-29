package m08

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

type RankingItem struct {
	Rank     int    `json:"rank"`
	TraderID string `json:"trader_id"`
	PNL      string `json:"pnl"`
}
type Ranking struct {
	Batch       *string       `json:"publication"`
	PublishedMS *int64        `json:"published_ms"`
	Fresh       bool          `json:"fresh"`
	Scope       string        `json:"scope"`
	Items       []RankingItem `json:"items"`
}
type Lifecycle struct {
	ID                                    int64
	Source, SourceID, Kind, Before, After string
	AtMS                                  int64
}
type Job struct {
	ID             string
	State          string
	CommittedPages int
	NextPage       int
	Page           int
	Used           int
	Budget         int
	StopRequested  bool
	Source         string
	Endpoint       string
}
type Status struct {
	Identities       int
	RankingHealthy   bool
	HandoffReady     bool
	GuardBlocked     bool
	RequestsLastHour int
	Jobs             []Job
	RuntimeVersion   int
}
type DeepStatus struct {
	Source                     string
	HandoffReady, GuardBlocked bool
	RequestsLastHour           int
	Jobs                       map[string]int
	UnresolvedGaps             int
}
type Snapshot struct {
	Status    string       `json:"status"`
	UpdatedAt string       `json:"updated_at,omitempty"`
	Ranking   Ranking      `json:"ranking"`
	Collector *Status      `json:"collector,omitempty"`
	Deep      []DeepStatus `json:"deep,omitempty"`
	Jobs      []Job        `json:"jobs,omitempty"`
}

func opaque(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:%s", len(p), p)
	}
	return hex.EncodeToString(h.Sum(nil))
}

type Runner interface {
	Run(context.Context, ...string) ([]byte, error)
}
type CLI struct{ Binary, Runtime string }
type capped struct {
	bytes.Buffer
	n        int
	overflow bool
}

func (w *capped) Write(p []byte) (int, error) {
	if w.Len()+len(p) > w.n {
		w.overflow = true
		return 0, fmt.Errorf("output limit")
	}
	return w.Buffer.Write(p)
}
func (c CLI) Run(ctx context.Context, args ...string) ([]byte, error) {
	if len(args) == 0 || !filepath.IsAbs(c.Binary) || !filepath.IsAbs(c.Runtime) {
		return nil, fmt.Errorf("invalid collector configuration")
	}
	argv := append([]string{"m01", args[0], c.Runtime}, args[1:]...)
	cmd := exec.CommandContext(ctx, c.Binary, argv...)
	out := &capped{n: 20 << 20}
	cmd.Stdout = out
	cmd.Stderr = io.Discard
	cmd.WaitDelay = 3 * time.Second
	if e := cmd.Run(); e != nil || out.overflow {
		return nil, fmt.Errorf("M01 command failed")
	}
	return out.Bytes(), nil
}

type Collector struct {
	run       Runner
	store     *Store
	namespace string
	mu        sync.RWMutex
	snap      Snapshot
}

func NewCollector(r Runner, s *Store, namespace string) *Collector {
	return &Collector{run: r, store: s, namespace: opaque(namespace), snap: Snapshot{Status: "not_ready"}}
}
func (c *Collector) Snapshot() Snapshot {
	c.mu.RLock()
	defer c.mu.RUnlock()
	snap := c.snap
	if snap.Status == "ready" {
		at, e := time.Parse(time.RFC3339Nano, snap.UpdatedAt)
		if e != nil || time.Since(at) > 3*time.Minute {
			snap.Status = "stale"
			snap.Ranking.Fresh = false
		}
	}
	return snap
}
func (c *Collector) decode(ctx context.Context, dst any, args ...string) error {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	b, e := c.run.Run(ctx, args...)
	if e != nil {
		return e
	}
	return json.Unmarshal(b, dst)
}
func (c *Collector) Refresh(ctx context.Context) error {
	if c.run == nil {
		return fmt.Errorf("collector not configured")
	}
	old := c.Snapshot()
	fail := func(e error) error {
		old.Status = "unavailable"
		old.Ranking.Fresh = false
		c.mu.Lock()
		c.snap = old
		c.mu.Unlock()
		return e
	}
	var st Status
	if e := c.decode(ctx, &st, "status"); e != nil {
		return fail(e)
	}
	var raw struct {
		Batch       *string
		PublishedMS *int64
		Fresh       bool
		Scope       string
		Items       []struct {
			Rank          int
			SourceID, PNL string
		}
	}
	if e := c.decode(ctx, &raw, "latest", "1000"); e != nil {
		return fail(e)
	}
	rank := Ranking{Batch: raw.Batch, PublishedMS: raw.PublishedMS, Fresh: raw.Fresh, Scope: raw.Scope, Items: []RankingItem{}}
	if len(raw.Items) > 1000 {
		return fail(fmt.Errorf("oversized ranking"))
	}
	for i, v := range raw.Items {
		if v.Rank != i+1 || v.SourceID == "" {
			return fail(fmt.Errorf("invalid rank"))
		}
		rank.Items = append(rank.Items, RankingItem{v.Rank, opaque("binance_copy", v.SourceID), v.PNL})
	}
	if rank.Batch != nil && (rank.PublishedMS == nil || len(rank.Items) == 0) {
		return fail(fmt.Errorf("incomplete publication"))
	}
	jobs := append([]Job{}, st.Jobs...)
	for i := range jobs {
		jobs[i].Source = "ranking"
	}
	var deep []DeepStatus
	for _, source := range []string{"binance_copy", "911quant"} {
		var d DeepStatus
		var j []Job
		if e := c.decode(ctx, &d, "deep-status", source); e != nil {
			return fail(e)
		}
		if e := c.decode(ctx, &j, "deep-jobs", source, "100"); e != nil {
			return fail(e)
		}
		deep = append(deep, d)
		jobs = append(jobs, j...)
	}
	after, e := c.store.Cursor(ctx, c.namespace)
	if e != nil {
		return fail(e)
	}
	var events []Lifecycle
	if e = c.decode(ctx, &events, "events", fmt.Sprint(after), "100"); e != nil {
		return fail(e)
	}
	if len(events) > 100 {
		return fail(fmt.Errorf("oversized lifecycle response"))
	}
	if e = c.store.Ingest(ctx, c.namespace, after, events); e != nil {
		return fail(e)
	}
	c.mu.Lock()
	c.snap = Snapshot{Status: "ready", UpdatedAt: stamp(), Ranking: rank, Collector: &st, Deep: deep, Jobs: jobs}
	c.mu.Unlock()
	return nil
}
func (c *Collector) Loop(ctx context.Context, interval time.Duration) {
	if c.run == nil {
		return
	}
	for {
		_ = c.Refresh(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}
