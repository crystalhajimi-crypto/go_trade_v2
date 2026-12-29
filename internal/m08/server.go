package m08

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Server struct {
	Store     *Store
	Collector *Collector
	Token     string
	Origin    string
	AllowLive bool
	Context   context.Context
	mu        sync.Mutex
	workers   map[string]bool
	streams   chan struct{}
	wg        sync.WaitGroup
}

func NewServer(ctx context.Context, store *Store, c *Collector, token, origin string, live bool) *Server {
	return &Server{Store: store, Collector: c, Token: token, Origin: origin, AllowLive: live, Context: ctx, workers: map[string]bool{}, streams: make(chan struct{}, 8)}
}
func (s *Server) Wait() { s.wg.Wait() }
func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func problem(w http.ResponseWriter, status int, code string) {
	respond(w, status, map[string]any{"error": code})
}
func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		respond(w, 200, map[string]any{"status": "alive", "api_version": "v1"})
	})
	m.HandleFunc("GET /api/v1/status", s.status)
	m.HandleFunc("GET /api/v1/rankings", s.rankings)
	m.HandleFunc("GET /api/v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		snap := s.Collector.Snapshot()
		respond(w, 200, map[string]any{"status": snap.Status, "items": snap.Jobs, "updated_at": snap.UpdatedAt})
	})
	m.HandleFunc("POST /api/v1/commands", s.command)
	m.HandleFunc("GET /api/v1/commands/{id}", s.commandStatus)
	m.HandleFunc("GET /api/v1/notifications", s.notifications)
	m.HandleFunc("POST /api/v1/notifications/{seq}/read", s.markRead)
	m.HandleFunc("GET /api/v1/events", s.events)
	for _, path := range []string{"traders", "traders/{id}", "traders/{id}/positions", "traders/{id}/position-history", "traders/{id}/orders", "traders/{id}/followers", "traders/{id}/balance", "top10", "market", "market/klines", "signals", "experiments"} {
		m.HandleFunc("GET /api/v1/"+path, func(w http.ResponseWriter, r *http.Request) {
			respond(w, 503, map[string]any{"status": "not_ready", "reason": "upstream_publication_contract_not_accepted", "items": nil, "decision_eligible": false})
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		origin := r.Header.Get("Origin")
		if origin != "" && origin != s.Origin {
			problem(w, 403, "origin_denied")
			return
		}
		if origin != "" {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Last-Event-ID")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		}
		if r.Method == "OPTIONS" {
			if origin == "" {
				problem(w, 403, "origin_denied")
				return
			}
			w.WriteHeader(204)
			return
		}
		if r.URL.Path != "/healthz" && (s.Token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+s.Token)) != 1) {
			problem(w, 401, "unauthorized")
			return
		}
		m.ServeHTTP(w, r)
	})
}
func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	snap := s.Collector.Snapshot()
	s.mu.Lock()
	running := []string{}
	for k := range s.workers {
		running = append(running, k)
	}
	s.mu.Unlock()
	respond(w, 200, map[string]any{"api_version": "v1", "product_version": "1.0", "collector_status": snap.Status, "updated_at": snap.UpdatedAt, "collector": snap.Collector, "deep_sources": snap.Deep, "active_commands": running, "live_collection_enabled": s.AllowLive, "real_trading_enabled": false, "capabilities": map[string]string{"rankings": snap.Status, "collection_commands": map[bool]string{true: "enabled", false: "disabled"}[s.AllowLive], "notifications": "ready", "trade_alerts": "upstream_not_ready", "positions": "upstream_not_ready", "top10": "upstream_not_ready", "market": "upstream_not_ready", "backtest": "upstream_not_ready"}})
}
func integer(r *http.Request, key string, def, min, max int64) (int64, error) {
	x := r.URL.Query().Get(key)
	if x == "" {
		return def, nil
	}
	n, e := strconv.ParseInt(x, 10, 64)
	if e != nil || n < min || n > max {
		return 0, fmt.Errorf("invalid %s", key)
	}
	return n, nil
}
func (s *Server) rankings(w http.ResponseWriter, r *http.Request) {
	snap := s.Collector.Snapshot()
	p := snap.Ranking
	if p.Batch == nil {
		respond(w, 503, map[string]any{"status": "not_ready", "items": nil, "decision_eligible": false})
		return
	}
	limit, e := integer(r, "limit", 50, 1, 100)
	if e != nil {
		problem(w, 400, "invalid_limit")
		return
	}
	offset, e := integer(r, "offset", 0, 0, 1000)
	if e != nil {
		problem(w, 400, "invalid_offset")
		return
	}
	version := r.URL.Query().Get("publication")
	if (offset > 0 && version == "") || (version != "" && version != *p.Batch) {
		problem(w, 409, "publication_changed_restart_paging")
		return
	}
	start := min(int(offset), len(p.Items))
	end := min(start+int(limit), len(p.Items))
	var next *int
	if end < len(p.Items) {
		next = &end
	}
	status := "ready"
	if !p.Fresh || snap.Status != "ready" {
		status = "stale"
	}
	respond(w, 200, map[string]any{"status": status, "publication": p.Batch, "published_ms": p.PublishedMS, "scope": p.Scope, "fresh": status == "ready", "items": p.Items[start:end], "next_offset": next, "decision_eligible": false})
}

var validID = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

func (s *Server) command(w http.ResponseWriter, r *http.Request) {
	var v struct {
		ID     string `json:"id"`
		Action string `json:"action"`
		Target string `json:"target"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
	d.DisallowUnknownFields()
	if d.Decode(&v) != nil || d.Decode(new(any)) != io.EOF || !validID.MatchString(v.ID) || !validID.MatchString(v.Target) {
		problem(w, 400, "invalid_command")
		return
	}
	// Replay an existing request regardless of new upstream readiness.
	if prev, e := s.Store.Command(r.Context(), v.ID); e == nil {
		if prev.Action != v.Action || prev.Target != v.Target {
			problem(w, 409, "idempotency_conflict")
			return
		}
		respond(w, 200, prev)
		return
	} else if !errors.Is(e, sql.ErrNoRows) {
		problem(w, 500, "store_unavailable")
		return
	}
	if !s.AllowLive || s.Collector.run == nil {
		problem(w, 403, "collection_disabled")
		return
	}
	snap := s.Collector.Snapshot()
	if snap.Status != "ready" {
		problem(w, 503, "collector_not_ready")
		return
	}
	var args []string
	// Only use M01-owned worker and job state transitions, never arbitrary shell
	// commands, direct SQL writes, deep enqueue, takeover, or budget reset.
	switch v.Action {
	case "refresh_ranking":
		if v.Target != "binance_copy" || snap.Collector == nil || !snap.Collector.HandoffReady || snap.Collector.GuardBlocked {
			problem(w, 409, "source_not_ready")
			return
		}
		args = []string{"ranking", "rank-m08-" + opaque(v.ID)[:24], "--live"}
	case "start_worker":
		if v.Target == "binance_copy" {
			args = []string{"worker", v.Target, "4", "25", "24h", "--live"}
		} else if v.Target == "911quant" {
			args = []string{"worker", v.Target, "2", "1", "24h", "--live"}
		}
		ready := false
		for _, x := range snap.Deep {
			if x.Source == v.Target && x.HandoffReady && !x.GuardBlocked {
				ready = true
			}
		}
		if !ready {
			problem(w, 409, "source_not_ready")
			return
		}
	case "pause", "resume", "cancel":
		for _, j := range snap.Jobs {
			if j.ID == v.Target {
				action := v.Action
				if j.Source != "ranking" {
					action = "deep-" + action
				}
				args = []string{action, v.Target}
				break
			}
		}
	default:
		problem(w, 400, "unsupported_action")
		return
	}
	if len(args) == 0 {
		problem(w, 400, "unknown_target")
		return
	}
	key := v.Target
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.Context.Err() != nil {
		problem(w, 503, "shutdown")
		return
	}
	if prev, e := s.Store.Command(r.Context(), v.ID); e == nil {
		if prev.Action != v.Action || prev.Target != v.Target {
			problem(w, 409, "idempotency_conflict")
			return
		}
		respond(w, 200, prev)
		return
	}
	if s.workers[key] {
		problem(w, 409, "command_running")
		return
	}
	if len(s.workers) >= 4 {
		problem(w, 429, "command_capacity")
		return
	}
	cmd, fresh, e := s.Store.Claim(r.Context(), v.ID, v.Action, v.Target)
	if e != nil {
		problem(w, 409, "command_not_claimed")
		return
	}
	if !fresh {
		respond(w, 200, cmd)
		return
	}
	s.workers[key] = true
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer func() { s.mu.Lock(); delete(s.workers, key); s.mu.Unlock() }()
		ctx, cancel := context.WithTimeout(s.Context, 25*time.Second)
		if v.Action == "start_worker" || v.Action == "refresh_ranking" {
			cancel()
			ctx, cancel = context.WithTimeout(s.Context, 24*time.Hour+time.Minute)
		}
		defer cancel()
		if e := s.Store.State(ctx, v.ID, "running"); e != nil {
			return
		}
		_, e := s.Collector.run.Run(ctx, args...)
		state := "succeeded"
		if e != nil {
			state = "failed"
		}
		if s.Context.Err() != nil || ctx.Err() != nil {
			state = "interrupted"
		}
		finish, cancelFinish := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelFinish()
		_ = s.Store.Finish(finish, v.ID, state)
	}()
	respond(w, 202, cmd)
}
func (s *Server) commandStatus(w http.ResponseWriter, r *http.Request) {
	v, e := s.Store.Command(r.Context(), r.PathValue("id"))
	if errors.Is(e, sql.ErrNoRows) {
		problem(w, 404, "not_found")
		return
	}
	if e != nil {
		problem(w, 500, "store_unavailable")
		return
	}
	respond(w, 200, v)
}
func (s *Server) notifications(w http.ResponseWriter, r *http.Request) {
	after, e := integer(r, "after", 0, 0, 1<<62)
	if e != nil {
		problem(w, 400, "invalid_cursor")
		return
	}
	limit, e := integer(r, "limit", 100, 1, 100)
	if e != nil {
		problem(w, 400, "invalid_limit")
		return
	}
	maxSeq, e := s.Store.MaxSeq(r.Context())
	if e != nil {
		problem(w, 500, "store_unavailable")
		return
	}
	if after > maxSeq {
		problem(w, 409, "cursor_reset_required")
		return
	}
	v, e := s.Store.Events(r.Context(), after, int(limit))
	if e != nil {
		problem(w, 500, "store_unavailable")
		return
	}
	next := after
	if len(v) > 0 {
		next = v[len(v)-1].Seq
	}
	respond(w, 200, map[string]any{"items": v, "next_cursor": next})
}
func (s *Server) markRead(w http.ResponseWriter, r *http.Request) {
	n, e := strconv.ParseInt(r.PathValue("seq"), 10, 64)
	if e != nil || n <= 0 {
		problem(w, 400, "invalid_seq")
		return
	}
	e = s.Store.MarkRead(r.Context(), n)
	if errors.Is(e, sql.ErrNoRows) {
		problem(w, 404, "not_found")
		return
	}
	if e != nil {
		problem(w, 500, "store_unavailable")
		return
	}
	respond(w, 200, map[string]any{"status": "read"})
}

// SSE uses a durable sequence cursor, no per-client in-memory queue.
// Use fetch streaming with Authorization, not a token in the URL.
func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	after, e := integer(r, "after", 0, 0, 1<<62)
	if e != nil {
		problem(w, 400, "invalid_cursor")
		return
	}
	if h := strings.TrimSpace(r.Header.Get("Last-Event-ID")); h != "" {
		after, e = strconv.ParseInt(h, 10, 64)
		if e != nil || after < 0 {
			problem(w, 400, "invalid_cursor")
			return
		}
	}
	maxSeq, e := s.Store.MaxSeq(r.Context())
	if e != nil {
		problem(w, 500, "store_unavailable")
		return
	}
	if after > maxSeq {
		problem(w, 409, "cursor_reset_required")
		return
	}
	select {
	case s.streams <- struct{}{}:
		defer func() { <-s.streams }()
	default:
		problem(w, 429, "stream_capacity")
		return
	}
	f, ok := w.(http.Flusher)
	if !ok {
		problem(w, 500, "stream_unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	send := func(p string) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, e := io.WriteString(w, p); e != nil {
			return false
		}
		f.Flush()
		return true
	}
	if !send(": connected\n\n") {
		return
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		v, e := s.Store.Events(r.Context(), after, 100)
		if e != nil {
			return
		}
		for _, x := range v {
			b, e := json.Marshal(x)
			if e != nil {
				return
			}
			if !send(fmt.Sprintf("id: %d\nevent: notification\ndata: %s\n\n", x.Seq, b)) {
				return
			}
			after = x.Seq
		}
		if len(v) == 100 {
			continue
		}
		select {
		case <-r.Context().Done():
			return
		case <-s.Context.Done():
			return
		case <-ticker.C:
			if !send(": heartbeat\n\n") {
				return
			}
		}
	}
}
