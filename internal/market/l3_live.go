package market

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

func (l *L3) streamLoop(ctx context.Context, s *liveSource, route int) error {
	backoff := s.initialBackoff
	for ctx.Err() == nil {
		l.mu.Lock()
		l.dropInvalid()
		streams := l.streams(route)
		r := &l.routes[route]
		if len(streams) == 0 {
			l.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-r.change:
			}
			continue
		}
		epoch := r.epoch
		connCtx, cancel := context.WithCancel(ctx)
		r.cancel = cancel
		l.mu.Unlock()
		valid, err := l.connection(connCtx, s, route, epoch, streams)
		cancel()
		l.mu.Lock()
		changed := r.epoch != epoch
		r.cancel = nil
		if errors.Is(err, domain.ErrRateLimited) {
			l.protectionStops++
			l.mu.Unlock()
			return err
		}
		l.mu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if changed {
			backoff = s.initialBackoff
			continue
		}
		if valid {
			backoff = s.initialBackoff
		}
		if err := pause(ctx, backoff); err != nil {
			return err
		}
		backoff = min(60*time.Second, backoff*2)
	}
	return ctx.Err()
}
func (l *L3) connection(ctx context.Context, s *liveSource, route int, epoch uint64, streams []string) (bool, error) {
	if err := s.pace(ctx); err != nil {
		return false, err
	}
	c, resp, err := s.dialer.DialContext(ctx, s.l3WSBases[route]+strings.Join(streams, "/"), nil)
	if p := protection(resp); p != nil {
		if c != nil {
			c.Close()
		}
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return false, p
	}
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return false, err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	c.SetReadLimit(maxBody)
	c.SetPingHandler(func(data string) error {
		if err := c.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
			return err
		}
		return c.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(5*time.Second))
	})
	l.mu.Lock()
	r := &l.routes[route]
	if epoch != r.epoch || ctx.Err() != nil {
		l.mu.Unlock()
		return false, context.Canceled
	}
	r.Generation++
	g := r.Generation
	r.Connected = true
	r.Connections++
	l.invalidate(route, "connection_warmup")
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		r.Disconnects++
		if r.epoch == epoch && r.Generation == g {
			r.Connected = false
			l.invalidate(route, "disconnected")
		}
	}()
	valid := false
	for {
		if err := c.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
			return valid, err
		}
		kind, raw, err := c.ReadMessage()
		if err != nil {
			var ce *websocket.CloseError
			if errors.As(err, &ce) && (ce.Code == websocket.ClosePolicyViolation || ce.Code == websocket.CloseTryAgainLater) {
				return valid, fmt.Errorf("%w: L3 websocket close %d", domain.ErrRateLimited, ce.Code)
			}
			return valid, err
		}
		if kind != websocket.TextMessage {
			return valid, fmt.Errorf("non-text L3 frame")
		}
		if err := l.ingest(route, epoch, g, raw, l.engine.clock.Now()); err != nil {
			return valid, err
		}
		valid = true
	}
}

type depthJob struct {
	t                             *l3Target
	cache                         *depthCache
	ctx                           context.Context
	epoch, generation, depthEpoch uint64
}

func (l *L3) nextDepthJob() *depthJob {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropInvalid()
	r := &l.routes[1]
	if !r.Connected {
		return nil
	}
	now := l.engine.clock.Now()
	var selected *l3Target
	for _, t := range l.targets {
		d := t.depth
		if d == nil || d.book != nil || d.pending != nil || d.inflight || len(d.buffer) == 0 || !d.lastAttempt.IsZero() && now.Sub(d.lastAttempt) < 30*time.Second {
			continue
		}
		if selected == nil || d.lastAttempt.Before(selected.depth.lastAttempt) || d.lastAttempt.Equal(selected.depth.lastAttempt) && t.key.Symbol < selected.key.Symbol {
			selected = t
		}
	}
	if selected == nil {
		return nil
	}
	d := selected.depth
	d.inflight = true
	d.lastAttempt = now
	return &depthJob{t: selected, cache: d, ctx: selected.contexts[1], epoch: r.epoch, generation: r.Generation, depthEpoch: d.epoch}
}
func (l *L3) jobCurrent(j *depthJob) bool {
	r := l.routes[1]
	return r.Connected && r.epoch == j.epoch && r.Generation == j.generation && l.targets[j.t.key.Symbol] == j.t && j.t.depth == j.cache && j.cache.epoch == j.depthEpoch && l.valid(j.t, l.engine.clock.Now())
}
func (l *L3) snapshotLoop(ctx context.Context, s *liveSource) error {
	for ctx.Err() == nil {
		j := l.nextDepthJob()
		if j == nil {
			if err := pause(ctx, 250*time.Millisecond); err != nil {
				return err
			}
			continue
		}
		if err := l.snapshot(ctx, s, j); err != nil {
			return err
		}
	}
	return ctx.Err()
}
func (l *L3) snapshot(parent context.Context, s *liveSource, j *depthJob) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(j.ctx, cancel)
	defer stop()
	err := s.pace(ctx)
	l.mu.Lock()
	current := l.jobCurrent(j)
	if err != nil || !current {
		if current {
			j.cache.inflight = false
		}
		l.mu.Unlock()
		return nil
	}
	l.restRequests++
	l.mu.Unlock()
	raw, observed, err := s.l2Get(ctx, "/fapi/v1/depth", url.Values{"symbol": {j.t.key.Symbol}, "limit": {"1000"}}, l.engine.clock)
	var b *depthBook
	if err == nil {
		b, err = parseDepthSnapshot(raw, j.t.key.Symbol)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if errors.Is(err, domain.ErrRateLimited) {
		l.restFailures++
		l.protectionStops++
		return err
	}
	if !l.jobCurrent(j) {
		return nil
	}
	d := j.cache
	d.inflight = false
	if err != nil || observed.After(l.engine.clock.Now()) {
		l.restFailures++
		d.reset("snapshot_failed")
		l.notify(j.t, 1)
		return nil
	}
	d.pending = b
	if !d.bridge(l.engine.clock.Now()) {
		j.t.depthGaps++
		l.restFailures++
	}
	l.notify(j.t, 1)
	return nil
}
