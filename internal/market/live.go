package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"github.com/gorilla/websocket"
)

type liveSource struct {
	client          *http.Client
	dialer          *websocket.Dialer
	catalogURL      string
	l2RESTBase      string
	l2WSBase        string
	l3WSBases       [2]string
	urls            [2]string
	spacing         time.Duration
	refreshInterval time.Duration
	minRefresh      time.Duration
	readTimeout     time.Duration
	initialBackoff  time.Duration
	mu              sync.Mutex
	lastRequest     time.Time
}

func binanceLiveSource() *liveSource {
	r := newRunner(time.Second)
	return &liveSource{client: r.client, dialer: r.dialer, catalogURL: restBase + "/fapi/v1/exchangeInfo", l2RESTBase: restBase, l2WSBase: wsBase + "/market/stream?streams=", l3WSBases: [2]string{wsBase + "/market/stream?streams=", wsBase + "/public/stream?streams="}, urls: [2]string{
		wsBase + "/market/stream?streams=!markPrice@arr@1s/!ticker@arr/!forceOrder@arr/!contractInfo",
		wsBase + "/public/stream?streams=!bookTicker",
	}, spacing: 5 * time.Second, refreshInterval: 15 * time.Minute, minRefresh: time.Minute, readTimeout: 30 * time.Second, initialBackoff: 5 * time.Second}
}
func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
func (s *liveSource) pace(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d := s.spacing - time.Since(s.lastRequest); !s.lastRequest.IsZero() && d > 0 {
		if err := pause(ctx, d); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.lastRequest = time.Now()
	return nil
}
func protection(resp *http.Response) error {
	if resp == nil {
		return nil
	}
	if r := stopReason(resp.StatusCode, resp.Header.Get("X-MBX-USED-WEIGHT-1M")); r != "" {
		return fmt.Errorf("%w: %s", domain.ErrRateLimited, r)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols && (resp.StatusCode < 200 || resp.StatusCode >= 300) && resp.Header.Get("Retry-After") != "" {
		return fmt.Errorf("%w: source Retry-After", domain.ErrRateLimited)
	}
	return nil
}
func (s *liveSource) catalog(ctx context.Context, e *Engine) error {
	if err := s.pace(ctx); err != nil {
		return err
	}
	e.mu.Lock()
	epoch := e.catalogEpoch
	e.mu.Unlock()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.catalogURL, nil)
	if err != nil {
		return err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := protection(resp); err != nil {
		return err
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return err
	}
	received := e.clock.Now()
	if len(raw) > maxBody {
		return fmt.Errorf("catalog response too large")
	}
	var code struct {
		Code int `json:"code"`
	}
	if json.Unmarshal(raw, &code) == nil && (code.Code == -1003 || code.Code == -1008) {
		return fmt.Errorf("%w: source code %d", domain.ErrRateLimited, code.Code)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("catalog HTTP %d", resp.StatusCode)
	}
	return e.replaceCatalog(raw, received, epoch)
}

func (s *liveSource) connection(ctx context.Context, e *Engine, route int) (bool, error) {
	if err := s.pace(ctx); err != nil {
		return false, err
	}
	c, resp, err := s.dialer.DialContext(ctx, s.urls[route], nil)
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
	g := e.setConnected(route)
	defer e.setDisconnected(route, g)
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	c.SetReadLimit(maxBody)
	// Gorilla handles ping/pong control frames. A read timeout forces a new
	// generation; the server's normal reconnect/24h close is likewise handled.
	c.SetPingHandler(func(data string) error {
		if err := c.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
			return err
		}
		return c.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(5*time.Second))
	})
	valid := false
	for {
		if err := c.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
			return valid, err
		}
		kind, raw, err := c.ReadMessage()
		if err != nil {
			var closeErr *websocket.CloseError
			if errors.As(err, &closeErr) && (closeErr.Code == websocket.ClosePolicyViolation || closeErr.Code == websocket.CloseTryAgainLater) {
				return valid, fmt.Errorf("%w: source websocket close %d", domain.ErrRateLimited, closeErr.Code)
			}
			return valid, err
		}
		if kind != websocket.TextMessage {
			return valid, fmt.Errorf("non-text market message")
		}
		if err := e.ingest(route, g, raw, e.clock.Now()); err != nil {
			return valid, err
		}
		valid = true
	}
}
func (s *liveSource) streamLoop(ctx context.Context, e *Engine, route int) error {
	backoff := s.initialBackoff
	for ctx.Err() == nil {
		valid, err := s.connection(ctx, e, route)
		if errors.Is(err, domain.ErrRateLimited) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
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
func (s *liveSource) refreshLoop(ctx context.Context, e *Engine) error {
	t := time.NewTimer(s.refreshInterval)
	defer t.Stop()
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-e.refresh:
		case <-t.C:
		}
		if d := s.minRefresh - time.Since(last); d > 0 {
			if err := pause(ctx, d); err != nil {
				return err
			}
		}
		// Coalesce contract events received before this request. An event during
		// the request remains queued for the next refresh.
		select {
		case <-e.refresh:
		default:
		}
		last = time.Now()
		err := s.catalog(ctx, e)
		if errors.Is(err, domain.ErrRateLimited) {
			return err
		}
		if err != nil {
			e.mu.Lock()
			e.catalogRefreshFailures++
			e.mu.Unlock()
			// Keep prior catalog only within its TTL; quarantined contracts
			// remain unusable until a complete refresh succeeds.
			t.Reset(s.minRefresh)
		} else {
			t.Reset(s.refreshInterval)
		}
	}
}

// RunBinance starts the shared Binance USD-M L1 engine and blocks until
// cancellation or a platform protection response. No DB, files or private APIs.
func (e *Engine) RunBinance(ctx context.Context) error { return e.run(ctx, binanceLiveSource()) }
func (e *Engine) run(ctx context.Context, s *liveSource) error {
	e.mu.Lock()
	if e.used {
		e.mu.Unlock()
		return fmt.Errorf("engine is single lifecycle; create a new instance")
	}
	e.used = true
	e.running = true
	l2 := e.l2
	l3 := e.l3
	e.mu.Unlock()
	defer func() { e.mu.Lock(); defer e.mu.Unlock(); e.running = false; e.notifyAll() }()
	if err := s.catalog(ctx, e); err != nil {
		return fmt.Errorf("initial market catalog: %w", err)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	workers := []func() error{func() error { return s.streamLoop(ctx, e, 0) }, func() error { return s.streamLoop(ctx, e, 1) }, func() error { return s.refreshLoop(ctx, e) }}
	if l2 != nil {
		workers = append(workers, func() error { return l2.streamLoop(ctx, s) }, func() error { return l2.restLoop(ctx, s) })
	}
	if l3 != nil {
		workers = append(workers, func() error { return l3.streamLoop(ctx, s, 0) }, func() error { return l3.streamLoop(ctx, s, 1) }, func() error { return l3.snapshotLoop(ctx, s) })
	}
	for _, worker := range workers {
		wg.Add(1)
		go func(f func() error) {
			defer wg.Done()
			if err := f(); err != nil && ctx.Err() == nil {
				cancel(err)
			}
		}(worker)
	}
	<-ctx.Done()
	wg.Wait()
	if err := context.Cause(ctx); err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

// Routes returns the fixed endpoint identifiers for diagnostics, without
// exposing a way for consumers to create additional exchange subscriptions.
func Routes() []string {
	s := binanceLiveSource()
	return []string{s.catalogURL, strings.Split(s.urls[0], "?")[0], strings.Split(s.urls[1], "?")[0]}
}
