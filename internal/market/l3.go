package market

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const (
	AggregateFlow      Dataset = "aggregate_flow"
	DepthBook          Dataset = "depth_book"
	l3MaxTargets               = 4
	l3ReservePerTarget         = 12 << 20
)

var l3Suffix = [2]string{"@aggTrade", "@depth@100ms"}

type l3Route struct {
	routeState
	epoch  uint64
	change chan struct{}
	cancel context.CancelFunc
}
type l3Target struct {
	key                                              domain.InstrumentKey
	token                                            *entry
	refs                                             [2]int
	flow                                             *flowCache
	depth                                            *depthCache
	contexts                                         [2]context.Context
	cancel                                           [2]context.CancelFunc
	flowGaps, depthGaps, flowAccepted, depthAccepted uint64
}
type L3 struct {
	mu                                          sync.Mutex
	engine                                      *Engine
	maxTargets                                  int
	targets                                     map[string]*l3Target
	subs                                        map[*L3Subscription]struct{}
	routes                                      [2]l3Route
	restRequests, restFailures, protectionStops uint64
}
type L3Subscription struct {
	l       *L3
	t       *l3Target
	route   int
	updates chan struct{}
}

func (s *L3Subscription) Updates() <-chan struct{} { return s.updates }
func (s *L3Subscription) Close()                   { s.l.mu.Lock(); defer s.l.mu.Unlock(); s.l.release(s) }
func (e *Engine) EnableL3(maxTargets int) (*L3, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.used || e.l3 != nil || maxTargets < 1 || maxTargets > l3MaxTargets {
		return nil, fmt.Errorf("L3 must be enabled once before run; targets 1–%d", l3MaxTargets)
	}
	reserve := int64(maxTargets*l3ReservePerTarget + readerLimit*readerReserve)
	remaining := e.budgetBytes - e.l2Reserve - reserve - readerLimit*readerReserve
	if remaining < symbolReserve {
		return nil, fmt.Errorf("combined L1/L2/L3 logical budget too small")
	}
	limit := int(min(int64(maxRows), remaining/symbolReserve))
	if len(e.entries) > limit {
		return nil, fmt.Errorf("L3 reservation exceeds current catalog capacity")
	}
	l := &L3{engine: e, maxTargets: maxTargets, targets: map[string]*l3Target{}, subs: map[*L3Subscription]struct{}{}}
	for i := range l.routes {
		l.routes[i].change = make(chan struct{}, 1)
	}
	e.l3 = l
	e.l3Reserve = reserve
	e.maxSymbols = limit
	return l, nil
}
func (l *L3) valid(t *l3Target, at time.Time) bool {
	tok, ok := l.engine.catalogToken(t.key, at)
	return ok && tok == t.token
}
func (l *L3) notify(t *l3Target, route int) {
	for s := range l.subs {
		if s.t == t && s.route == route {
			select {
			case s.updates <- struct{}{}:
			default:
			}
		}
	}
}
func (l *L3) invalidate(route int, reason string) {
	for _, t := range l.targets {
		if route == 0 && t.flow != nil {
			t.flow.reset(reason)
			l.notify(t, route)
		}
		if route == 1 && t.depth != nil {
			t.depth.reset(reason)
			l.notify(t, route)
		}
	}
}
func (l *L3) changed(route int) {
	r := &l.routes[route]
	r.epoch++
	r.Connected = false
	if r.cancel != nil {
		r.cancel()
	}
	l.invalidate(route, "stream_set_changed")
	select {
	case r.change <- struct{}{}:
	default:
	}
}
func (l *L3) dropInvalid() {
	for _, t := range l.targets {
		if !l.valid(t, l.engine.clock.Now()) {
			for s := range l.subs {
				if s.t == t {
					l.release(s)
				}
			}
		}
	}
}
func (l *L3) Subscribe(key domain.InstrumentKey, d Dataset) (*L3Subscription, error) {
	route := 0
	if d == DepthBook {
		route = 1
	} else if d != AggregateFlow {
		return nil, domain.ErrUnsupported
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropInvalid()
	now := l.engine.clock.Now()
	tok, ok := l.engine.catalogToken(key, now)
	if !ok || !validStreamSymbol(key.Symbol) {
		return nil, domain.ErrNotReady
	}
	if len(l.subs) >= readerLimit {
		return nil, fmt.Errorf("L3 reader capacity exceeded")
	}
	t := l.targets[key.Symbol]
	if t == nil {
		if len(l.targets) >= l.maxTargets {
			return nil, fmt.Errorf("L3 target capacity exceeded")
		}
		t = &l3Target{key: key, token: tok}
		l.targets[key.Symbol] = t
	}
	if t.refs[route] == 0 {
		t.contexts[route], t.cancel[route] = context.WithCancel(context.Background())
		if route == 0 {
			t.flow = &flowCache{reason: "waiting_for_aggregate_trade"}
		} else {
			t.depth = &depthCache{reason: "waiting_for_snapshot_bridge"}
		}
		l.changed(route)
	}
	t.refs[route]++
	h := &L3Subscription{l: l, t: t, route: route, updates: make(chan struct{}, 1)}
	l.subs[h] = struct{}{}
	l.notify(t, route)
	return h, nil
}
func (l *L3) release(s *L3Subscription) {
	if _, ok := l.subs[s]; !ok {
		return
	}
	delete(l.subs, s)
	close(s.updates)
	t := s.t
	t.refs[s.route]--
	if t.refs[s.route] == 0 {
		t.cancel[s.route]()
		if s.route == 0 {
			t.flow = nil
		} else {
			t.depth = nil
		}
		l.changed(s.route)
	}
	if t.refs[0]+t.refs[1] == 0 {
		delete(l.targets, t.key.Symbol)
	}
}
func (l *L3) streams(route int) []string {
	var out []string
	for _, t := range l.targets {
		if t.refs[route] > 0 {
			out = append(out, strings.ToLower(t.key.Symbol)+l3Suffix[route])
		}
	}
	sort.Strings(out)
	return out
}
func (l *L3) ingest(route int, epoch, generation uint64, raw []byte, observed time.Time) error {
	if len(raw) > maxBody {
		return fmt.Errorf("L3 frame too large")
	}
	v, err := decode(raw)
	if err != nil {
		return err
	}
	for _, p := range []string{"code", "data.code"} {
		if code, ok := lookup(v, p); ok {
			if n, ok := code.(json.Number); ok && (n == "-1003" || n == "-1008") {
				return fmt.Errorf("%w: L3 source code", domain.ErrRateLimited)
			}
		}
	}
	row, ok := lookup(v, "data")
	if !ok {
		return fmt.Errorf("L3 missing stream data")
	}
	symbol := symbolAt(row, "s")
	if !validStreamSymbol(symbol) || textAt(v, "stream") != strings.ToLower(symbol)+l3Suffix[route] {
		return fmt.Errorf("L3 stream identity mismatch")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	r := &l.routes[route]
	if epoch != r.epoch || generation != r.Generation || !r.Connected {
		return domain.ErrGap
	}
	t := l.targets[symbol]
	now := l.engine.clock.Now()
	if t == nil || t.refs[route] == 0 || !l.valid(t, now) {
		r.Unlisted++
		return nil
	}
	if typ, present := lookup(row, "st"); present && typ != nil {
		if n, ok := typ.(json.Number); ok && n == "2" {
			r.ExcludedCM++
			return nil
		}
		if n, ok := typ.(json.Number); !ok || n != "1" {
			r.Rejected++
			l.invalidate(route, "unknown_market_type")
			return nil
		}
	}
	if observed.IsZero() || observed.After(now) {
		return domain.ErrConflict
	}
	if route == 0 {
		a, err := parseAggTrade(row, sourceTimeLimit(observed, now))
		if err != nil || textAt(row, "e") != "aggTrade" {
			t.flow.reset("invalid_aggregate_trade")
			t.flowGaps++
			r.Rejected++
			l.notify(t, route)
			return nil
		}
		available := l.engine.clock.Now()
		if available.Before(now) {
			return domain.ErrConflict
		}
		accepted, gap := t.flow.apply(a, available)
		if gap {
			t.flowGaps++
		}
		if accepted {
			t.flow.lastObserved = observed
			t.flowAccepted++
			r.Accepted++
		} else if gap {
			r.Rejected++
		} else {
			r.OlderOrDuplicate++
		}
	} else {
		x, err := parseDepthDiff(row, sourceTimeLimit(observed, now))
		if err != nil || textAt(row, "e") != "depthUpdate" {
			t.depth.reset("invalid_depth_update")
			t.depthGaps++
			r.Rejected++
			l.notify(t, route)
			return nil
		}
		if b := t.depth.book; b != nil && (x.last < b.id || x.last == b.id && b.lastDiff != nil && sameDepthDiff(x, *b.lastDiff)) {
			r.OlderOrDuplicate++
			return nil
		}
		available := l.engine.clock.Now()
		if available.Before(now) {
			return domain.ErrConflict
		}
		x.observed = observed
		if !t.depth.apply(x, available) {
			t.depthGaps++
			r.Rejected++
		} else {
			t.depthAccepted++
			r.Accepted++
		}
	}
	l.notify(t, route)
	return nil
}
func (l *L3) ReadFlow(key domain.InstrumentKey, asOf time.Time) FlowView {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.readFlow(key, asOf)
}
func (l *L3) readFlow(key domain.InstrumentKey, asOf time.Time) FlowView {
	t := l.targets[key.Symbol]
	r := l.routes[0]
	if t == nil || t.key != key || t.flow == nil || !r.Connected || asOf.IsZero() || asOf.After(l.engine.clock.Now()) || !l.valid(t, asOf) {
		return FlowView{Instrument: key, Quality: domain.QualityUnknown, Reason: "not_ready", Partial: true, Generation: r.Generation}
	}
	return t.flow.view(key, asOf, r.Generation)
}
func (l *L3) ReadDepth(key domain.InstrumentKey, levels int, asOf time.Time) DepthView {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.readDepth(key, levels, asOf)
}
func (l *L3) readDepth(key domain.InstrumentKey, levels int, asOf time.Time) DepthView {
	t := l.targets[key.Symbol]
	r := l.routes[1]
	if levels < 1 || levels > depthLimit || t == nil || t.key != key || t.depth == nil || !r.Connected || asOf.IsZero() || asOf.After(l.engine.clock.Now()) || !l.valid(t, asOf) {
		return DepthView{Instrument: key, Quality: domain.QualityUnknown, Reason: "not_ready_or_invalid_levels", Partial: true, Generation: r.Generation}
	}
	return t.depth.view(key, levels, asOf, r.Generation)
}

type L3TargetStatus struct {
	Key           domain.InstrumentKey `json:"instrument"`
	FlowQuality   domain.Quality       `json:"flow_quality"`
	FlowReason    string               `json:"flow_reason,omitempty"`
	FlowAccepted  uint64               `json:"flow_accepted"`
	FlowGaps      uint64               `json:"flow_gaps"`
	Segment       uint64               `json:"flow_segment"`
	DepthQuality  domain.Quality       `json:"depth_quality"`
	DepthReason   string               `json:"depth_reason,omitempty"`
	DepthAccepted uint64               `json:"depth_accepted"`
	DepthGaps     uint64               `json:"depth_gaps"`
	DepthLastID   int64                `json:"depth_last_update_id,omitempty"`
}
type L3Status struct {
	MaxTargets           int              `json:"max_targets"`
	TargetCount          int              `json:"target_count"`
	Subscriptions        int              `json:"subscriptions"`
	LogicalReservedBytes int64            `json:"logical_reserved_bytes"`
	Flow                 routeState       `json:"flow"`
	Depth                routeState       `json:"depth"`
	RESTRequests         uint64           `json:"rest_requests"`
	RESTFailures         uint64           `json:"rest_failures"`
	ProtectionStops      uint64           `json:"protection_stops"`
	Targets              []L3TargetStatus `json:"targets"`
}

func (l *L3) Status() L3Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := L3Status{MaxTargets: l.maxTargets, TargetCount: len(l.targets), Subscriptions: len(l.subs), LogicalReservedBytes: l.engine.l3Reserve, Flow: l.routes[0].routeState, Depth: l.routes[1].routeState, RESTRequests: l.restRequests, RESTFailures: l.restFailures, ProtectionStops: l.protectionStops, Targets: []L3TargetStatus{}}
	now := l.engine.clock.Now()
	for _, t := range l.targets {
		f := l.readFlow(t.key, now)
		d := l.readDepth(t.key, 1, now)
		s.Targets = append(s.Targets, L3TargetStatus{Key: t.key, FlowQuality: f.Quality, FlowReason: f.Reason, FlowAccepted: t.flowAccepted, FlowGaps: t.flowGaps, Segment: f.Segment, DepthQuality: d.Quality, DepthReason: d.Reason, DepthAccepted: t.depthAccepted, DepthGaps: t.depthGaps, DepthLastID: d.LastUpdateID})
	}
	sort.Slice(s.Targets, func(i, j int) bool { return s.Targets[i].Key.Symbol < s.Targets[j].Key.Symbol })
	return s
}
