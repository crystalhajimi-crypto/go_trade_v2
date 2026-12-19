package market

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const (
	Candles            Dataset = "trade_klines"
	OpenInterest       Dataset = "open_interest"
	OIHistory          Dataset = "open_interest_hist"
	GlobalRatio        Dataset = "global_account_ratio"
	TopAccountRatio    Dataset = "top_account_ratio"
	TopPositionRatio   Dataset = "top_position_ratio"
	TakerRatio         Dataset = "taker_ratio"
	Basis              Dataset = "basis"
	SettledFunding     Dataset = "funding_history"
	l2MaxTargets               = 16
	l2ReservePerTarget         = 8 << 20
	l2BarCount                 = 1440
	l2StatCount                = 288
)

var l2Stats = []Dataset{OpenInterest, OIHistory, GlobalRatio, TopAccountRatio, TopPositionRatio, TakerRatio, Basis, SettledFunding}

func StatisticsDatasets() []Dataset { return append([]Dataset(nil), l2Stats...) }
func validL2Dataset(d Dataset) bool {
	if d == Candles {
		return true
	}
	for _, s := range l2Stats {
		if s == d {
			return true
		}
	}
	return false
}

// L2 is an optional, bounded, reference-counted extension of exactly one L1
// engine. It shares the L1 catalog, clock, lifecycle, network pace/protection
// and logical cache budget. It is not the historical archive reader.
type L2 struct {
	protectionStops uint64
	mu              sync.Mutex
	engine          *Engine
	maxTargets      int
	targets         map[string]*l2Target
	subs            map[*L2Subscription]struct{}
	change          chan struct{} // shared target set change, not a per-frame queue
	wake            chan struct{} // REST work changed
	streamCancel    context.CancelFunc
	streamEpoch     uint64
	connected       bool
	generation      uint64
	connections     uint64
	disconnects     uint64
	accepted        uint64
	rejected        uint64
	restRequests    uint64
	restFailures    uint64
}
type l2Target struct {
	wsRows       uint64
	closedWS     uint64
	backfillRows uint64
	key          domain.InstrumentKey
	token        *entry // identity only; L1 never locks L2 and the token is not serialized
	refs         map[Dataset]int
	bars         *barCache
	stats        map[Dataset][]statSlot
	jobs         map[Dataset]jobState
	ctx          context.Context
	cancel       context.CancelFunc
}
type jobState struct {
	due         time.Time
	lastAttempt time.Time
	reason      string
	ctx         context.Context
	cancel      context.CancelFunc
}
type L2Subscription struct {
	l        *L2
	target   *l2Target
	datasets []Dataset
	updates  chan struct{}
}

func (s *L2Subscription) Updates() <-chan struct{} { return s.updates }
func (s *L2Subscription) signal() {
	select {
	case s.updates <- struct{}{}:
	default:
	}
}
func (s *L2Subscription) Close() { l := s.l; l.mu.Lock(); defer l.mu.Unlock(); l.release(s) }

func (e *Engine) EnableL2(maxTargets int) (*L2, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.used || e.l2 != nil || maxTargets < 1 || maxTargets > l2MaxTargets {
		return nil, fmt.Errorf("L2 must be enabled once before engine run; targets 1–%d", l2MaxTargets)
	}
	reserve := int64(maxTargets*l2ReservePerTarget + readerLimit*readerReserve)
	remaining := e.budgetBytes - e.l3Reserve - reserve - readerReserve*readerLimit
	if remaining < symbolReserve {
		return nil, fmt.Errorf("combined L1/L2 logical cache budget too small")
	}
	limit := int(min(int64(maxRows), remaining/symbolReserve))
	if len(e.entries) > limit {
		return nil, fmt.Errorf("L2 reservation exceeds current L1 cache budget")
	}
	l := &L2{engine: e, maxTargets: maxTargets, targets: map[string]*l2Target{}, subs: map[*L2Subscription]struct{}{}, change: make(chan struct{}, 1), wake: make(chan struct{}, 1)}
	e.maxSymbols = limit
	e.l2Reserve = reserve
	e.l2 = l
	return l, nil
}

// catalogToken returns the current active L1 identity; exact key and current
// catalog version are required even for historical-looking rolling reads.
func (e *Engine) catalogToken(key domain.InstrumentKey, asOf time.Time) (*entry, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := e.entries[key.Symbol]
	return n, e.catalogReady(asOf) && n != nil && !n.quarantined && n.contract.Key == key
}
func (l *L2) notify(t *l2Target, d Dataset) {
	for s := range l.subs {
		if s.target == t {
			for _, ds := range s.datasets {
				if ds == d {
					s.signal()
					break
				}
			}
		}
	}
}
func (l *L2) wakeREST() {
	select {
	case l.wake <- struct{}{}:
	default:
	}
}
func (l *L2) streamChanged() {
	l.streamEpoch++
	l.connected = false
	if l.streamCancel != nil {
		l.streamCancel()
	}
	select {
	case l.change <- struct{}{}:
	default:
	}
}
func (l *L2) targetValid(t *l2Target, asOf time.Time) bool {
	tok, ok := l.engine.catalogToken(t.key, asOf)
	return ok && tok == t.token
}
func (l *L2) dropInvalid() {
	now := l.engine.clock.Now()
	for _, t := range l.targets {
		if !l.targetValid(t, now) {
			for s := range l.subs {
				if s.target == t {
					l.release(s)
				}
			}
		}
	}
}
func (l *L2) Subscribe(key domain.InstrumentKey, datasets ...Dataset) (*L2Subscription, error) {
	if len(datasets) == 0 || len(datasets) > len(l2Stats)+1 {
		return nil, fmt.Errorf("empty/oversized L2 request")
	}
	seen := map[Dataset]bool{}
	for _, d := range datasets {
		if !validL2Dataset(d) || seen[d] {
			return nil, domain.ErrUnsupported
		}
		seen[d] = true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dropInvalid()
	now := l.engine.clock.Now()
	token, ok := l.engine.catalogToken(key, now)
	if !ok {
		return nil, domain.ErrNotReady
	}
	if !validStreamSymbol(key.Symbol) {
		return nil, fmt.Errorf("instrument not supported by targeted stream")
	}
	if seen[Basis] && (!safeText(token.contract.Pair) || !basisContract(token.contract.Key.ContractType)) {
		return nil, fmt.Errorf("%w: pair/contract not verified for basis", domain.ErrUnsupported)
	}
	if len(l.subs) >= readerLimit {
		return nil, fmt.Errorf("L2 reader capacity exceeded")
	}
	t := l.targets[key.Symbol]
	if t == nil {
		if len(l.targets) >= l.maxTargets {
			return nil, fmt.Errorf("L2 target capacity exceeded")
		}
		ctx, cancel := context.WithCancel(context.Background())
		t = &l2Target{key: key, token: token, refs: map[Dataset]int{}, stats: map[Dataset][]statSlot{}, jobs: map[Dataset]jobState{}, ctx: ctx, cancel: cancel}
		l.targets[key.Symbol] = t
	}
	for _, d := range datasets {
		if t.refs[d] == 0 {
			jobCtx, jobCancel := context.WithCancel(t.ctx)
			t.jobs[d] = jobState{due: now, reason: "waiting_for_initial_sample", ctx: jobCtx, cancel: jobCancel}
			if d == Candles {
				t.bars = newBarCache()
				l.streamChanged()
			}
		}
		t.refs[d]++
	}
	s := &L2Subscription{l: l, target: t, datasets: append([]Dataset(nil), datasets...), updates: make(chan struct{}, 1)}
	l.subs[s] = struct{}{}
	s.signal()
	l.wakeREST()
	return s, nil
}
func (l *L2) release(s *L2Subscription) {
	if _, ok := l.subs[s]; !ok {
		return
	}
	delete(l.subs, s)
	close(s.updates)
	t := s.target
	for _, d := range s.datasets {
		t.refs[d]--
		if t.refs[d] == 0 {
			delete(t.refs, d)
			t.jobs[d].cancel()
			delete(t.jobs, d)
			delete(t.stats, d)
			if d == Candles {
				t.bars = nil
				l.streamChanged()
			}
		}
	}
	if len(t.refs) == 0 {
		t.cancel()
		delete(l.targets, t.key.Symbol)
	}
	l.wakeREST()
}
func validStreamSymbol(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if !(r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_') {
			return false
		}
	}
	return true
}
func basisContract(s string) bool {
	return s == "PERPETUAL" || s == "CURRENT_QUARTER" || s == "NEXT_QUARTER"
}

type L2TargetStatus struct {
	WSRows         uint64                     `json:"ws_rows"`
	ClosedWS       uint64                     `json:"closed_ws_rows"`
	BackfillRows   uint64                     `json:"backfill_rows"`
	Symbol         string                     `json:"symbol"`
	References     map[Dataset]int            `json:"references"`
	ClosedBars     int                        `json:"closed_bars"`
	ConflictedBars int                        `json:"conflicted_bars"`
	RecentComplete map[string]int             `json:"recent_complete"`
	CurrentOpen    bool                       `json:"current_open"`
	StatsRows      map[Dataset]int            `json:"stats_rows"`
	StatsQuality   map[Dataset]domain.Quality `json:"stats_quality"`
	JobState       map[Dataset]string         `json:"job_state"`
}
type L2Status struct {
	ProtectionStops      uint64           `json:"protection_stops"`
	MaxTargets           int              `json:"max_targets"`
	TargetCount          int              `json:"target_count"`
	Subscriptions        int              `json:"subscriptions"`
	LogicalReservedBytes int64            `json:"logical_reserved_bytes"`
	Connected            bool             `json:"connected"`
	Generation           uint64           `json:"generation"`
	Connections          uint64           `json:"connections"`
	Disconnects          uint64           `json:"disconnects"`
	Accepted             uint64           `json:"accepted_ws_rows"`
	Rejected             uint64           `json:"rejected_ws_rows"`
	RestRequests         uint64           `json:"rest_requests"`
	RestFailures         uint64           `json:"rest_failures"`
	Targets              []L2TargetStatus `json:"targets"`
}

func (l *L2) Status() L2Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.engine.clock.Now()
	s := L2Status{ProtectionStops: l.protectionStops, MaxTargets: l.maxTargets, TargetCount: len(l.targets), Subscriptions: len(l.subs), LogicalReservedBytes: int64(l.maxTargets*l2ReservePerTarget + readerLimit*readerReserve), Connected: l.connected, Generation: l.generation, Connections: l.connections, Disconnects: l.disconnects, Accepted: l.accepted, Rejected: l.rejected, RestRequests: l.restRequests, RestFailures: l.restFailures, Targets: []L2TargetStatus{}}
	for _, t := range l.targets {
		st := L2TargetStatus{Symbol: t.key.Symbol, WSRows: t.wsRows, ClosedWS: t.closedWS, BackfillRows: t.backfillRows, References: map[Dataset]int{}, StatsRows: map[Dataset]int{}, StatsQuality: map[Dataset]domain.Quality{}, JobState: map[Dataset]string{}, RecentComplete: map[string]int{}}
		for d, n := range t.refs {
			st.References[d] = n
			st.JobState[d] = t.jobs[d].reason
		}
		if l.targetValid(t, now) {
			if t.bars != nil {
				st.ClosedBars, st.ConflictedBars = t.bars.count(now)
				st.CurrentOpen = l.openBarLocked(t, now).Quality == domain.QualityKnown
				for _, p := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour, 4 * time.Hour} {
					count := min(3, l2BarCount/int(p/time.Minute))
					st.RecentComplete[periodName(p)] = t.bars.completeCount(p, count, now)
				}
			}
			for _, d := range l2Stats {
				if t.refs[d] > 0 {
					st.StatsRows[d] = len(t.stats[d])
					st.StatsQuality[d] = l.statisticsLocked(t, d, 1, now).Quality
				}
			}
		}
		s.Targets = append(s.Targets, st)
	}
	sort.Slice(s.Targets, func(i, j int) bool { return strings.Compare(s.Targets[i].Symbol, s.Targets[j].Symbol) < 0 })
	return s
}
