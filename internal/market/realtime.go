package market

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

// Dataset is the L1 market engine's narrow consumer vocabulary, not a historical API.
type Dataset string

const (
	Metadata      Dataset = "metadata"
	Mark          Dataset = "mark"
	Ticker        Dataset = "ticker_24h"
	Book          Dataset = "best_quote"
	Liquidation   Dataset = "liquidation_observed"
	symbolReserve         = 16 << 10
	readerReserve         = 2 << 10
	readerLimit           = 512
	bucketCount           = 12
)

type Contract struct {
	Key         domain.InstrumentKey `json:"instrument"`
	Status      string               `json:"status"`
	Pair        string               `json:"pair,omitempty"`
	BaseAsset   string               `json:"base_asset"`
	QuoteAsset  string               `json:"quote_asset"`
	MarginAsset string               `json:"margin_asset"`
	TickSize    domain.Decimal       `json:"tick_size"`
	StepSize    domain.Decimal       `json:"step_size"`
	Onboard     domain.Timestamp     `json:"onboard"`
	Delivery    domain.Timestamp     `json:"delivery"`
}

type Value struct {
	Name        string         `json:"name"`
	SourceField string         `json:"source_field"`
	Kind        string         `json:"kind"`
	Unit        string         `json:"unit,omitempty"`
	Quality     domain.Quality `json:"quality"`
	Reason      string         `json:"reason,omitempty"`
	Value       any            `json:"value"` // immutable exact Decimal, integer, string or nil
}

// A bucket counts received, accepted order snapshot messages, not executions,
// unique liquidation orders or total market liquidation activity.
type LiquidationBucket struct {
	Start        time.Time `json:"start"`
	BuyMessages  uint64    `json:"buy_messages"`
	SellMessages uint64    `json:"sell_messages"`
}

type View struct {
	Instrument domain.InstrumentKey `json:"instrument"`
	Dataset    Dataset              `json:"dataset"`
	Quality    domain.Quality       `json:"quality"`
	Reason     string               `json:"reason,omitempty"`
	Source     string               `json:"source"`
	Times      domain.EvidenceTimes `json:"times"`
	Generation uint64               `json:"generation,omitempty"`
	Contract   *Contract            `json:"contract,omitempty"`
	Fields     []Value              `json:"fields,omitempty"`
	Buckets    []LiquidationBucket  `json:"observed_buckets,omitempty"`
	Partial    bool                 `json:"partial,omitempty"`
}

type record struct {
	times      domain.EvidenceTimes
	event      time.Time
	generation uint64
	sequence   int64
	digest     [32]byte
	fields     []Value
	invalid    bool
}
type entry struct {
	contract    Contract
	quarantined bool
	data        [4]record
	buckets     [bucketCount]LiquidationBucket
}
type routeState struct {
	Connected        bool   `json:"connected"`
	Generation       uint64 `json:"generation"`
	Connections      uint64 `json:"connections"`
	Disconnects      uint64 `json:"disconnects"`
	Accepted         uint64 `json:"accepted"`
	Rejected         uint64 `json:"rejected"`
	OlderOrDuplicate uint64 `json:"older_or_duplicate"`
	ExcludedCM       uint64 `json:"excluded_cm"`
	Unlisted         uint64 `json:"unlisted"`
}
type EngineStatus struct {
	ClockGate               ClockGateStatus    `json:"clock_gate"`
	ClockQueueReservedBytes int64              `json:"clock_queue_reserved_bytes"`
	CatalogAt               domain.Timestamp   `json:"catalog_at"`
	CatalogReady            bool               `json:"catalog_ready"`
	Symbols                 int                `json:"symbols"`
	Quarantined             int                `json:"quarantined"`
	Subscriptions           int                `json:"subscriptions"`
	CacheBudgetBytes        int64              `json:"cache_budget_bytes"`
	ReservedBytes           int64              `json:"reserved_bytes"`
	MaxSymbols              int                `json:"max_symbols"`
	Market                  routeState         `json:"market"`
	Public                  routeState         `json:"public"`
	Fresh                   map[Dataset]int    `json:"fresh_symbols"`
	AcceptedByDataset       map[Dataset]uint64 `json:"accepted_by_dataset"`
	CatalogRefreshFailures  uint64             `json:"catalog_refresh_failures"`
	Running                 bool               `json:"running"`
}

// Engine owns a single active universe and one latest record per L1 dataset.
// A logical cache reservation bounds retained entries, not Go heap or RSS.
type Engine struct {
	mu                     sync.Mutex
	clock                  domain.Clock
	clockGate              clockGate
	clockReserve           int64
	budgetBytes            int64
	l2Reserve              int64
	l3Reserve              int64
	l3                     *L3
	l2                     *L2
	maxSymbols             int
	catalogAt              time.Time
	catalogObserved        time.Time
	catalogEpoch           uint64
	catalogRefreshFailures uint64
	accepted               map[Dataset]uint64
	entries                map[string]*entry
	routes                 [2]routeState
	subs                   map[*Subscription]struct{}
	caps                   map[string]Capability
	running                bool
	used                   bool
	refresh                chan struct{}
}

func NewEngine(clock domain.Clock, cacheMiB int64) (*Engine, error) {
	if clock == nil || cacheMiB < 2 || cacheMiB > 1<<30 {
		return nil, fmt.Errorf("invalid L1 cache: minimum 2 MiB")
	}
	budget := cacheMiB << 20
	limit := min(int64(maxRows), (budget-readerReserve*readerLimit)/symbolReserve)
	if limit < 1 {
		return nil, fmt.Errorf("cache too small")
	}
	caps, err := Plan("BTCUSDT", "2026-12-14")
	if err != nil {
		return nil, err
	}
	e := &Engine{clock: clock, budgetBytes: budget, maxSymbols: int(limit), entries: map[string]*entry{}, subs: map[*Subscription]struct{}{}, caps: map[string]Capability{}, refresh: make(chan struct{}, 1), accepted: map[Dataset]uint64{Metadata: 0, Mark: 0, Ticker: 0, Book: 0, Liquidation: 0}}
	for _, c := range caps {
		if c.Transport == "ws" {
			e.caps[c.Path] = c
		}
	}
	return e, nil
}
func timestamp(t time.Time) domain.Timestamp { v, _ := domain.NewTimestamp(t); return v }
func atMS(row any, path string) (time.Time, bool) {
	x, ok := lookup(row, path)
	n, ok2 := x.(json.Number)
	if !ok || !ok2 {
		return time.Time{}, false
	}
	i, err := n.Int64()
	if err != nil || i < 946684800000 || i >= 10000000000000 {
		return time.Time{}, false
	}
	return time.UnixMilli(i).UTC(), true
}
func exact(row any, path string) domain.Decimal {
	x, _ := lookup(row, path)
	var s string
	switch v := x.(type) {
	case string:
		s = v
	case json.Number:
		s = string(v)
	}
	d, _ := domain.ParseDecimal(s)
	return d
}
func nonnegative(d domain.Decimal) bool { return d.Known() && !strings.HasPrefix(d.String(), "-") }
func positive(d domain.Decimal) bool    { return nonnegative(d) && d.String() != "0" }
func safeText(s string) bool {
	return s != "" && len(s) <= 128 && strings.TrimSpace(s) == s && !strings.ContainsAny(s, "\x00\r\n\t")
}

// ReplaceCatalog is atomic. Invalid/oversized snapshots do not publish a partial universe.
func (e *Engine) replaceCatalog(raw []byte, observed time.Time, epoch uint64) error {
	if len(raw) > maxBody {
		return fmt.Errorf("catalog too large")
	}
	v, err := decode(raw)
	if err != nil {
		return err
	}
	x, ok := lookup(v, "symbols")
	list, ok2 := x.([]any)
	if !ok || !ok2 || len(list) == 0 || len(list) > maxRows {
		return fmt.Errorf("invalid catalog size")
	}
	next := make(map[string]*entry)
	seen := make(map[string]bool)
	for _, row := range list {
		s, status := symbolAt(row, "symbol"), textAt(row, "status")
		if !safeText(s) || !safeText(status) || seen[s] {
			return fmt.Errorf("invalid/duplicate catalog identity")
		}
		seen[s] = true
		if status != "TRADING" {
			continue
		}
		c := Contract{Pair: textAt(row, "pair"), Key: domain.InstrumentKey{Venue: "binance", Market: "usdm", ContractType: textAt(row, "contractType"), Symbol: s}, Status: status, BaseAsset: textAt(row, "baseAsset"), QuoteAsset: textAt(row, "quoteAsset"), MarginAsset: textAt(row, "marginAsset"), TickSize: exact(row, "filters.PRICE_FILTER.tickSize"), StepSize: exact(row, "filters.LOT_SIZE.stepSize")}
		on, known := atMS(row, "onboardDate")
		delivery, _ := atMS(row, "deliveryDate")
		c.Onboard = timestamp(on)
		c.Delivery = timestamp(delivery)
		if (c.Pair != "" && !safeText(c.Pair)) || !safeText(c.Key.ContractType) || c.Key.Validate() != nil || !safeText(c.BaseAsset) || !safeText(c.QuoteAsset) || !safeText(c.MarginAsset) || !positive(c.TickSize) || !positive(c.StepSize) || !known || on.After(observed) {
			return fmt.Errorf("invalid active contract metadata for %s", s)
		}
		if len(next) >= e.maxSymbols {
			return fmt.Errorf("market cache capacity exceeded; no partial catalog")
		}
		next[s] = &entry{contract: c}
	}
	if len(next) == 0 {
		return fmt.Errorf("empty active catalog")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clock.Now()
	if epoch != e.catalogEpoch || observed.IsZero() || observed.After(now) || (!e.catalogAt.IsZero() && observed.Before(e.catalogAt)) {
		return domain.ErrConflict
	}
	for s, n := range next {
		if old := e.entries[s]; old != nil && !old.quarantined && old.contract == n.contract {
			next[s] = old
		}
	}
	e.entries = next
	e.catalogAt = now
	e.catalogObserved = observed
	e.notifyAll()
	return nil
}
func routeFor(d Dataset) (int, int, bool) {
	switch d {
	case Mark:
		return 0, 0, true
	case Ticker:
		return 0, 1, true
	case Book:
		return 1, 2, true
	case Liquidation:
		return 0, 3, true
	default:
		return 0, 0, false
	}
}
func (e *Engine) catalogReady(now time.Time) bool {
	return !e.catalogAt.IsZero() && !now.Before(e.catalogAt) && now.Sub(e.catalogAt) <= 30*time.Minute
}
func (e *Engine) setConnected(route int) uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := &e.routes[route]
	r.Generation++
	r.Connected = true
	r.Connections++
	e.notifyAll()
	return r.Generation
}
func (e *Engine) setDisconnected(route int, generation uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := &e.routes[route]
	if r.Generation != generation || !r.Connected {
		return
	}
	r.Connected = false
	r.Disconnects++
	e.notifyAll()
}
func (e *Engine) notifyAll() {
	for s := range e.subs {
		s.signal()
	}
}
func (e *Engine) notify(symbol string, d Dataset) {
	for s := range e.subs {
		if s.key.Symbol == symbol && s.dataset == d {
			s.signal()
		}
	}
}

func streamDataset(stream string) (Dataset, int, bool) {
	switch stream {
	case "!markPrice@arr@1s":
		return Mark, 0, true
	case "!ticker@arr":
		return Ticker, 0, true
	case "!bookTicker":
		return Book, 1, true
	case "!forceOrder@arr":
		return Liquidation, 0, true
	case "!contractInfo":
		return Metadata, 0, true
	}
	return "", 0, false
}

// Stable L1 field names are independent of Binance wire abbreviations;
// SourceField and Unit preserve provenance and interpretation.
var normalizedFields = map[Dataset]map[string]string{
	Mark:        {"s": "symbol", "E": "event_time", "p": "mark_price", "i": "index_price", "r": "funding_rate", "T": "next_funding_time", "ap": "mark_moving_average", "P": "estimated_settlement_price", "st": "source_market_type"},
	Ticker:      {"s": "symbol", "E": "event_time", "c": "last_price", "P": "price_change_percent", "h": "high_price", "l": "low_price", "v": "base_volume", "q": "quote_volume", "n": "trade_count", "st": "source_market_type", "o": "open_price", "p": "price_change", "w": "weighted_average_price", "O": "window_start", "C": "window_end"},
	Book:        {"s": "symbol", "u": "update_id", "b": "bid_price", "B": "bid_quantity", "a": "ask_price", "A": "ask_quantity", "E": "event_time", "T": "transaction_time", "st": "source_market_type"},
	Liquidation: {"o.s": "symbol", "E": "event_time", "o.S": "order_side", "o.q": "order_quantity", "o.z": "accumulated_fill_quantity", "o.ap": "average_fill_price", "o.T": "order_trade_time", "o.st": "source_market_type"},
}

func normalizedName(d Dataset, path string) string { return normalizedFields[d][path] }

// ingest accepts only combined, known route frames; protocol errors cause the
// caller to disconnect, invalidating the entire route until new samples arrive.
func (e *Engine) ingest(route int, generation uint64, raw []byte, observed time.Time) error {
	if len(raw) > maxBody {
		return fmt.Errorf("frame too large")
	}
	v, err := decode(raw)
	if err != nil {
		return err
	}
	for _, p := range []string{"code", "data.code"} {
		if x, ok := lookup(v, p); ok {
			if n, ok := x.(json.Number); ok && (n == "-1003" || n == "-1008") {
				return fmt.Errorf("%w: websocket source code %s", domain.ErrRateLimited, n)
			}
		}
	}
	stream := textAt(v, "stream")
	d, want, ok := streamDataset(stream)
	if !ok || want != route {
		return fmt.Errorf("unexpected stream on route")
	}
	data, ok := lookup(v, "data")
	if !ok {
		return fmt.Errorf("missing stream data")
	}
	rs, err := rows(data, "")
	if err != nil || len(rs) > maxRows {
		return fmt.Errorf("invalid frame rows")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	r := &e.routes[route]
	if !r.Connected || r.Generation != generation {
		return domain.ErrGap
	}
	now := e.clock.Now()
	if observed.IsZero() || observed.After(now) {
		return domain.ErrConflict
	}
	c := e.caps[stream]
	limit := sourceTimeLimit(observed, now)
	for _, row := range rs {
		s := symbolAt(row, c.SymbolPath)
		typ, exists := lookup(row, c.TypePath)
		if exists && typ != nil {
			n, ok := typ.(json.Number)
			if ok && string(n) == "2" {
				r.ExcludedCM++
				continue
			}
			if !ok || string(n) != "1" {
				r.Rejected++
				continue
			}
		}
		n := e.entries[s]
		if textAt(row, "e") != c.Event {
			r.Rejected++
			if n != nil {
				if _, idx, ok := routeFor(d); ok {
					n.data[idx].invalid = true
					e.notify(s, d)
				}
			}
			continue
		}
		event, eventOK := atMS(row, "E")
		if d == Book && !eventOK {
			event, eventOK = atMS(row, "T")
		}
		if !eventOK || event.After(limit) {
			r.Rejected++
			if n != nil {
				if _, idx, ok := routeFor(d); ok {
					n.data[idx].invalid = true
					e.notify(s, d)
				}
			}
			continue
		}
		if d == Metadata {
			if e.clock.Now().Before(now) {
				return domain.ErrConflict
			}
			// A contract event is not a complete metadata replacement. Quarantine
			// matching instruments even on status/type changes until REST confirms.
			// For unknown identity, only an explicit UM event may request refresh.
			if n == nil && !(exists && typ == json.Number("1")) {
				r.Unlisted++
				continue
			}
			e.catalogEpoch++
			if n != nil {
				n.quarantined = true
				e.notifyAll()
			}
			select {
			case e.refresh <- struct{}{}:
			default:
			}
			r.Accepted++
			e.accepted[d]++
			continue
		}
		if n == nil || n.quarantined || !e.catalogReady(now) {
			r.Unlisted++
			continue
		}
		_, idx, _ := routeFor(d)
		old := &n.data[idx]
		schema := c.Fields
		if d == Ticker {
			schema = append(append([]Field{}, schema...), optional(dec("o", "open", "quote/base")), optional(dec("p", "price change absolute", "quote/base")), optional(dec("w", "weighted average", "quote/base")), optional(ms("O", "window start")), optional(ms("C", "window end")))
		}
		fields, valid := sampleFields(row, schema)
		for _, f := range fields {
			if normalizedName(d, f.Path) == "" {
				valid = false
			}
		}
		seq := int64(0)
		if d == Book {
			x, _ := lookup(row, "u")
			if num, ok := x.(json.Number); ok {
				seq, _ = num.Int64()
			}
			valid = valid && seq > 0
			if trade, ok := atMS(row, "T"); ok && trade.After(limit) {
				valid = false
			}
		}
		if d == Liquidation {
			st := domain.Side(textAt(row, "o.S"))
			trade, ok := atMS(row, "o.T")
			valid = valid && st.Valid() && ok && !trade.After(event) && nonnegative(exact(row, "o.z")) && nonnegative(exact(row, "o.q")) && nonnegative(exact(row, "o.ap"))
		}
		if d == Mark {
			valid = valid && positive(exact(row, "p")) && positive(exact(row, "i"))
		}
		if d == Ticker {
			for _, p := range []string{"c", "h", "l", "v", "q"} {
				valid = valid && nonnegative(exact(row, p))
			}
			for _, p := range []string{"O", "C"} {
				if t, ok := atMS(row, p); ok && t.After(limit) {
					valid = false
				}
			}
			if cmp, err := exact(row, "l").Cmp(exact(row, "h")); err != nil || cmp > 0 {
				valid = false
			}
			a, _ := lookup(row, "n")
			if num, ok := a.(json.Number); ok {
				count, err := num.Int64()
				valid = valid && err == nil && count >= 0
			} else {
				valid = false
			}
		}
		if d == Book {
			valid = valid && positive(exact(row, "b")) && positive(exact(row, "a")) && nonnegative(exact(row, "A")) && nonnegative(exact(row, "B"))
			cmp, err := exact(row, "b").Cmp(exact(row, "a"))
			valid = valid && err == nil && cmp <= 0
		}
		// Sequence is authoritative for best-quote order; no inference of
		// contiguous IDs on this change-only feed. Other feeds use event time.
		if old.generation == generation && (event.Before(old.event) || (d == Book && seq > 0 && seq < old.sequence)) {
			r.OlderOrDuplicate++
			continue
		}
		if !valid {
			old.invalid = true
			r.Rejected++
			e.notify(s, d)
			continue
		}
		wire, err := json.Marshal(row)
		if err != nil {
			return err
		}
		digest := sha256.Sum256(wire)
		if old.generation == generation && (d == Book && seq == old.sequence || d != Book && event.Equal(old.event)) {
			if digest != old.digest {
				old.invalid = true
				r.Rejected++
				e.notify(s, d)
			} else {
				r.OlderOrDuplicate++
			}
			continue
		}
		values := make([]Value, 0, len(fields))
		for _, f := range fields {
			quality := domain.QualityKnown
			if f.Status != "observed" {
				quality = domain.QualityMissing
			}
			values = append(values, Value{Name: normalizedName(d, f.Path), SourceField: f.Path, Kind: f.Kind, Unit: f.Unit, Quality: quality, Reason: f.Reason, Value: f.Value})
		}
		available := e.clock.Now()
		if available.Before(now) {
			return domain.ErrConflict
		}
		if previous, ok := old.times.AvailableAt.Time(); ok && old.generation == generation && available.Before(previous) {
			return domain.ErrConflict
		}
		if d == Liquidation {
			if old.generation != generation {
				n.buckets = [bucketCount]LiquidationBucket{}
			}
			b := event.Truncate(time.Minute)
			i := int(b.Unix() / 60 % bucketCount)
			bucket := &n.buckets[i]
			if !bucket.Start.Equal(b) {
				*bucket = LiquidationBucket{Start: b}
			}
			if textAt(row, "o.S") == "BUY" {
				bucket.BuyMessages++
			} else {
				bucket.SellMessages++
			}
		}
		*old = record{times: domain.EvidenceTimes{EventTime: timestamp(event), SourceTime: timestamp(event), ObservedAt: timestamp(observed), CollectedAt: timestamp(observed), ProcessedAt: timestamp(available), AvailableAt: timestamp(available)}, event: event, generation: generation, sequence: seq, digest: digest, fields: values}
		r.Accepted++
		e.accepted[d]++
		e.notify(s, d)
	}
	return nil
}

func ttl(d Dataset) time.Duration {
	switch d {
	case Mark:
		return 5 * time.Second
	case Ticker:
		return 30 * time.Second
	case Book:
		return 15 * time.Second
	case Liquidation:
		return bucketCount * time.Minute
	default:
		return 30 * time.Minute
	}
}
func (e *Engine) Read(key domain.InstrumentKey, d Dataset, asOf time.Time) View {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.read(key, d, asOf)
}
func (e *Engine) read(key domain.InstrumentKey, d Dataset, asOf time.Time) View {
	v := View{Instrument: key, Dataset: d, Quality: domain.QualityUnknown, Source: "binance_usdm"}
	fail := func(q domain.Quality, reason string) View { v.Quality = q; v.Reason = reason; return v }
	if asOf.IsZero() || asOf.After(e.clock.Now()) {
		return fail(domain.QualityUnknown, "invalid_as_of")
	}
	if !e.catalogReady(asOf) {
		return fail(domain.QualityUnknown, "catalog_unavailable_at_as_of")
	}
	n := e.entries[key.Symbol]
	if n == nil || n.contract.Key != key {
		return fail(domain.QualityMissing, "instrument_not_active_in_catalog")
	}
	if n.quarantined {
		return fail(domain.QualityUnknown, "contract_refresh_required")
	}
	if d == Metadata {
		c := n.contract
		v.Contract = &c
		v.Times = domain.EvidenceTimes{AvailableAt: timestamp(e.catalogAt), ObservedAt: timestamp(e.catalogObserved), CollectedAt: timestamp(e.catalogObserved), ProcessedAt: timestamp(e.catalogAt)}
		v.Quality = domain.QualityKnown
		return v
	}
	route, idx, ok := routeFor(d)
	if !ok {
		return fail(domain.QualityUnsupported, "not_an_l1_dataset")
	}
	r := e.routes[route]
	old := n.data[idx]
	if !r.Connected {
		return fail(domain.QualityUnknown, "route_disconnected")
	}
	if old.generation != r.Generation {
		return fail(domain.QualityUnknown, "waiting_for_sample_in_current_generation")
	}
	if old.invalid {
		return fail(domain.QualityConflict, "invalid_or_conflicting_source_sample")
	}
	if !old.times.AvailableBy(asOf) {
		return fail(domain.QualityUnknown, "no_sample_available_at_as_of")
	}
	if asOf.Sub(old.event) > ttl(d) {
		return fail(domain.QualityStale, "source_event_expired")
	}
	v.Quality = domain.QualityKnown
	v.Times = old.times
	v.Generation = old.generation
	v.Fields = append([]Value(nil), old.fields...)
	if d == Liquidation {
		v.Partial = true
		for _, b := range n.buckets {
			if !b.Start.IsZero() && !b.Start.After(asOf) && b.Start.After(asOf.Truncate(time.Minute).Add(-bucketCount*time.Minute)) {
				v.Buckets = append(v.Buckets, b)
			}
		}
		sort.Slice(v.Buckets, func(i, j int) bool { return v.Buckets[i].Start.Before(v.Buckets[j].Start) })
	}
	return v
}
func (e *Engine) Instruments() []domain.InstrumentKey {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []domain.InstrumentKey
	if e.catalogReady(e.clock.Now()) {
		for _, n := range e.entries {
			if !n.quarantined {
				out = append(out, n.contract.Key)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Symbol < out[j].Symbol })
	return out
}

// Subscription is a coalesced change notification, not an event log. Consumers
// read latest using their decision time. A slow consumer cannot grow a queue.
type Subscription struct {
	engine  *Engine
	key     domain.InstrumentKey
	dataset Dataset
	updates chan struct{}
}

func (s *Subscription) Updates() <-chan struct{} { return s.updates }
func (s *Subscription) signal() {
	select {
	case s.updates <- struct{}{}:
	default:
	}
}
func (s *Subscription) Close() {
	e := s.engine
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, ok := e.subs[s]; ok {
		delete(e.subs, s)
		close(s.updates)
	}
}
func (e *Engine) Subscribe(key domain.InstrumentKey, d Dataset) (*Subscription, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if d != Metadata {
		if _, _, ok := routeFor(d); !ok {
			return nil, domain.ErrUnsupported
		}
	}
	if n := e.entries[key.Symbol]; !e.catalogReady(e.clock.Now()) || n == nil || n.quarantined || n.contract.Key != key {
		return nil, domain.ErrNotReady
	}
	if len(e.subs) >= readerLimit {
		return nil, fmt.Errorf("reader capacity exceeded")
	}
	s := &Subscription{engine: e, key: key, dataset: d, updates: make(chan struct{}, 1)}
	e.subs[s] = struct{}{}
	s.signal()
	return s, nil
}
func (e *Engine) Status() EngineStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	now := e.clock.Now()
	s := EngineStatus{ClockGate: e.clockGate.status(), ClockQueueReservedBytes: e.clockReserve, Running: e.running, CatalogRefreshFailures: e.catalogRefreshFailures, AcceptedByDataset: make(map[Dataset]uint64, len(e.accepted)), CatalogAt: timestamp(e.catalogAt), CatalogReady: e.catalogReady(now), Symbols: len(e.entries), Subscriptions: len(e.subs), CacheBudgetBytes: e.budgetBytes, ReservedBytes: e.clockReserve + e.l2Reserve + e.l3Reserve + int64(len(e.entries)*symbolReserve+len(e.subs)*readerReserve), MaxSymbols: e.maxSymbols, Market: e.routes[0], Public: e.routes[1], Fresh: map[Dataset]int{Mark: 0, Ticker: 0, Book: 0, Liquidation: 0}}
	for d, count := range e.accepted {
		s.AcceptedByDataset[d] = count
	}
	for _, n := range e.entries {
		if n.quarantined {
			s.Quarantined++
		}
		for _, d := range []Dataset{Mark, Ticker, Book, Liquidation} {
			if e.read(n.contract.Key, d, now).Quality == domain.QualityKnown {
				s.Fresh[d]++
			}
		}
	}
	return s
}
