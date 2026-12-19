package market

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const depthLimit = 1000
const depthBufferEvents = 128
const depthBufferLevels = 8192

type DepthLevel struct {
	Price    domain.Decimal `json:"price"`
	Quantity domain.Decimal `json:"quantity"`
}
type DepthView struct {
	Instrument   domain.InstrumentKey `json:"instrument"`
	Quality      domain.Quality       `json:"quality"`
	Reason       string               `json:"reason,omitempty"`
	Generation   uint64               `json:"generation"`
	LastUpdateID int64                `json:"last_update_id,omitempty"`
	AvailableAt  domain.Timestamp     `json:"available_at"`
	EventAt      domain.Timestamp     `json:"event_at"`
	ObservedAt   domain.Timestamp     `json:"observed_at"`
	Partial      bool                 `json:"partial"`
	BidBoundary  domain.Decimal       `json:"bid_boundary"`
	AskBoundary  domain.Decimal       `json:"ask_boundary"`
	Bids         []DepthLevel         `json:"bids,omitempty"`
	Asks         []DepthLevel         `json:"asks,omitempty"`
}
type depthDiff struct {
	first, last, prev int64
	event, observed   time.Time
	bids, asks        []DepthLevel
}
type depthBook struct {
	id                       int64
	lastDiff                 *depthDiff
	bids, asks               map[string]DepthLevel
	bidBoundary, askBoundary domain.Decimal
	event, available         time.Time
}
type depthCache struct {
	book         *depthBook
	pending      *depthBook
	buffer       []depthDiff
	bufferLevels int
	epoch        uint64
	reason       string
	lastAttempt  time.Time
	inflight     bool
}

func (d *depthCache) reset(reason string) {
	*d = depthCache{epoch: d.epoch + 1, reason: reason, lastAttempt: d.lastAttempt}
}

// Prices are positive, canonical finite decimals. Comparing the integer
// width and then lexical order gives exact ordering without float rounding.
func priceCmp(a, b domain.Decimal) int {
	x, y := a.String(), b.String()
	xw, _, _ := strings.Cut(x, ".")
	yw, _, _ := strings.Cut(y, ".")
	if len(xw) < len(yw) {
		return -1
	}
	if len(xw) > len(yw) {
		return 1
	}
	return strings.Compare(x, y)
}
func parseLevels(row any, key string, snapshot bool) ([]DepthLevel, error) {
	x, _ := lookup(row, key)
	rows, ok := x.([]any)
	if !ok || len(rows) > depthLimit*2 || snapshot && (len(rows) == 0 || len(rows) > depthLimit) {
		return nil, fmt.Errorf("invalid depth levels")
	}
	out := make([]DepthLevel, 0, len(rows))
	seen := map[string]bool{}
	for _, r := range rows {
		pair, ok := r.([]any)
		if !ok || len(pair) != 2 {
			return nil, fmt.Errorf("invalid depth pair")
		}
		ps, okp := pair[0].(string)
		qs, okq := pair[1].(string)
		p, ep := domain.ParseDecimal(ps)
		q, eq := domain.ParseDecimal(qs)
		if !okp || !okq || ep != nil || eq != nil || !positive(p) || !nonnegative(q) || snapshot && !positive(q) || seen[p.String()] {
			return nil, fmt.Errorf("invalid or duplicate depth price/quantity")
		}
		seen[p.String()] = true
		out = append(out, DepthLevel{p, q})
	}
	return out, nil
}
func parseDepthDiff(row any, observed time.Time) (depthDiff, error) {
	u, oku := l3ID(row, "u")
	U, okU := l3ID(row, "U")
	pu, okp := l3ID(row, "pu")
	e, oke := atMS(row, "E")
	b, eb := parseLevels(row, "b", false)
	a, ea := parseLevels(row, "a", false)
	if !oku || !okU || !okp || U > u || pu >= u || !oke || e.After(observed) || eb != nil || ea != nil {
		return depthDiff{}, fmt.Errorf("invalid depth update")
	}
	return depthDiff{first: U, last: u, prev: pu, event: e, bids: b, asks: a}, nil
}
func parseDepthSnapshot(raw []byte, symbol string) (*depthBook, error) {
	v, err := decode(raw)
	if err != nil {
		return nil, err
	}
	id, ok := l3ID(v, "lastUpdateId")
	b, eb := parseLevels(v, "bids", true)
	a, ea := parseLevels(v, "asks", true)
	if _, present := lookup(v, "symbol"); present && textAt(v, "symbol") != symbol {
		return nil, fmt.Errorf("snapshot symbol mismatch")
	}
	if !ok || eb != nil || ea != nil {
		return nil, fmt.Errorf("invalid depth snapshot")
	}
	book := &depthBook{id: id, bids: map[string]DepthLevel{}, asks: map[string]DepthLevel{}, bidBoundary: b[0].Price, askBoundary: a[0].Price}
	for _, x := range b {
		book.bids[x.Price.String()] = x
		if priceCmp(x.Price, book.bidBoundary) < 0 {
			book.bidBoundary = x.Price
		}
	}
	for _, x := range a {
		book.asks[x.Price.String()] = x
		if priceCmp(x.Price, book.askBoundary) > 0 {
			book.askBoundary = x.Price
		}
	}
	if !book.valid() {
		return nil, fmt.Errorf("crossed snapshot")
	}
	return book, nil
}
func (b *depthBook) valid() bool {
	if len(b.bids) == 0 || len(b.asks) == 0 || len(b.bids) > depthLimit*2 || len(b.asks) > depthLimit*2 {
		return false
	}
	var bid, ask domain.Decimal
	for _, x := range b.bids {
		if !bid.Known() || priceCmp(x.Price, bid) > 0 {
			bid = x.Price
		}
	}
	for _, x := range b.asks {
		if !ask.Known() || priceCmp(x.Price, ask) < 0 {
			ask = x.Price
		}
	}
	return priceCmp(bid, ask) < 0
}
func sameDepthDiff(a, b depthDiff) bool {
	return a.first == b.first && a.last == b.last && a.prev == b.prev && a.event.Equal(b.event) && slices.Equal(a.bids, b.bids) && slices.Equal(a.asks, b.asks)
}
func (b *depthBook) update(x depthDiff, at time.Time) bool {
	// Outside the original snapshot price coverage, absence of intervening
	// levels is unknown. Never extend the claimed known depth beyond it.
	for _, v := range x.bids {
		if priceCmp(v.Price, b.bidBoundary) < 0 {
			continue
		}
		if v.Quantity.String() == "0" {
			delete(b.bids, v.Price.String())
		} else {
			b.bids[v.Price.String()] = v
		}
	}
	for _, v := range x.asks {
		if priceCmp(v.Price, b.askBoundary) > 0 {
			continue
		}
		if v.Quantity.String() == "0" {
			delete(b.asks, v.Price.String())
		} else {
			b.asks[v.Price.String()] = v
		}
	}
	b.lastDiff = &x
	b.id = x.last
	b.event = x.event
	b.available = at
	return b.valid()
}
func (d *depthCache) queue(x depthDiff) bool {
	if len(d.buffer) >= depthBufferEvents || d.bufferLevels+len(x.bids)+len(x.asks) > depthBufferLevels {
		d.reset("depth_buffer_overflow")
		return false
	}
	d.buffer = append(d.buffer, x)
	d.bufferLevels += len(x.bids) + len(x.asks)
	return true
}

// bridge is USD-M futures's inclusive U <= snapshot id <= u rule. The
// first event is not subject to pu equality; all subsequent ones are.
func (d *depthCache) bridge(at time.Time) bool {
	if d.pending == nil {
		return true
	}
	b := d.pending
	bridged := false
	for _, x := range d.buffer {
		if !bridged {
			if x.last < b.id {
				continue
			}
			if x.first > b.id {
				d.reset("snapshot_bridge_gap")
				return false
			}
		} else {
			if x.last <= b.id {
				if x.last == b.id && b.lastDiff != nil && !sameDepthDiff(x, *b.lastDiff) {
					d.reset("conflicting_depth_update")
					return false
				}
				continue
			}
			if x.prev != b.id || x.event.Before(b.event) {
				d.reset("depth_sequence_gap")
				return false
			}
		}
		if !b.update(x, at) {
			d.reset("invalid_depth_book")
			return false
		}
		bridged = true
	}
	d.buffer = nil
	d.bufferLevels = 0
	if bridged {
		d.book = b
		d.pending = nil
		d.reason = ""
	}
	return true
}
func (d *depthCache) apply(x depthDiff, at time.Time) bool {
	if d.book == nil {
		return d.queue(x) && d.bridge(at)
	}
	b := d.book
	if x.last <= b.id {
		if x.last == b.id && b.lastDiff != nil && !sameDepthDiff(x, *b.lastDiff) {
			d.reset("conflicting_depth_update")
			return false
		}
		return true
	}
	if x.prev != b.id || x.event.Before(b.event) || at.Before(b.available) {
		d.reset("depth_sequence_gap")
		d.queue(x)
		return false
	}
	if !b.update(x, at) {
		d.reset("invalid_depth_book")
		return false
	}
	return true
}
func (d *depthCache) view(key domain.InstrumentKey, limit int, asOf time.Time, generation uint64) DepthView {
	v := DepthView{Instrument: key, Quality: domain.QualityUnknown, Reason: d.reason, Generation: generation, Partial: true}
	b := d.book
	if b == nil {
		return v
	}
	if asOf.Before(b.available) || asOf.Before(b.event) {
		v.Reason = "not_available_as_of"
		return v
	}
	if asOf.Sub(b.event) > 5*time.Second {
		v.Quality = domain.QualityStale
		v.Reason = "depth_stale"
		return v
	}
	v.Quality = domain.QualityKnown
	v.LastUpdateID = b.id
	v.EventAt = timestamp(b.event)
	if b.lastDiff != nil {
		v.ObservedAt = timestamp(b.lastDiff.observed)
	}
	v.AvailableAt = timestamp(b.available)
	v.BidBoundary = b.bidBoundary
	v.AskBoundary = b.askBoundary
	for _, x := range b.bids {
		v.Bids = append(v.Bids, x)
	}
	for _, x := range b.asks {
		v.Asks = append(v.Asks, x)
	}
	sort.Slice(v.Bids, func(i, j int) bool { return priceCmp(v.Bids[i].Price, v.Bids[j].Price) > 0 })
	sort.Slice(v.Asks, func(i, j int) bool { return priceCmp(v.Asks[i].Price, v.Asks[j].Price) < 0 })
	v.Bids = v.Bids[:min(limit, len(v.Bids))]
	v.Asks = v.Asks[:min(limit, len(v.Asks))]
	if len(v.Bids) < limit || len(v.Asks) < limit {
		v.Reason = "insufficient_known_price_coverage"
	}
	return v
}
