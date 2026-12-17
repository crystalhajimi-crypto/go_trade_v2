package market

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const (
	maxBody   = 4 << 20
	maxRows   = 4096
	maxFrames = 4096
)

// Result is deliberately a bounded diagnostic sample, not a persistent snapshot.
type Result struct {
	Capability
	Status                  string                 `json:"status"`
	Reason                  string                 `json:"reason,omitempty"`
	SampleObservedAt        *time.Time             `json:"sample_observed_at,omitempty"`
	ConnectedAt             *time.Time             `json:"connected_at,omitempty"`
	RateLimits              []RateLimitSample      `json:"rate_limits,omitempty"`
	ObservedAt              *time.Time             `json:"observed_at,omitempty"`
	HTTPStatus              int                    `json:"http_status,omitempty"`
	UsedWeight              string                 `json:"used_weight_1m,omitempty"`
	RetryAfter              string                 `json:"retry_after,omitempty"`
	Rows                    int                    `json:"rows_observed"`
	ValidRows               int                    `json:"valid_rows"`
	InvalidRows             int                    `json:"invalid_rows"`
	UMRows                  int                    `json:"um_rows"`
	CMRows                  int                    `json:"cm_excluded_rows"`
	UnknownRows             int                    `json:"unknown_market_rows"`
	UniqueSymbols           int                    `json:"unique_um_symbols"`
	CatalogMatches          int                    `json:"active_catalog_matches"`
	Truncated               bool                   `json:"truncated"`
	Sample                  []FieldSample          `json:"field_sample,omitempty"`
	SampleMarket            string                 `json:"sample_market,omitempty"`
	SampleSymbol            string                 `json:"sample_symbol,omitempty"`
	Checksum                string                 `json:"archive_checksum,omitempty"`
	FieldCounts             map[string]FieldCounts `json:"field_counts,omitempty"`
	InvalidSample           []FieldSample          `json:"first_invalid_sample,omitempty"`
	InvalidSampleSymbol     string                 `json:"first_invalid_symbol,omitempty"`
	InvalidSampleObservedAt *time.Time             `json:"first_invalid_sample_observed_at,omitempty"`
	symbols                 map[string]bool
}

type FieldCounts struct {
	Observed             int `json:"observed"`
	Missing              int `json:"missing"`
	Invalid              int `json:"invalid"`
	ZeroTimestampMissing int `json:"zero_timestamp_missing"`
}

func (r *Result) countFields(fields []FieldSample, valid bool, symbol string) {
	if r.FieldCounts == nil {
		r.FieldCounts = map[string]FieldCounts{}
	}
	for _, f := range fields {
		c := r.FieldCounts[f.Path]
		switch f.Status {
		case "observed":
			c.Observed++
		case "missing":
			c.Missing++
			if f.Reason == "source_zero_timestamp" {
				c.ZeroTimestampMissing++
			}
		case "invalid":
			c.Invalid++
		}
		r.FieldCounts[f.Path] = c
	}
	if !valid && r.InvalidSample == nil {
		r.InvalidSample = fields
		r.InvalidSampleSymbol = symbol
		r.InvalidSampleObservedAt = r.ObservedAt
	}
}

type RateLimitSample struct {
	Type        string `json:"type"`
	Interval    string `json:"interval"`
	IntervalNum int64  `json:"interval_num"`
	Limit       int64  `json:"limit"`
}

func extractRateLimits(v any) []RateLimitSample {
	x, _ := lookup(v, "rateLimits")
	rows, ok := x.([]any)
	if !ok || len(rows) > 32 {
		return nil
	}
	var out []RateLimitSample
	for _, row := range rows {
		typ := textAt(row, "rateLimitType")
		interval := textAt(row, "interval")
		intervalV, _ := lookup(row, "intervalNum")
		limitV, _ := lookup(row, "limit")
		i, ok1 := intervalV.(json.Number)
		l, ok2 := limitV.(json.Number)
		if typ == "" || len(typ) > 64 || interval == "" || len(interval) > 64 || !ok1 || !ok2 {
			continue
		}
		num, e1 := i.Int64()
		lim, e2 := l.Int64()
		if e1 != nil || e2 != nil || num <= 0 || lim <= 0 {
			continue
		}
		out = append(out, RateLimitSample{typ, interval, num, lim})
	}
	return out
}

type Report struct {
	StartedAt     time.Time `json:"started_at"`
	FinishedAt    time.Time `json:"finished_at"`
	Live          bool      `json:"live"`
	Scope         string    `json:"scope"`
	Symbol        string    `json:"symbol"`
	ActiveCatalog int       `json:"active_catalog_symbols"`
	CatalogKnown  bool      `json:"catalog_known"`
	StoppedReason string    `json:"stopped_reason,omitempty"`
	Results       []Result  `json:"results"`
}

type Options struct {
	Live        bool
	Scope       string
	Symbol      string
	ArchiveDate string
	Only        string
	Window      time.Duration
	Progress    func(string)
}

func Select(caps []Capability, scope, only string) ([]Capability, error) {
	if scope != "all" && scope != "rest" && scope != "ws" && scope != "archive" {
		return nil, fmt.Errorf("invalid scope")
	}
	var out []Capability
	for _, c := range caps {
		if (scope == "all" || scope == c.Transport) && (only == "" || only == c.ID) {
			out = append(out, c)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("no matching capabilities")
	}
	return out, nil
}

type runner struct {
	client       *http.Client
	dialer       *websocket.Dialer
	spacing      time.Duration
	window       time.Duration
	lastRequest  time.Time
	catalog      map[string]bool // all exact exchangeInfo symbols, active flag as value
	catalogKnown bool
	targetSymbol string
}

func newRunner(window time.Duration) *runner {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.DisableKeepAlives = true // avoid transparent retry of a stale reused connection
	return &runner{
		client:  &http.Client{Transport: tr, Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		dialer:  &websocket.Dialer{Proxy: http.ProxyFromEnvironment, HandshakeTimeout: 12 * time.Second},
		spacing: 5 * time.Second, window: window, catalog: map[string]bool{},
	}
}

func (r *runner) pace(ctx context.Context) error {
	if wait := r.spacing - time.Since(r.lastRequest); !r.lastRequest.IsZero() && wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.lastRequest = time.Now()
	return nil
}

func blocked(status int) bool {
	return status == 403 || status == 418 || status == 429 || status == 451
}
func stopReason(status int, weight string) string {
	if blocked(status) {
		return fmt.Sprintf("access/rate protection HTTP %d; no retries or fallback", status)
	}
	if n, e := strconv.Atoi(weight); e == nil && n >= 300 {
		return "conservative IP weight ceiling reached (300/min observed); no further requests"
	}
	return ""
}
func responseStatus(status int) string {
	switch {
	case status == 401:
		return "anonymous_auth_required"
	case blocked(status):
		return "blocked"
	case status == 404:
		return "not_found"
	default:
		return "http_error"
	}
}

func stamp(res *Result) { now := time.Now().UTC(); res.ObservedAt = &now }
func header(res *Result, h *http.Response) {
	if h == nil {
		return
	}
	res.HTTPStatus = h.StatusCode
	res.UsedWeight = h.Header.Get("X-MBX-USED-WEIGHT-1M")
	res.RetryAfter = h.Header.Get("Retry-After")
}

func (r *runner) httpProbe(ctx context.Context, res *Result) string {
	if e := r.pace(ctx); e != nil {
		res.Status = "canceled"
		res.Reason = e.Error()
		return "canceled"
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, res.Route+res.Path, nil)
	if e != nil {
		res.Status = "invalid_request"
		res.Reason = e.Error()
		return "invalid request"
	}
	req.Header.Set("Accept", "application/json, text/plain")
	resp, e := r.client.Do(req)
	if e != nil {
		res.Status = "transport_error"
		res.Reason = e.Error()
		if ctx.Err() != nil {
			return "canceled"
		}
		return "transport failure; no further requests"
	}
	defer resp.Body.Close()
	header(res, resp)
	stamp(res)
	stop := stopReason(resp.StatusCode, res.UsedWeight)
	if stop == "" && resp.StatusCode != http.StatusOK && res.RetryAfter != "" {
		stop = "exchange requested backoff via Retry-After; stop"
	}
	if resp.StatusCode != http.StatusOK {
		res.Status = responseStatus(resp.StatusCode)
		res.Reason = fmt.Sprintf("HTTP %d", resp.StatusCode)
		return stop
	}
	limit := int64(maxBody)
	if res.Transport == "archive" {
		limit = 4096
	}
	body, e := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if e != nil {
		res.Status = "read_error"
		res.Reason = e.Error()
		return stop
	}
	if int64(len(body)) > limit {
		res.Status = "response_limit"
		res.Reason = "response exceeded diagnostic byte limit"
		return stop
	}
	stamp(res) // body received; distinct from exchange event/publication time
	if res.Transport == "archive" {
		tokens := strings.Fields(string(body))
		if len(tokens) != 2 || len(tokens[0]) != 64 || strings.TrimPrefix(tokens[1], "*") != strings.TrimSuffix(path.Base(res.Path), ".CHECKSUM") {
			res.Status = "invalid_checksum"
			res.Reason = "sidecar did not match planned archive filename"
			return stop
		}
		if _, e = hex.DecodeString(tokens[0]); e != nil {
			res.Status = "invalid_checksum"
			res.Reason = "invalid SHA256"
			return stop
		}
		res.Status = "checksum_observed"
		res.Checksum = strings.ToLower(tokens[0])
		return stop
	}
	v, e := decode(body)
	if e != nil {
		res.Status = "invalid_json"
		res.Reason = e.Error()
		return stop
	}
	if code, ok := lookup(v, "code"); ok {
		if n, ok := code.(json.Number); ok {
			if i, e := n.Int64(); e == nil && i < 0 {
				res.Status = "api_error"
				res.Reason = fmt.Sprintf("exchange error code %d", i)
				if i == -1003 || i == -1008 {
					return "exchange protection error; stop"
				}
				return stop
			}
		}
	}
	if res.ID == "exchange_info" {
		res.RateLimits = extractRateLimits(v)
	}
	rs, e := rows(v, res.RowsPath)
	if e != nil {
		res.Status = "invalid_shape"
		res.Reason = e.Error()
		return stop
	}
	if len(rs) == 0 {
		res.Status = "no_sample"
		res.Reason = "empty result; no coverage claim"
		return stop
	}
	if len(rs) > maxRows {
		res.Status = "response_limit"
		res.Reason = "too many rows"
		res.Truncated = true
		return stop
	}
	candidateCatalog := map[string]bool{}
	catalogValid := true
	for _, row := range rs {
		res.Rows++
		fields, valid := sampleFields(row, res.Fields)
		if valid {
			res.ValidRows++
		} else {
			res.InvalidRows++
		}
		symbol := symbolAt(row, "symbol")
		if symbol == "" {
			symbol = symbolAt(row, "pair")
		}
		res.countFields(fields, valid, symbol)
		if res.Sample == nil || (symbol == r.targetSymbol && res.SampleSymbol != r.targetSymbol) {
			res.Sample = fields
			res.SampleObservedAt = res.ObservedAt
			res.SampleSymbol = symbol
		}
		if res.ID == "exchange_info" {
			s := symbolAt(row, "symbol")
			status := textAt(row, "status")
			if _, dup := candidateCatalog[s]; dup || s == "" || status == "" || !valid {
				catalogValid = false
			} else {
				candidateCatalog[s] = status == "TRADING"
			}
		}
	}
	if res.ID == "exchange_info" && catalogValid && len(candidateCatalog) > 0 {
		r.catalog = candidateCatalog
		r.catalogKnown = true
	}
	if res.InvalidRows > 0 {
		res.Status = "schema_mismatch"
		res.Reason = "at least one row has a missing required or invalid observed field"
	} else {
		res.Status = "sample_valid"
	}
	return stop
}

func (r *runner) observeWS(res *Result, data any) {
	rs, e := rows(data, "")
	if e != nil {
		res.InvalidRows++
		return
	}
	if len(rs) > maxRows {
		res.Truncated = true
		res.InvalidRows++
		return
	}
	for _, row := range rs {
		res.Rows++
		if textAt(row, "e") != res.Event {
			res.InvalidRows++
			continue
		}
		// Source type 1/2 is preferred; exact catalog membership is a fallback.
		// Active membership is separately counted, and missing type stays unknown otherwise.
		market := classifyMarket(row, res.Capability, r.catalog)
		switch market {
		case "cm_excluded":
			res.CMRows++
			continue
		case "unknown":
			res.UnknownRows++
		default:
			res.UMRows++
			s := symbolAt(row, res.SymbolPath)
			if res.symbols == nil {
				res.symbols = map[string]bool{}
			}
			if s != "" && !res.symbols[s] {
				if len(res.symbols) >= maxRows {
					res.Truncated = true
				} else {
					res.symbols[s] = true
					if r.catalog[s] {
						res.CatalogMatches++
					}
				}
			}
		}
		fields, valid := sampleFields(row, res.Fields)
		if valid {
			res.ValidRows++
		} else {
			res.InvalidRows++
		}
		// Retain first representative row, replacing unknown market with UM evidence if it arrives.
		res.countFields(fields, valid, symbolAt(row, res.SymbolPath))
		if res.Sample == nil || (res.SampleMarket == "unknown" && market != "unknown") {
			res.Sample = fields
			res.SampleObservedAt = res.ObservedAt
			res.SampleMarket = market
			res.SampleSymbol = symbolAt(row, res.SymbolPath)
		}
	}
	res.UniqueSymbols = len(res.symbols)
}

func (r *runner) wsProbe(ctx context.Context, results []*Result) string {
	if len(results) == 0 {
		return ""
	}
	if e := r.pace(ctx); e != nil {
		return "canceled"
	}
	streams := make([]string, 0, len(results))
	byStream := map[string]*Result{}
	for _, res := range results {
		streams = append(streams, res.Path)
		byStream[res.Path] = res
	}
	url := results[0].Route + "/stream?streams=" + strings.Join(streams, "/")
	conn, resp, e := r.dialer.DialContext(ctx, url, nil)
	if e != nil {
		reason := "websocket connection failed; no retry"
		for _, res := range results {
			header(res, resp)
			stamp(res)
			res.Status = "transport_error"
			res.Reason = e.Error()
			if resp != nil && blocked(resp.StatusCode) {
				res.Status = "blocked"
				reason = stopReason(resp.StatusCode, res.UsedWeight)
			}
		}
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return reason
	}
	defer conn.Close()
	connected := time.Now().UTC()
	for _, res := range results {
		header(res, resp)
		res.ConnectedAt = &connected
	}
	stopCancel := context.AfterFunc(ctx, func() { conn.Close() })
	defer stopCancel()
	conn.SetReadLimit(maxBody)
	deadline := time.Now().Add(r.window)
	conn.SetReadDeadline(deadline)
	endReason := ""
	for frames := 0; frames < maxFrames; frames++ {
		kind, raw, e := conn.ReadMessage()
		if e != nil {
			if ctx.Err() != nil {
				endReason = "canceled"
			} else if time.Now().Before(deadline) {
				endReason = "connection closed before observation window ended"
			}
			break
		}
		if kind != websocket.TextMessage {
			continue
		}
		v, e := decode(raw)
		if e != nil {
			endReason = "invalid combined frame"
			break
		}
		stream := textAt(v, "stream")
		if res := byStream[stream]; res != nil {
			d, ok := lookup(v, "data")
			if !ok {
				res.InvalidRows++
				continue
			}
			stamp(res)
			r.observeWS(res, d)
		} else {
			endReason = "unexpected combined stream frame"
			break
		}
		if frames == maxFrames-1 {
			endReason = "diagnostic frame cap reached"
		}
	}
	for _, res := range results {
		res.symbols = nil
		switch {
		case res.InvalidRows > 0:
			res.Status = "schema_mismatch"
			res.Reason = "invalid frame or observed field"
		case res.ValidRows > 0 && res.UMRows > 0:
			res.Status = "sample_valid"
		case res.ValidRows > 0:
			res.Status = "observed_unclassified"
			res.Reason = "sample observed but no confirmed USD-M identity"
		case res.CMRows > 0:
			res.Status = "only_cm_observed"
			res.Reason = "COIN-M excluded; no USD-M sample"
		default:
			res.Status = "no_sample"
			res.Reason = "no matching event within bounded observation; not evidence of unsupported stream or zero events"
		}
		if endReason != "" {
			res.Truncated = true
			res.Reason = strings.TrimSpace(res.Reason + "; " + endReason)
		}
	}
	if ctx.Err() != nil {
		return "canceled"
	}
	if endReason != "" && endReason != "diagnostic frame cap reached" {
		return endReason + "; no retry"
	}
	return ""
}

// Run is plan-only unless Live is explicitly true. It never opens storage,
// sends credentials, places orders, or runs the M01 collector.
func Run(ctx context.Context, opts Options) (Report, error) {
	report := Report{StartedAt: time.Now().UTC(), Live: opts.Live, Scope: opts.Scope, Symbol: opts.Symbol}
	if opts.Window < time.Second || opts.Window > 30*time.Second {
		return report, fmt.Errorf("websocket window must be 1-30 seconds")
	}
	caps, e := Plan(opts.Symbol, opts.ArchiveDate)
	if e != nil {
		return report, e
	}
	caps, e = Select(caps, opts.Scope, opts.Only)
	if e != nil {
		return report, e
	}
	for _, c := range caps {
		report.Results = append(report.Results, Result{Capability: c, Status: "not_run"})
	}
	if !opts.Live {
		report.FinishedAt = time.Now().UTC()
		return report, nil
	}
	r := newRunner(opts.Window)
	r.targetSymbol = opts.Symbol
	defer r.client.CloseIdleConnections()
	for i := range report.Results {
		res := &report.Results[i]
		if res.Transport != "rest" {
			continue
		}
		if report.StoppedReason == "" {
			if opts.Progress != nil {
				opts.Progress("probing " + res.ID)
			}
			report.StoppedReason = r.httpProbe(ctx, res)
			if opts.Progress != nil {
				opts.Progress(res.ID + ": " + res.Status)
			}
		}
	}
	for _, route := range []string{wsBase + "/market", wsBase + "/public"} {
		var group []*Result
		for i := range report.Results {
			res := &report.Results[i]
			if res.Transport == "ws" && res.Route == route {
				group = append(group, res)
			}
		}
		if report.StoppedReason == "" {
			if len(group) > 0 && opts.Progress != nil {
				opts.Progress("probing " + route)
			}
			report.StoppedReason = r.wsProbe(ctx, group)
			if opts.Progress != nil {
				for _, res := range group {
					opts.Progress(res.ID + ": " + res.Status)
				}
			}
		}
	}
	for i := range report.Results {
		res := &report.Results[i]
		if res.Transport == "archive" && report.StoppedReason == "" {
			if opts.Progress != nil {
				opts.Progress("probing " + res.ID)
			}
			report.StoppedReason = r.httpProbe(ctx, res)
			if opts.Progress != nil {
				opts.Progress(res.ID + ": " + res.Status)
			}
		}
	}
	for _, active := range r.catalog {
		if active {
			report.ActiveCatalog++
		}
	}
	report.CatalogKnown = r.catalogKnown
	if report.StoppedReason != "" {
		for i := range report.Results {
			res := &report.Results[i]
			if res.Status == "not_run" {
				res.Reason = report.StoppedReason
			}
		}
	}
	report.FinishedAt = time.Now().UTC()
	return report, nil
}

// SuccessfulSamples returns sorted IDs which had actual valid observations.
// Archive sidecars are not considered validated archive samples.
func (r Report) SuccessfulSamples() []string {
	var out []string
	for _, res := range r.Results {
		if res.Status == "sample_valid" && !res.Truncated {
			out = append(out, res.ID)
		}
	}
	sort.Strings(out)
	return out
}
