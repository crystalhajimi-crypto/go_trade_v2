package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const binanceBase = "https://www.binance.com/bapi/futures/v1/friendly/future/copy-trade"
const radarBase = "https://coin.911quant.com/api/public"

type deepHTTP struct {
	Method string
	URL    string
	Body   json.RawMessage
}

func radarID(id string) bool {
	n, err := strconv.ParseInt(id, 10, 64)
	return err == nil && n > 0 && strconv.FormatInt(n, 10) == id
}

// Funds are evidence from the actual detail and copier payloads, NOT an
// undocumented account API. Alias normalization prevents duplicate requests.
func canonicalEndpoint(source, id, endpoint string) (string, error) {
	if source == Binance && validID(id) {
		switch endpoint {
		case "funds":
			return "detail", nil
		case "detail", "orders", "positions", "copiers":
			return endpoint, nil
		}
	}
	if source == Radar {
		if id == "" {
			switch endpoint {
			case "traders", "events", "history":
				return endpoint, nil
			}
		}
		if radarID(id) {
			switch endpoint {
			case "detail", "funds", "positions", "trader_detail":
				return "trader_detail", nil
			}
		}
	}
	return "", fmt.Errorf("unsupported source/identity/endpoint")
}

func deepRequest(j DeepJob) (deepHTTP, error) {
	endpoint, err := canonicalEndpoint(j.Source, j.SourceID, j.Endpoint)
	if err != nil || endpoint != j.Endpoint || j.Page < 1 || j.Page > 100 {
		return deepHTTP{}, ErrConflict
	}
	r := deepHTTP{Method: http.MethodGet}
	if j.Source == Radar {
		r.URL = radarBase + "/" + endpoint
		if endpoint == "trader_detail" {
			r.URL = radarBase + "/traders/" + j.SourceID
		}
		return r, nil
	}
	switch endpoint {
	case "detail":
		r.URL = binanceBase + "/lead-portfolio/detail?portfolioId=" + url.QueryEscape(j.SourceID)
		return r, nil
	case "orders":
		if j.WindowStartMS == nil || j.WindowEndMS == nil || *j.WindowEndMS <= *j.WindowStartMS {
			return r, ErrConflict
		}
		r.URL = binanceBase + "/lead-portfolio/order-history"
		r.Body, err = json.Marshal(struct {
			PortfolioID string `json:"portfolioId"`
			StartTime   int64  `json:"startTime"`
			EndTime     int64  `json:"endTime"`
			PageSize    int    `json:"pageSize"`
			IndexValue  string `json:"indexValue,omitempty"`
		}{j.SourceID, *j.WindowStartMS, *j.WindowEndMS, 50, j.Cursor})
	case "positions", "copiers":
		size := 50
		r.URL = binanceBase + "/lead-portfolio/position-history"
		body := map[string]any{"portfolioId": j.SourceID, "pageNumber": j.Page, "pageSize": size}
		if endpoint == "copiers" {
			r.URL = binanceBase + "/lead-portfolio/copy-traders"
			body["pageSize"] = 30
			body["sort"] = "ALL_PNL"
			body["order"] = "DESC"
		}
		r.Body, err = json.Marshal(body)
	default:
		return r, ErrConflict
	}
	r.Method = http.MethodPost
	return r, err
}

type deepSender func(context.Context, deepHTTP) response

func newDeepSender() (deepSender, func()) {
	t := &http.Transport{Proxy: http.ProxyFromEnvironment, DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext, TLSHandshakeTimeout: 10 * time.Second, MaxResponseHeaderBytes: 64 << 10, DisableKeepAlives: true, DisableCompression: true}
	client := &http.Client{Transport: t, Timeout: 25 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return func(ctx context.Context, r deepHTTP) response {
		req, err := http.NewRequestWithContext(ctx, r.Method, r.URL, bytes.NewReader(r.Body))
		if err != nil {
			return response{reason: "request_build_failure"}
		}
		req.Header.Set("Accept", "application/json")
		req.Header.Set("Accept-Encoding", "identity")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "GoTradeV2/1.7")
		res, err := client.Do(req)
		if err != nil {
			return response{reason: "transport_error"}
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes+1))
		out := response{raw: raw, status: res.StatusCode, retry: res.Header.Get("Retry-After")}
		switch {
		case err != nil:
			out.reason = "body_read_failure"
		case len(raw) > maxResponseBytes:
			out.reason = "body_size_limit"
		case res.StatusCode != 200:
			out.reason = "http_failure"
		}
		return out
	}, t.CloseIdleConnections
}

type deepRecord struct {
	id, kind, key, hash, path string
	sourceTime                *string
}
type deepPage struct {
	records    []deepRecord
	total      *int
	nextCursor string
	complete   bool
	partial    string
	// List membership is positive direct evidence, not a Binance rank.
	radarList    bool
	lastUpdate   int64
	boundaryRisk bool
}

func arrayRows(raw json.RawMessage) ([]json.RawMessage, error) {
	var rows []json.RawMessage
	if err := json.Unmarshal(raw, &rows); err != nil || rows == nil {
		return nil, fmt.Errorf("missing array")
	}
	if len(rows) > 10000 {
		return nil, fmt.Errorf("array limit")
	}
	return rows, nil
}

func strField(m map[string]json.RawMessage, key string) string {
	var v string
	_ = json.Unmarshal(m[key], &v)
	return v
}
func positiveTime(m map[string]json.RawMessage, key string) (int64, error) {
	var v int64
	if err := json.Unmarshal(m[key], &v); err != nil || v <= 0 {
		return 0, fmt.Errorf("missing/invalid time")
	}
	return v, nil
}
func validateNested(raw []byte, depth int) error {
	if depth > 32 {
		return fmt.Errorf("JSON depth limit")
	}
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return fmt.Errorf("empty JSON")
	}
	switch raw[0] {
	case '{':
		m, err := uniqueObject(raw)
		if err != nil {
			return err
		}
		for _, v := range m {
			if err := validateNested(v, depth+1); err != nil {
				return err
			}
		}
	case '[':
		arr, err := arrayRows(raw)
		if err != nil {
			return err
		}
		for _, v := range arr {
			if err := validateNested(v, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}
func canonicalHash(raw []byte) (string, error) {
	if err := validateNested(raw, 0); err != nil {
		return "", err
	}

	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var out any
	if err := d.Decode(&out); err != nil {
		return "", err
	}
	v, err := json.Marshal(out)
	if err != nil {
		return "", err
	}
	return digest(v), nil
}

// UseNumber preserves precision. Validate known amount fields without
// manufacturing values for missing/null data. Raw strings/units remain intact.
func checkAmounts(m map[string]json.RawMessage, fields ...string) error {
	for _, f := range fields {
		v := m[f]
		if v == nil || string(v) == "null" {
			continue
		}
		if d, err := parsePNL(v); err != nil || !d.Known() {
			return fmt.Errorf("invalid amount %s", f)
		}
	}
	return nil
}
func addRecord(p *deepPage, raw json.RawMessage, id, kind, key, path, timeField string) error {
	if !validID(id) || !validID(key) || len(p.records) >= 10000 {
		return fmt.Errorf("record identity/size")
	}
	m, err := uniqueObject(raw)
	if err != nil {
		return err
	}
	h, err := canonicalHash(raw)
	if err != nil {
		return err
	}
	var at *string
	if v := m[timeField]; len(v) > 0 && string(v) != "null" {
		s := string(v)
		at = &s
	}
	p.records = append(p.records, deepRecord{id: id, kind: kind, key: key, hash: h, path: path, sourceTime: at})
	return nil
}

func parseDeep(j DeepJob, raw []byte) (deepPage, error) {
	if len(raw) == 0 || len(raw) > maxResponseBytes {
		return deepPage{}, fmt.Errorf("invalid payload size")
	}
	if j.Source == Radar {
		return parseRadar(j, raw)
	}
	p := deepPage{}
	obj, err := uniqueObject(raw)
	if err != nil {
		return p, err
	}
	if strField(obj, "code") != "000000" || string(obj["success"]) != "true" {
		return p, fmt.Errorf("source business failure")
	}
	data := obj["data"]
	m, err := uniqueObject(data)
	if err != nil {
		return p, err
	}
	if j.Endpoint == "detail" {
		if strField(m, "leadPortfolioId") != j.SourceID {
			return p, fmt.Errorf("identity mismatch")
		}
		if err := checkAmounts(m, "marginBalance", "copyAum", "copierPnl"); err != nil {
			return p, err
		}
		p.complete = true
		err = addRecord(&p, data, j.SourceID, "detail", "profile", "/data", "lastTradeTime")
		return p, err
	}
	var total *int
	if err := json.Unmarshal(m["total"], &total); err != nil || total == nil || *total < 0 {
		return p, fmt.Errorf("missing total")
	}
	p.total = total
	rows, err := arrayRows(m["list"])
	if err != nil {
		return p, err
	}
	size := 50
	if j.Endpoint == "copiers" {
		size = 30
	}
	if len(rows) > size || len(rows) > *total || (j.FirstTotal != nil && *j.FirstTotal != *total) {
		return p, fmt.Errorf("page total/length drift")
	}
	if j.Endpoint != "orders" && len(rows) != min(size, max(0, *total-(j.Page-1)*size)) {
		return p, fmt.Errorf("incomplete page")
	}
	seen := map[string]bool{}
	var prev int64
	for i, row := range rows {
		m, err := uniqueObject(row)
		if err != nil {
			return p, err
		}
		// Any explicit parent ID must agree with the requested subject.
		for _, field := range []string{"portfolioId", "leadPortfolioId"} {
			if v, ok := m[field]; ok && string(v) != "null" && strField(m, field) != j.SourceID {
				return p, fmt.Errorf("identity mismatch")
			}
		}
		var key, kind, at string
		switch j.Endpoint {
		case "orders":
			kind, at = "order", "orderUpdateTime"
			ts, err := positiveTime(m, "orderTime")
			if err != nil {
				return p, err
			}
			updated, err := positiveTime(m, at)
			if err != nil || updated < ts || j.WindowStartMS == nil || j.WindowEndMS == nil || updated < *j.WindowStartMS || updated > *j.WindowEndMS {
				return p, fmt.Errorf("order time/window")
			}
			if i > 0 && updated > prev {
				return p, fmt.Errorf("order update time drift")
			}
			if i == 0 && j.Cursor != "" {
				old, _ := strconv.ParseInt(j.Cursor, 10, 64)
				if updated > old {
					return p, fmt.Errorf("cross-page update time drift")
				}
				if updated == old {
					p.boundaryRisk = true
				}
			}
			if i > 0 && updated == prev && i == len(rows)-1 {
				p.boundaryRisk = true
			}
			prev = updated
			p.lastUpdate = updated
			if strField(m, "symbol") == "" || strField(m, "side") == "" {
				return p, fmt.Errorf("order identity fields")
			}
			if err := checkAmounts(m, "executedQty", "avgPrice", "totalPnl"); err != nil {
				return p, err
			}
			// No stable unique order ID is proven by the old API. Keep each distinct
			// content fingerprint, do not infer that equal-time orders are identical revisions.
			key, err = canonicalHash(row)
			if err != nil {
				return p, err
			}
		case "positions":
			kind, at, key = "position", "updateTime", strField(m, "positionId")
			if _, err := positiveTime(m, "opened"); err != nil {
				return p, err
			}
			if _, err := positiveTime(m, at); err != nil {
				return p, err
			}
			if strField(m, "symbol") == "" || strField(m, "side") == "" || strField(m, "status") == "" {
				return p, fmt.Errorf("position identity fields")
			}
			if err := checkAmounts(m, "avgCost", "avgClosePrice", "closingPnl", "maxOpenInterest", "closedVolume"); err != nil {
				return p, err
			}
		case "copiers":
			kind, at, key = "copier", "createTime", strField(m, "copyPortfolioId")
			if err := checkAmounts(m, "marginBalance", "totalPnl", "totalRoi"); err != nil {
				return p, err
			}
		default:
			return p, ErrConflict
		}
		if seen[key] {
			return p, fmt.Errorf("duplicate record in page")
		}
		seen[key] = true
		if err := addRecord(&p, row, j.SourceID, kind, key, fmt.Sprintf("/data/list/%d", i), at); err != nil {
			return p, err
		}
	}
	count := j.RowCount + len(rows)
	if count > *total {
		return p, fmt.Errorf("rows exceed total")
	}
	if j.Endpoint == "orders" {
		p.nextCursor = strField(m, "indexValue")
		if p.nextCursor != "" {
			n, err := strconv.ParseInt(p.nextCursor, 10, 64)
			if err != nil || n <= 0 || (len(rows) > 0 && n != p.lastUpdate) || (j.Cursor != "" && !decreasingCursor(j.Cursor, n)) {
				return p, fmt.Errorf("nondecreasing order cursor")
			}
		}
		if count == *total {
			p.complete = true
		} else if len(rows) == 0 || len(rows) < size || p.nextCursor == "" {
			p.partial = "order_coverage_unproven"
		}
	} else {
		p.complete = count == *total
	}
	return p, nil
}

func decreasingCursor(old string, next int64) bool {
	v, err := strconv.ParseInt(old, 10, 64)
	return err == nil && next < v
}

func parseRadar(j DeepJob, raw []byte) (deepPage, error) {
	p := deepPage{complete: true}
	appendRows := func(kind string, raw json.RawMessage, parent, path string) error {
		rows, err := arrayRows(raw)
		if err != nil {
			return err
		}
		for i, row := range rows {
			m, err := uniqueObject(row)
			if err != nil {
				return err
			}
			id := parent
			var key, at string
			if kind == "position" {
				symbol, side := strField(m, "symbol"), strField(m, "side")
				if symbol == "" || side == "" {
					return fmt.Errorf("position identity")
				}
				if v, ok := m["traderId"]; ok && string(v) != "null" && string(v) != parent {
					return fmt.Errorf("nested identity mismatch")
				}
				key, at = symbol+":"+side, "updatedAt"
			} else {
				id = string(m["traderId"])
				if !radarID(id) || (parent != "" && id != parent) {
					return fmt.Errorf("trader identity")
				}
				k := strField(m, "id")
				if k != "" {
					key = "s:" + k
				} else if k = string(m["id"]); radarID(k) {
					key = "n:" + k
				} else {
					return fmt.Errorf("record identity")
				}
				at = "sourceTime"
				if kind == "history" {
					at = "closedAt"
				}
			}
			if err := checkAmounts(m, "quantity", "price", "entryPrice", "closedQuantity", "exitPrice", "beforeQuantity", "afterQuantity", "equity", "marginBalance", "notional", "unrealizedPnl", "realizedPnl", "estimatedPnl"); err != nil {
				return err
			}
			if err := addRecord(&p, row, id, kind, key, fmt.Sprintf("%s/%d", path, i), at); err != nil {
				return err
			}
		}
		return nil
	}
	appendHistory := func(raw json.RawMessage, parent, path string) error {
		m, err := uniqueObject(raw)
		if err != nil {
			return err
		}
		// The old endpoint exposes limited/status, without guaranteed historical
		// extent or a cursor. Never mark a time range complete from this response.
		p.complete = false
		p.partial = "radar_history_extent_unknown"
		if string(m["limited"]) == "true" {
			p.partial = "radar_history_limited"
		}
		return appendRows("history", m["rows"], parent, path+"/rows")
	}
	appendTrader := func(raw json.RawMessage, expected, path string, detail bool) error {
		m, err := uniqueObject(raw)
		if err != nil {
			return err
		}
		id := string(m["id"])
		if !radarID(id) || (expected != "" && id != expected) || strField(m, "name") == "" {
			return fmt.Errorf("radar identity mismatch")
		}
		if err := checkAmounts(m, "equity", "marginBalance", "notional", "unrealizedPnl", "realizedPnl", "estimatedPnl"); err != nil {
			return err
		}
		if err := addRecord(&p, raw, id, "trader", "profile", path, "lastUpdatedAt"); err != nil {
			return err
		}
		if err := appendRows("position", m["positions"], id, path+"/positions"); err != nil {
			return err
		}
		if detail {
			if err := appendRows("event", m["events"], id, path+"/events"); err != nil {
				return err
			}
			return appendHistory(m["history"], id, path+"/history")
		}
		return nil
	}
	var err error
	switch j.Endpoint {
	case "traders":
		m, e := uniqueObject(raw)
		if e != nil {
			return p, e
		}
		rows, e := arrayRows(m["traders"])
		if e != nil {
			return p, e
		}
		p.radarList = true
		for i, row := range rows {
			if err = appendTrader(row, "", fmt.Sprintf("/traders/%d", i), false); err != nil {
				return p, err
			}
		}
	case "events":
		err = appendRows("event", raw, "", "")
		p.complete = false
		p.partial = "radar_event_extent_unknown"
	case "history":
		err = appendHistory(raw, "", "")
	case "trader_detail":
		err = appendTrader(raw, j.SourceID, "", true)
	default:
		err = ErrConflict
	}
	// Reject duplicate logical identities within a response, even if revisions differ.
	seen := map[string]bool{}
	for _, r := range p.records {
		k := strings.Join([]string{r.id, r.kind, r.key}, "\x00")
		if seen[k] {
			return p, fmt.Errorf("duplicate radar record")
		}
		seen[k] = true
	}
	return p, err
}
