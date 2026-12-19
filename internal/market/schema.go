// Package market contains M02's source-scoped market data facilities.
// The probe schemas are diagnostic mappings, not production market-reader contracts.
package market

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

type Field struct {
	Path                 string `json:"wire_path"`
	Name                 string `json:"meaning"`
	Kind                 string `json:"kind"`
	Unit                 string `json:"unit,omitempty"`
	Required             bool   `json:"required"`
	ZeroTimestampMissing bool   `json:"zero_timestamp_missing,omitempty"`
}

type Capability struct {
	ID         string  `json:"id"`
	Transport  string  `json:"transport"`
	Route      string  `json:"route"`
	Path       string  `json:"path"`
	RowsPath   string  `json:"rows_path,omitempty"`
	Fields     []Field `json:"fields,omitempty"`
	Event      string  `json:"event,omitempty"`
	SymbolPath string  `json:"symbol_path,omitempty"`
	TypePath   string  `json:"symbol_type_path,omitempty"`
	Note       string  `json:"note,omitempty"`
}

func field(path, name, kind, unit string) Field {
	return Field{Path: path, Name: name, Kind: kind, Unit: unit, Required: true}
}
func optional(f Field) Field { f.Required = false; return f }

// optionalFundingTime recognizes exchange-observed T=0 as unknown, not epoch.
func optionalFundingTime(path, name string) Field {
	f := optional(ms(path, name))
	f.ZeroTimestampMissing = true
	return f
}
func dec(path, name, unit string) Field { return field(path, name, "decimal", unit) }
func ms(path, name string) Field        { return field(path, name, "milliseconds", "UTC Unix ms") }
func str(path, name string) Field       { return field(path, name, "string", "") }
func integer(path, name string) Field   { return field(path, name, "integer", "") }
func arr(path, name string) Field       { return field(path, name, "array", "") }

const restBase = "https://fapi.binance.com"
const wsBase = "wss://fstream.binance.com"
const archiveBase = "https://data.binance.vision"

// Plan enumerates fixed, public USD-M candidate routes. The metadata describes
// documented fields; a successful sample is not proof of complete coverage.
func Plan(symbol, archiveDate string) ([]Capability, error) {
	if len(symbol) < 2 || len(symbol) > 32 || strings.Trim(symbol, "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_") != "" {
		return nil, fmt.Errorf("invalid uppercase symbol")
	}
	date, err := time.Parse("2006-01-02", archiveDate)
	if err != nil || date.After(time.Now().UTC()) {
		return nil, fmt.Errorf("invalid archive date")
	}
	lower := strings.ToLower(symbol)
	var out []Capability
	rest := func(id, path, rows, note string, fields ...Field) {
		out = append(out, Capability{ID: id, Transport: "rest", Route: restBase, Path: path, RowsPath: rows, Fields: fields, Note: note})
	}
	ws := func(id, route, stream, event, symbolPath, typePath, note string, fields ...Field) {
		out = append(out, Capability{ID: id, Transport: "ws", Route: wsBase + route, Path: stream, Event: event, SymbolPath: symbolPath, TypePath: typePath, Fields: fields, Note: note})
	}
	rest("server_time", "/fapi/v1/time", "", "source time, not local arrival", ms("serverTime", "server clock"))
	rest("exchange_info", "/fapi/v1/exchangeInfo", "symbols", "latest listing; inspect actual filters, not pricePrecision as tick size; not historical metadata",
		str("symbol", "instrument symbol"), str("contractType", "contract type"), str("status", "listing status"), str("baseAsset", "base asset"), str("quoteAsset", "quote asset"), str("marginAsset", "settlement/margin asset"), ms("onboardDate", "onboard date"), optional(ms("deliveryDate", "scheduled delivery")), arr("filters", "exchange filters"), dec("filters.PRICE_FILTER.tickSize", "price tick", "quote/base"), dec("filters.LOT_SIZE.stepSize", "quantity step", "base"), optional(dec("filters.LOT_SIZE.minQty", "minimum quantity", "base")))
	rest("mark_price", "/fapi/v1/premiumIndex?symbol="+symbol, "", "funding rate is fractional, not percentage", str("symbol", "instrument"), dec("markPrice", "mark price", "quote/base"), dec("indexPrice", "index price", "quote/base"), optional(dec("lastFundingRate", "latest funding rate", "fraction")), optionalFundingTime("nextFundingTime", "scheduled funding"), ms("time", "source time"))
	rest("ticker_24h", "/fapi/v1/ticker/24hr?symbol="+symbol, "", "rolling 24h, not UTC day", str("symbol", "instrument"), dec("lastPrice", "last traded price", "quote/base"), dec("priceChangePercent", "rolling change", "percent"), dec("highPrice", "high", "quote/base"), dec("lowPrice", "low", "quote/base"), dec("volume", "base volume", "base"), dec("quoteVolume", "quote volume", "quote"), ms("closeTime", "window end"), integer("count", "trade count"))
	rest("book_ticker", "/fapi/v1/ticker/bookTicker?symbol="+symbol, "", "best quote only", str("symbol", "instrument"), dec("bidPrice", "best bid", "quote/base"), dec("bidQty", "bid quantity", "base"), dec("askPrice", "best ask", "quote/base"), dec("askQty", "ask quantity", "base"), optional(ms("time", "source time")))
	rest("depth_snapshot", "/fapi/v1/depth?symbol="+symbol+"&limit=5", "", "snapshot sample only; no sequence reconstruction", integer("lastUpdateId", "snapshot sequence"), arr("bids", "bid levels"), arr("asks", "ask levels"), optional(ms("E", "message time")), optional(ms("T", "transaction time")))
	rest("open_interest", "/fapi/v1/openInterest?symbol="+symbol, "", "quantity, not net long/short", str("symbol", "instrument"), dec("openInterest", "open interest", "base"), ms("time", "source time"))
	rest("open_interest_hist", "/futures/data/openInterestHist?symbol="+symbol+"&period=5m&limit=2", "", "short documented retention; sample does not prove historical coverage", str("symbol", "instrument"), dec("sumOpenInterest", "open interest", "base"), dec("sumOpenInterestValue", "open interest notional", "quote"), ms("timestamp", "period timestamp"))
	for _, p := range []struct{ id, path string }{{"global_account_ratio", "globalLongShortAccountRatio"}, {"top_account_ratio", "topLongShortAccountRatio"}, {"top_position_ratio", "topLongShortPositionRatio"}} {
		rest(p.id, "/futures/data/"+p.path+"?symbol="+symbol+"&period=5m&limit=2", "", "ratio is source aggregate, account vs position denominators differ; anonymous access probed only", str("symbol", "instrument"), dec("longShortRatio", "long/short ratio", "ratio"), dec("longAccount", "long share (source field)", "fraction"), dec("shortAccount", "short share (source field)", "fraction"), ms("timestamp", "period timestamp"))
	}
	rest("taker_ratio", "/futures/data/takerlongshortRatio?symbol="+symbol+"&period=5m&limit=2", "", "aggressor volume is not position side", dec("buySellRatio", "taker buy/sell ratio", "ratio"), dec("buyVol", "taker buy volume", "source quantity"), dec("sellVol", "taker sell volume", "source quantity"), ms("timestamp", "period timestamp"))
	rest("basis", "/futures/data/basis?pair="+symbol+"&contractType=PERPETUAL&period=5m&limit=2", "", "PERPETUAL pair query; verify available contract", str("pair", "pair"), str("contractType", "contract type"), dec("basis", "basis", "quote/base"), dec("basisRate", "basis rate", "fraction"), dec("futuresPrice", "futures price", "quote/base"), dec("indexPrice", "index price", "quote/base"), ms("timestamp", "period timestamp"))
	rest("funding_history", "/fapi/v1/fundingRate?symbol="+symbol+"&limit=2", "", "settled funding observations", str("symbol", "instrument"), dec("fundingRate", "settled funding rate", "fraction"), ms("fundingTime", "settlement time"), optional(dec("markPrice", "settlement mark", "quote/base")))
	priceKline := []Field{ms("0", "open time"), dec("1", "open", "quote/base"), dec("2", "high", "quote/base"), dec("3", "low", "quote/base"), dec("4", "close", "quote/base"), ms("6", "close time")}
	tradeKline := append(append([]Field{}, priceKline...), dec("5", "base volume", "base"), dec("7", "quote turnover", "quote"), integer("8", "trade count"), dec("9", "taker buy base", "base"), dec("10", "taker buy quote", "quote"))
	rest("trade_klines", "/fapi/v1/klines?symbol="+symbol+"&interval=1m&limit=2", "", "latest bar may still be open; probe never declares final", tradeKline...)
	rest("mark_klines", "/fapi/v1/markPriceKlines?symbol="+symbol+"&interval=1m&limit=2", "", "price bars; ignore placeholder volume", priceKline...)
	rest("index_klines", "/fapi/v1/indexPriceKlines?pair="+symbol+"&interval=1m&limit=2", "", "pair not symbol; ignore placeholder volume", priceKline...)
	rest("agg_trades", "/fapi/v1/aggTrades?symbol="+symbol+"&limit=2", "", "aggregated, not underlying individual fills", integer("a", "aggregate id"), dec("p", "price", "quote/base"), dec("q", "quantity", "base"), integer("f", "first trade id"), integer("l", "last trade id"), ms("T", "trade time"), field("m", "buyer is maker", "boolean", ""))
	ws("mark_stream", "/market", "!markPrice@arr@1s", "markPriceUpdate", "s", "st", "arrays may be partial or mixed UM/CM; T is future settlement, not event time",
		str("s", "symbol"), ms("E", "source event time"), dec("p", "mark price", "quote/base"), dec("i", "index price", "quote/base"), optional(dec("r", "funding rate", "fraction")), optionalFundingTime("T", "next funding time"), optional(dec("ap", "mark moving average", "quote/base")), optional(dec("P", "estimated settlement price", "quote/base")), optional(integer("st", "symbol type")))
	ws("ticker_stream", "/market", "!ticker@arr", "24hrTicker", "s", "st", "changed tickers only; rolling 24h", str("s", "symbol"), ms("E", "event time"), dec("c", "last price", "quote/base"), dec("P", "price change", "percent"), dec("h", "high", "quote/base"), dec("l", "low", "quote/base"), dec("v", "base volume", "base"), dec("q", "quote volume", "quote"), integer("n", "trade count"), optional(integer("st", "symbol type")))
	ws("liquidation_stream", "/market", "!forceOrder@arr", "forceOrder", "o.s", "o.st", "observed snapshots only; silence is not zero liquidations", str("o.s", "symbol"), ms("E", "event time"), str("o.S", "liquidation order side"), dec("o.q", "original quantity", "source quantity"), dec("o.z", "accumulated fill", "source quantity"), dec("o.ap", "average fill price", "quote/base"), ms("o.T", "order trade time"), optional(integer("o.st", "symbol type")))
	ws("contract_stream", "/market", "!contractInfo", "contractInfo", "s", "st", "event-driven; no message does not prove unsupported", str("s", "symbol"), ms("E", "event time"), str("ct", "contract type"), str("cs", "contract status"), optional(ms("ot", "onboard time")), optional(ms("dt", "delivery time")), optional(integer("st", "symbol type")))
	ws("kline_stream", "/market", lower+"@kline_1m", "kline", "s", "st", "only k.x true indicates final bar", str("s", "symbol"), ms("E", "event time"), ms("k.t", "bar open"), ms("k.T", "bar close"), dec("k.o", "open", "quote/base"), dec("k.h", "high", "quote/base"), dec("k.l", "low", "quote/base"), dec("k.c", "close", "quote/base"), dec("k.v", "base volume", "base"), dec("k.q", "quote volume", "quote"), integer("k.n", "trade count"), dec("k.V", "taker buy base", "base"), dec("k.Q", "taker buy quote", "quote"), field("k.x", "bar closed", "boolean", ""), optional(integer("st", "symbol type")))
	ws("agg_trade_stream", "/market", lower+"@aggTrade", "aggTrade", "s", "st", "m=true buyer maker, not trading position direction", str("s", "symbol"), ms("E", "event time"), integer("a", "aggregate id"), dec("p", "price", "quote/base"), dec("q", "quantity", "base"), integer("f", "first trade id"), integer("l", "last trade id"), ms("T", "trade time"), field("m", "buyer is maker", "boolean", ""), optional(integer("st", "symbol type")))
	ws("book_stream", "/public", "!bookTicker", "bookTicker", "s", "st", "changed best quotes; not full depth", str("s", "symbol"), integer("u", "update id"), dec("b", "best bid", "quote/base"), dec("B", "bid quantity", "base"), dec("a", "best ask", "quote/base"), dec("A", "ask quantity", "base"), optional(ms("E", "event time")), optional(ms("T", "transaction time")), optional(integer("st", "symbol type")))
	ws("depth_stream", "/public", lower+"@depth@100ms", "depthUpdate", "s", "st", "sequence pu/u/U observed; reconstruction not yet implemented", str("s", "symbol"), ms("E", "event time"), integer("U", "first update id"), integer("u", "last update id"), integer("pu", "previous last update id"), arr("b", "bid updates"), arr("a", "ask updates"), optional(integer("st", "symbol type")))
	for _, data := range []string{"klines", "markPriceKlines", "indexPriceKlines", "aggTrades"} {
		dir := symbol
		name := symbol + "-" + data + "-" + archiveDate + ".zip"
		if data != "aggTrades" {
			dir += "/1m"
			name = symbol + "-1m-" + archiveDate + ".zip"
		}
		out = append(out, Capability{ID: "archive_" + data, Transport: "archive", Route: archiveBase, Path: "/data/futures/um/daily/" + data + "/" + dir + "/" + name + ".CHECKSUM", Note: "checksum sidecar only; zip existence/content/range not verified"})
	}
	return out, nil
}

type FieldSample struct {
	Field
	Status             string `json:"status"`
	Reason             string `json:"reason,omitempty"`
	Value              any    `json:"value"`
	InvalidSourceValue any    `json:"invalid_source_value,omitempty"`
}

func decode(data []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("multiple or malformed JSON values")
	}
	return v, nil
}

func lookup(v any, path string) (any, bool) {
	if path == "" {
		return v, true
	}
	for _, part := range strings.Split(path, ".") {
		switch x := v.(type) {
		case map[string]any:
			var ok bool
			v, ok = x[part]
			if !ok {
				return nil, false
			}
		case []any:
			i, e := strconv.Atoi(part)
			if e == nil {
				if i < 0 || i >= len(x) {
					return nil, false
				}
				v = x[i]
			} else {
				// exchangeInfo filters are keyed by filterType, never by array order.
				var match any
				for _, item := range x {
					m, ok := item.(map[string]any)
					if ok && m["filterType"] == part {
						if match != nil {
							return nil, false
						}
						match = m
					}
				}
				if match == nil {
					return nil, false
				}
				v = match
			}
		default:
			return nil, false
		}
	}
	return v, true
}

func sampleFields(row any, fields []Field) ([]FieldSample, bool) {
	result := make([]FieldSample, 0, len(fields))
	valid := true
	for _, f := range fields {
		x, ok := lookup(row, f.Path)
		s := FieldSample{Field: f, Status: "missing", Reason: "field_absent"}
		if ok && x == nil {
			s.Reason = "source_null"
		}
		if ok && x != nil {
			s.Status = "invalid"
			s.Reason = "invalid_source_type_or_value"
			switch f.Kind {
			case "decimal":
				var raw string
				switch n := x.(type) {
				case string:
					raw = n
				case json.Number:
					raw = string(n)
				}
				if d, e := domain.ParseDecimal(raw); e == nil {
					s.Status = "observed"
					s.Value = d
				}
			case "integer", "milliseconds":
				if n, ok := x.(json.Number); ok {
					if i, e := n.Int64(); e == nil {
						if f.Kind == "milliseconds" && i == 0 && !f.Required && f.ZeroTimestampMissing {
							s.Status = "missing"
							s.Reason = "source_zero_timestamp"
						} else if f.Kind != "milliseconds" || (i >= 946684800000 && i < 10000000000000) {
							s.Status = "observed"
							s.Value = i
						}
					}
				}
			case "string":
				if v, ok := x.(string); ok && strings.TrimSpace(v) != "" && len(v) <= 256 {
					s.Status = "observed"
					s.Value = v
				}
			case "boolean":
				if v, ok := x.(bool); ok {
					s.Status = "observed"
					s.Value = v
				}
			case "array":
				if v, ok := x.([]any); ok {
					s.Status = "observed"
					s.Value = map[string]int{"length": len(v)}
				}
			}
		}
		if s.Status == "observed" {
			s.Reason = ""
		}
		if s.Status == "invalid" {
			switch raw := x.(type) {
			case string:
				if len(raw) <= 128 {
					s.InvalidSourceValue = raw
				}
			case json.Number:
				if len(raw) <= 128 {
					s.InvalidSourceValue = raw
				}
			case bool:
				s.InvalidSourceValue = raw
			}
		}
		if (f.Required && s.Status != "observed") || s.Status == "invalid" {
			valid = false
		}
		result = append(result, s)
	}
	return result, valid
}

func rows(v any, path string) ([]any, error) {
	if path != "" {
		var ok bool
		v, ok = lookup(v, path)
		if !ok {
			return nil, fmt.Errorf("missing rows path %s", path)
		}
	}
	switch x := v.(type) {
	case []any:
		return x, nil
	case map[string]any:
		return []any{x}, nil
	default:
		return nil, fmt.Errorf("unexpected response shape")
	}
}

func symbolAt(v any, path string) string {
	s := textAt(v, path)
	if len(s) > 128 || strings.TrimSpace(s) != s || strings.ContainsAny(s, "\x00\r\n\t") {
		return ""
	}
	return s
}

func textAt(v any, path string) string {
	x, _ := lookup(v, path)
	s, _ := x.(string)
	return s
}

// classifyMarket distinguishes explicit source types, exact REST catalog matches,
// and unknown identity; a quote suffix is never used as evidence of USD-M.
func classifyMarket(row any, c Capability, catalog map[string]bool) string {
	x, exists := lookup(row, c.TypePath)
	if exists && x != nil {
		if n, ok := x.(json.Number); ok {
			switch string(n) {
			case "1":
				return "um_explicit"
			case "2":
				return "cm_excluded"
			}
		}
		return "unknown"
	}
	if catalog[symbolAt(row, c.SymbolPath)] {
		return "um_catalog"
	}
	return "unknown"
}
