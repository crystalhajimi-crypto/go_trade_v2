package pipeline

import (
	"context"
	"fmt"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
	"regexp"
	"strings"
)

// PositionFields counts raw versions, including revisions. No account IDs,
// payloads, prices or individual quantities leave the input database.
type PositionFields struct {
	Rows    int            `json:"rows"`
	Fields  map[string]int `json:"non_null_fields"`
	Signals map[string]int `json:"observations"`
}
type PositionProbe map[string]*PositionFields

var fieldName = regexp.MustCompile("^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")

func (p PositionProbe) add(origin, source, kind string, m map[string]any) {
	group := origin + "/" + source + "/" + kind
	g := p[group]
	if g == nil {
		g = &PositionFields{Fields: map[string]int{}, Signals: map[string]int{}}
		p[group] = g
	}
	g.Rows++
	for k, v := range m {
		if v != nil && fieldName.MatchString(k) {
			g.Fields[k]++
		}
	}
	side := strings.ToUpper(strings.TrimSpace(str(m["side"])))
	pos := strings.ToUpper(strings.TrimSpace(str(m["positionSide"])))
	if kind == "position" || kind == "event" {
		if side == "LONG" || side == "SHORT" {
			g.Signals["side_"+side]++
			if str(m["side"]) != side {
				g.Signals["side_case_or_space"]++
			}
		}
	}
	if kind == "order" {
		switch side + "/" + pos {
		case "BUY/LONG", "SELL/SHORT":
			g.Signals["increase_"+pos]++
		case "BUY/SHORT", "SELL/LONG":
			g.Signals["decrease_"+pos]++
		case "BUY/BOTH", "SELL/BOTH":
			g.Signals["one_way_"+side]++
		default:
			g.Signals["unclassified_direction"]++
		}
	}
	if a := strings.ToUpper(strings.TrimSpace(str(m["action"]))); a != "" {
		switch a {
		case "OPEN", "ADD", "REDUCE", "CLOSE", "REVERSE", "INCREASE", "DECREASE", "开仓", "加仓", "减仓", "平仓", "反手":
			g.Signals["reported_"+a]++
		default:
			g.Signals["other_reported_action"]++
		}
	}
	if kind == "position" && source == "911quant" {
		if q, err := domain.ParseDecimal(scalar(m["quantity"])); err == nil && q.Known() {
			g.Signals["numeric_snapshot_qty"]++
		}
	}
	if kind == "event" {
		if m["baselineReady"] == true {
			g.Signals["baseline_ready_true"]++
		}
		if m["complete"] == true {
			g.Signals["complete_true"]++
		}
		before, e1 := domain.ParseDecimal(scalar(m["beforeQuantity"]))
		after, e2 := domain.ParseDecimal(scalar(m["afterQuantity"]))
		if e1 == nil && e2 == nil && before.Known() && after.Known() {
			g.Signals["numeric_pair"]++
			a, _ := sign(before)
			b, _ := sign(after)
			if a < 0 || b < 0 || (side != "LONG" && side != "SHORT") || strings.TrimSpace(str(m["quantityUnit"])) == "" {
				return
			}
			d, err := after.Sub(before)
			if err != nil {
				return
			}
			delta, _ := sign(d)
			label := "unchanged"
			switch {
			case a == 0 && b > 0:
				label = "open"
			case a > 0 && b == 0:
				label = "close"
			case delta > 0:
				label = "add"
			case delta < 0:
				label = "reduce"
			}
			g.Signals["pair_candidate_"+label]++
			if m["baselineReady"] == true && m["complete"] == true {
				g.Signals["pair_flags_ready"]++
			}
		}
	}
}

// ProbePositionFields reads the first response of each runtime content
// revision and/or individual compact evidence objects. Not an acceptance run.
func ProbePositionFields(ctx context.Context, opt Options) (PositionProbe, error) {
	p := PositionProbe{}
	if opt.Archive == "" && opt.Runtime == "" {
		return nil, fmt.Errorf("frozen input required")
	}
	var seed string
	for _, v := range []struct{ path, origin, query string }{
		{opt.Runtime, "runtime", `SELECT d.source,d.kind,d.first_path,d.content_hash,b.raw FROM m01_deep_revision d
 LEFT JOIN m01_request r ON r.id=d.first_request LEFT JOIN m01_payload b ON b.hash=r.response_hash WHERE d.kind IN ('order','position','event','history')`},
		{opt.Archive, "archive", `SELECT source,dataset,'',raw_hash,payload FROM m01_raw_evidence WHERE dataset IN ('order','position','event','history','radar:position','radar:event','radar:history')`},
	} {
		if v.path == "" {
			continue
		}
		stageLog(opt.Progress, "read-only position fields "+v.origin)
		s, err := openSnapshot(ctx, v.path, v.origin)
		if err != nil {
			return nil, err
		}
		defer s.db.Close()
		if v.origin == "runtime" {
			seed = s.seedHash
		} else if opt.Runtime != "" && seed != s.SHA256 {
			return nil, fmt.Errorf("seed mismatch")
		}
		rows, err := s.db.QueryContext(ctx, v.query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		n := 0
		for rows.Next() {
			var src, kind, path, hash string
			var raw []byte
			if err = rows.Scan(&src, &kind, &path, &hash, &raw); err != nil {
				return nil, err
			}
			kind = kindAlias(src, kind)
			if kind == "" {
				continue
			}
			if v.origin == "archive" {
				raw, err = unpack(raw)
				if err != nil || digest(raw) != hash {
					return nil, fmt.Errorf("archive hash mismatch")
				}
			}
			obj, err := decode(raw)
			if err != nil {
				return nil, err
			}
			obj, err = pathValue(obj, path)
			if err != nil {
				return nil, err
			}
			if v.origin == "runtime" {
				h, e := canonical(obj)
				if e != nil || h != hash {
					return nil, fmt.Errorf("runtime revision mismatch")
				}
			}
			m, err := object(obj)
			if err != nil {
				return nil, err
			}
			p.add(v.origin, src, kind, m)
			n++
			if n%10000 == 0 {
				stageLog(opt.Progress, fmt.Sprintf("position fields %s %d", v.origin, n))
			}
		}
		if err = rows.Err(); err != nil {
			return nil, err
		}
		if err = s.unchanged(ctx); err != nil {
			return nil, err
		}
	}
	return p, nil
}
