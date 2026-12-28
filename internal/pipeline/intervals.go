package pipeline

import (
	"sort"
	"strings"
	"time"
)

// Compare revisions only within a direction and opening timestamp. Retain
// the union of possible endpoints on ties so conflicts cannot leak past
// one window unnoticed. All computed intervals are retrospective.
type lifeInterval struct {
	p          Record
	start, end time.Time
	bad        bool
}

func intervals(records []Record) []lifeInterval {
	ps := append([]Record(nil), records...)
	sort.SliceStable(ps, func(i, j int) bool {
		a, b := ps[i], ps[j]
		if !instant(a.OpenTime).Equal(instant(b.OpenTime)) {
			return instant(a.OpenTime).Before(instant(b.OpenTime))
		}
		if left, right := strings.ToUpper(a.ReportedSide), strings.ToUpper(b.ReportedSide); left != right {
			return left < right
		}
		return instant(a.SourceTime).After(instant(b.SourceTime))
	})
	var out []lifeInterval
	for i := 0; i < len(ps); {
		p := ps[i]
		a, z := instant(p.OpenTime), instant(p.CloseTime)
		bad := a.IsZero() || !z.IsZero() && (z.Before(a) || strings.HasPrefix(strings.ToUpper(strings.TrimSpace(p.SourceStatus)), "OPEN"))
		j := i + 1
		for j < len(ps) && instant(ps[j].OpenTime).Equal(a) && strings.EqualFold(ps[j].ReportedSide, p.ReportedSide) {
			src := instant(ps[j].SourceTime)
			if src.IsZero() || src.Equal(instant(p.SourceTime)) {
				bad = true
				other := instant(ps[j].CloseTime)
				if other.IsZero() || !z.IsZero() && other.After(z) {
					z = other
				}
			}
			j++
		}
		out = append(out, lifeInterval{p, a, z, bad})
		i = j
	}
	// The furthest end (not just the adjacent one) detects nested positions.
	furthest := -1
	for i := range out {
		v := &out[i]
		if furthest >= 0 {
			f := &out[furthest]
			if f.end.IsZero() || !f.end.Before(v.start) {
				v.bad = true
				f.bad = true
			}
			if f.end.IsZero() || !v.end.IsZero() && !v.end.After(f.end) {
				continue
			}
		}
		furthest = i
	}
	return out
}
