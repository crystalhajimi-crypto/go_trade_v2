package backtest

import (
	"context"
	"encoding/json"
	"errors"
)

// Service owns one immutable completed run. M08 can index services by run_id.
// Only application wiring may inject a verifier; callers supply config alone.
type Service struct{ result *Report }

func Execute(ctx context.Context, c Config, src VerifiedSource) (Service, error) {
	r, err := Run(ctx, c, src)
	if err != nil {
		return Service{}, err
	}
	return Service{r}, nil
}

type page struct {
	Version string `json:"api_version"`
	Status  string `json:"status"`
	ID      string `json:"run_id,omitempty"`
	Section string `json:"section,omitempty"`
	Total   int    `json:"total"`
	Next    *int   `json:"next_cursor"`
	Data    any    `json:"data"`
}

// Query returns serialized copies and never invokes a data provider.
func (s Service) Query(section string, cursor, limit int) (json.RawMessage, error) {
	p := page{Version: "v1", Status: "upstream_not_ready"}
	r := s.result
	if r == nil {
		return json.Marshal(p)
	}
	if cursor < 0 || limit < 1 || limit > 500 {
		return nil, errors.New("invalid pagination")
	}
	p.Status = "ready"
	p.ID = r.Config.RunID
	p.Section = section
	var err error
	switch section {
	case "summary":
		if cursor != 0 {
			return nil, errors.New("invalid summary cursor")
		}
		p.Total = 1
		p.Data = map[string]any{"version": r.Version, "strategy": r.Strategy, "config": r.Config, "receipts": r.Evidence, "summary": r.Summary, "simulation_only": true}
	case "trades":
		err = slicePage(&p, r.Trades, cursor, limit)
	case "positions":
		err = slicePage(&p, r.Positions, cursor, limit)
	case "equity_curve":
		err = slicePage(&p, r.Curve, cursor, limit)
	case "funding":
		err = slicePage(&p, r.Funding, cursor, limit)
	case "audit":
		err = slicePage(&p, r.Audit, cursor, limit)
	default:
		return nil, errors.New("unknown section")
	}
	if err != nil {
		return nil, err
	}
	return json.Marshal(p)
}
func slicePage[T any](p *page, x []T, start, limit int) error {
	p.Total = len(x)
	if start > len(x) {
		return errors.New("invalid cursor")
	}
	end := min(start+limit, len(x))
	p.Data = x[start:end]
	if end < len(x) {
		p.Next = &end
	}
	return nil
}
