package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/collector"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const m01Help = `m01 init <new-runtime-db> <verified-compact-db> --verified [--observe100 720h] [--observe1000 336h] [--max-gap 48h] [--max-batch-age 30m]
m01 inspect-guard <old-project-root>
m01 takeover <runtime-db> <old-project-root> --old-stopped
m01 status <runtime-db>
m01 schedule <runtime-db> <interval e.g. 24h>
m01 schedule-tick <runtime-db> --live
m01 ranking <runtime-db> <batch-id> --live
m01 job|pause|resume|cancel <runtime-db> <batch-id>
m01 recover <runtime-db>
m01 authorize <runtime-db> <source> <source-id> <capability>
m01 latest <runtime-db> [limit]
m01 events <runtime-db> [after-id] [limit]`

func runM01(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-help" || args[0] == "--help" {
		fmt.Fprintln(stdout, m01Help)
		return 0
	}
	result, err := m01Command(ctx, args, stderr)
	if err != nil {
		fmt.Fprintf(stderr, "M01 operation failed: %v\n", err)
		// A failed live batch can still have durable job evidence.
		if result != nil {
			_ = json.NewEncoder(stdout).Encode(result)
		}
		return 1
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func m01Command(ctx context.Context, args []string, stderr io.Writer) (any, error) {
	clock := domain.RealClock{}
	if len(args) == 2 && args[0] == "inspect-guard" {
		return collector.InspectGuard(args[1], clock.Now().UnixMilli())
	}
	if len(args) >= 4 && args[0] == "init" {
		flags := flag.NewFlagSet("m01 init", flag.ContinueOnError)
		flags.SetOutput(stderr)
		p := collector.DefaultPolicy()
		verified := flags.Bool("verified", false, "confirm the compact evidence file independently passed reconciliation")
		flags.DurationVar(&p.Observe100, "observe100", p.Observe100, "observed time outside Top100")
		flags.DurationVar(&p.Observe1000, "observe1000", p.Observe1000, "observed time outside Top1000")
		flags.DurationVar(&p.MaxGap, "max-gap", p.MaxGap, "maximum comparable publication gap")
		flags.DurationVar(&p.MaxBatchAge, "max-batch-age", p.MaxBatchAge, "maximum duration of one ranking batch")
		if err := flags.Parse(args[3:]); err != nil {
			return nil, err
		}
		if !*verified || flags.NArg() != 0 {
			return nil, fmt.Errorf("explicit --verified confirmation required")
		}
		s, err := collector.Create(ctx, args[1], args[2], clock, p)
		if err != nil {
			return nil, err
		}
		defer s.Close()
		return s.Status(ctx)
	}
	if len(args) < 2 {
		return nil, fmt.Errorf("invalid M01 arguments; use m01 -help")
	}
	switch args[0] {
	case "takeover":
		if len(args) != 4 || args[3] != "--old-stopped" {
			return nil, fmt.Errorf("takeover requires --old-stopped")
		}
	case "schedule":
		if len(args) != 3 {
			return nil, fmt.Errorf("schedule interval required")
		}
	case "schedule-tick":
		if len(args) != 3 || args[2] != "--live" {
			return nil, fmt.Errorf("schedule-tick requires explicit --live")
		}
	case "ranking":
		if len(args) != 4 || args[3] != "--live" {
			return nil, fmt.Errorf("ranking requires explicit --live; no request sent")
		}
	case "status", "recover":
		if len(args) != 2 {
			return nil, fmt.Errorf("invalid M01 arguments")
		}
	case "job", "pause", "resume", "cancel":
		if len(args) != 3 {
			return nil, fmt.Errorf("batch ID required")
		}
	case "authorize":
		if len(args) != 5 {
			return nil, fmt.Errorf("source, source ID and capability required")
		}
	case "latest":
		if len(args) > 3 {
			return nil, fmt.Errorf("invalid latest arguments")
		}
	case "events":
		if len(args) > 4 {
			return nil, fmt.Errorf("invalid events arguments")
		}
	default:
		return nil, fmt.Errorf("unknown M01 command")
	}
	s, err := collector.Open(ctx, args[1], clock)
	if err != nil {
		return nil, err
	}
	defer s.Close()
	switch args[0] {
	case "takeover":
		if err := s.Takeover(ctx, args[2], true); err != nil {
			return nil, err
		}
		return s.Status(ctx)
	case "status":
		return s.Status(ctx)
	case "schedule":
		interval, err := time.ParseDuration(args[2])
		if err != nil {
			return nil, err
		}
		return s.ConfigureSchedule(ctx, interval)
	case "schedule-tick":
		return s.ScheduledOnce(ctx, func(j collector.Job, stage string) {
			fmt.Fprintf(stderr, "[%s] ranking %s page %d/%d, requests %d/%d: %s\n", time.Now().UTC().Format(time.RFC3339), j.ID, j.NextPage, collector.Pages, j.Used, j.Budget, stage)
		})
	case "ranking":
		return s.RunRanking(ctx, args[2], func(j collector.Job, stage string) {
			fmt.Fprintf(stderr, "[%s] ranking %s page %d/%d, requests %d/%d: %s\n",
				time.Now().UTC().Format(time.RFC3339), j.ID, j.NextPage, collector.Pages, j.Used, j.Budget, stage)
		})
	case "job":
		return s.Job(ctx, args[2])
	case "pause":
		err = s.Pause(ctx, args[2])
	case "resume":
		err = s.Resume(ctx, args[2])
	case "cancel":
		err = s.Cancel(ctx, args[2])
	case "recover":
		return s.Recover(ctx)
	case "authorize":
		return s.Authorization(ctx, args[2], args[3], args[4])
	case "latest":
		limit := 100
		if len(args) == 3 {
			limit, err = strconv.Atoi(args[2])
			if err != nil {
				return nil, err
			}
		}
		return s.Latest(ctx, limit)
	case "events":
		var after int64
		limit := 100
		if len(args) >= 3 {
			after, err = strconv.ParseInt(args[2], 10, 64)
			if err != nil {
				return nil, err
			}
		}
		if len(args) == 4 {
			limit, err = strconv.Atoi(args[3])
			if err != nil {
				return nil, err
			}
		}
		return s.EventsAfter(ctx, after, limit)
	}
	if err != nil {
		return nil, err
	}
	return s.Job(ctx, args[2])
}
