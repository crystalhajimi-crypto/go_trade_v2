package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/crystalhajimi-crypto/go_trade_v2/internal/collector"
	"github.com/crystalhajimi-crypto/go_trade_v2/internal/domain"
)

const m01Help = `m01 init <new-runtime-db> <verified-compact-db> --verified [--observe100 720h] [--observe1000 336h] [--max-gap 48h] [--max-batch-age 30m]
m01 inspect-guard <old-project-root>
m01 takeover <runtime-db> <old-project-root> --old-stopped
m01 status <runtime-db>
m01 audit <runtime-db> [verified-compact-db]
m01 compare <runtime-db> <snapshot-db>
m01 schedule <runtime-db> <interval e.g. 24h>
m01 schedule-tick <runtime-db> --live
m01 ranking <runtime-db> <batch-id> --live
m01 job|pause|resume|cancel <runtime-db> <batch-id>
m01 recover <runtime-db>
m01 authorize <runtime-db> <source> <source-id> <capability>
m01 latest <runtime-db> [limit]
m01 events <runtime-db> [after-id] [limit]
m01 inspect-guard <old-project-root> [911quant]
m01 takeover-source <runtime-db> <old-project-root> 911quant --old-stopped
m01 deep-status <runtime-db> <source>
m01 deep-enqueue <runtime-db> <job-id> <source> <source-id-or-> <endpoint> <page-budget> [start-ms end-ms]
m01 deep-plan <runtime-db> <source> <limit> <page-budget>
m01 deep-tick <runtime-db> <source> --live
m01 dispatch <runtime-db> <source> <plan-limit> <page-budget> --live
m01 worker <runtime-db> <source> <plan-limit> <page-budget> <duration> --live
m01 deep-job|deep-audit|deep-pause|deep-resume|deep-cancel <runtime-db> <job-id>
m01 deep-jobs|deep-gaps <runtime-db> <source> [limit]
m01 deep-repair <runtime-db> <failed-order-job-id> <page-budget>
m01 deep-reconcile <runtime-db> <source> <source-id>
m01 deep-recover <runtime-db>`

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
	if len(args) > 0 && args[0] == "audit" {
		if len(args) < 2 || len(args) > 3 {
			return nil, fmt.Errorf("runtime and optional compact database required")
		}
		var compact string
		if len(args) == 3 {
			compact = args[2]
		}
		return collector.AuditRuntime(ctx, args[1], compact, clock)
	}
	if len(args) > 0 && args[0] == "compare" {
		if len(args) != 3 {
			return nil, fmt.Errorf("runtime and snapshot database required")
		}
		return collector.CompareRuntime(ctx, args[1], args[2], clock)
	}
	if len(args) == 3 && args[0] == "inspect-guard" {
		return collector.InspectSourceGuard(args[1], args[2], clock.Now().UnixMilli())
	}
	if len(args) > 0 && (strings.HasPrefix(args[0], "deep-") || args[0] == "takeover-source" || args[0] == "dispatch" || args[0] == "worker") {
		return m01DeepCommand(ctx, args, stderr, clock)
	}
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

func m01DeepCommand(ctx context.Context, args []string, stderr io.Writer, clock domain.Clock) (any, error) {
	n := len(args)
	// Refuse malformed or implicit-live commands before opening the runtime.
	switch args[0] {
	case "takeover-source":
		if n != 5 || args[3] != collector.Radar || args[4] != "--old-stopped" {
			return nil, fmt.Errorf("911quant takeover requires --old-stopped")
		}
	case "deep-status", "deep-job", "deep-audit", "deep-pause", "deep-resume", "deep-cancel":
		if n != 3 {
			return nil, fmt.Errorf("source/job ID required")
		}
	case "deep-jobs", "deep-gaps":
		if n != 3 && n != 4 {
			return nil, fmt.Errorf("source and optional limit required")
		}
	case "deep-enqueue":
		if n != 7 && n != 9 {
			return nil, fmt.Errorf("job source identity endpoint budget and optional start/end ms required")
		}
	case "deep-plan":
		if n != 5 {
			return nil, fmt.Errorf("source limit budget required")
		}
	case "deep-tick":
		if n != 4 || args[3] != "--live" {
			return nil, fmt.Errorf("deep-tick requires explicit --live")
		}
	case "worker":
		if n != 7 || args[6] != "--live" {
			return nil, fmt.Errorf("worker requires explicit duration and --live")
		}
	case "dispatch":
		if n != 6 || args[5] != "--live" {
			return nil, fmt.Errorf("dispatch requires explicit --live")
		}
	case "deep-repair", "deep-reconcile":
		if n != 4 {
			return nil, fmt.Errorf("invalid repair/reconcile arguments")
		}
	case "deep-recover":
		if n != 2 {
			return nil, fmt.Errorf("invalid recover arguments")
		}
	default:
		return nil, fmt.Errorf("unknown M01 deep command")
	}
	s, err := collector.Open(ctx, args[1], clock)
	if err != nil {
		return nil, err
	}
	defer s.Close()
	switch args[0] {
	case "takeover-source":
		if err := s.TakeoverSource(ctx, args[2], args[3], true); err != nil {
			return nil, err
		}
		return s.DeepStatus(ctx, args[3])
	case "deep-status":
		return s.DeepStatus(ctx, args[2])
	case "deep-job":
		return s.DeepJob(ctx, args[2])
	case "deep-audit":
		return s.AuditDeep(ctx, args[2])
	case "deep-pause", "deep-resume", "deep-cancel":
		if err := s.DeepControl(ctx, args[2], strings.TrimPrefix(args[0], "deep-")); err != nil {
			return nil, err
		}
		return s.DeepJob(ctx, args[2])
	case "deep-jobs", "deep-gaps":
		limit := 100
		if n == 4 {
			limit, err = strconv.Atoi(args[3])
			if err != nil {
				return nil, err
			}
		}
		if args[0] == "deep-jobs" {
			return s.DeepJobs(ctx, args[2], limit)
		}
		return s.DeepGaps(ctx, args[2], limit)
	case "deep-enqueue":
		budget, err := strconv.Atoi(args[6])
		if err != nil {
			return nil, err
		}
		id := args[4]
		if id == "-" {
			id = ""
		}
		spec := collector.DeepSpec{ID: args[2], Source: args[3], SourceID: id, Endpoint: args[5], Budget: budget}
		if n == 9 {
			start, err := strconv.ParseInt(args[7], 10, 64)
			if err != nil {
				return nil, err
			}
			end, err := strconv.ParseInt(args[8], 10, 64)
			if err != nil {
				return nil, err
			}
			spec.StartMS, spec.EndMS, spec.Mode = &start, &end, "backfill"
		}
		return s.EnqueueDeep(ctx, spec)
	case "deep-plan", "dispatch", "worker":
		limit, err := strconv.Atoi(args[3])
		if err != nil {
			return nil, err
		}
		budget, err := strconv.Atoi(args[4])
		if err != nil {
			return nil, err
		}
		if args[0] == "deep-plan" {
			return s.PlanDeep(ctx, args[2], limit, budget)
		}
		progress := func(j collector.Job, stage string) {
			fmt.Fprintf(stderr, "[%s] ranking %s page %d/%d: %s\n", time.Now().UTC().Format(time.RFC3339), j.ID, j.NextPage, collector.Pages, stage)
		}
		if args[0] == "worker" {
			duration, err := time.ParseDuration(args[5])
			if err != nil {
				return nil, err
			}
			return s.RunWorker(ctx, args[2], limit, budget, duration, progress, func(r collector.DispatchResult) {
				fmt.Fprintf(stderr, "[%s] %s worker: %s\n", time.Now().UTC().Format(time.RFC3339), args[2], r.Reason)
			})
		}
		return s.Dispatch(ctx, args[2], limit, budget, progress)
	case "deep-tick":
		return s.DeepOnce(ctx, args[2])
	case "deep-repair":
		budget, err := strconv.Atoi(args[3])
		if err != nil {
			return nil, err
		}
		return s.RepairOrderGap(ctx, args[2], budget)
	case "deep-reconcile":
		return s.ReconcileGaps(ctx, args[2], args[3])
	case "deep-recover":
		return s.RecoverDeep(ctx)
	}
	return nil, fmt.Errorf("unknown M01 deep command")
}
