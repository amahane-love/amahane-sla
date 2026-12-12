package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/prober"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/syncer"
)

type queuedReport struct {
	hubURL string
	report proto.ProbeReport
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := config.LoadProbeConfig()
	if err != nil {
		logger.Error("load probe config failed", "error", err)
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runner := prober.NewRunner(cfg.HTTPTimeout, cfg.TCPTimeout)
	sender := syncer.NewReportSender(cfg.ProbeID, cfg.HMACSecret, 5*time.Second)

	var backlog []queuedReport
	runRound := func() {
		now := time.Now().UTC()
		targets := cfg.Targets
		if cfg.TargetSyncURL != "" {
			if fetched, err := syncer.FetchTargets(ctx, cfg.TargetSyncURL, cfg.ProbeID, cfg.HMACSecret, now); err == nil && len(fetched) > 0 {
				targets = fetched
			}
		}
		if len(targets) == 0 {
			return
		}
		samples := make([]proto.Sample, 0, len(targets))
		for _, target := range targets {
			samples = append(samples, runner.ProbeTarget(ctx, target, now))
		}
		report := proto.ProbeReport{
			ProbeID: cfg.ProbeID,
			Region:  cfg.Region,
			SentAt:  now,
			Samples: samples,
		}
		for _, hubURL := range cfg.HubURLs {
			if err := sender.SendReport(ctx, hubURL, report, now); err != nil {
				logger.Warn("send report failed, buffering", "hub", hubURL, "error", err)
				if len(backlog) < cfg.QueueCapacity {
					backlog = append(backlog, queuedReport{hubURL: hubURL, report: report})
				}
			}
		}
		// Drain buffered reports on recovery.
		if len(backlog) > 0 {
			var remaining []queuedReport
			for _, item := range backlog {
				if err := sender.SendReport(ctx, item.hubURL, item.report, now); err != nil {
					remaining = append(remaining, item)
				}
			}
			backlog = remaining
		}
	}

	logger.Info("sla-probe started", "probe_id", cfg.ProbeID, "region", cfg.Region, "hubs", len(cfg.HubURLs))
	runRound()

	ticker := time.NewTicker(cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runRound()
		}
	}
}
