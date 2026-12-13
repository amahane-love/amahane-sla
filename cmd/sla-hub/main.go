package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/amahane-love/amahane-sla/internal/bridge"
	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/notify"
	"github.com/amahane-love/amahane-sla/internal/prober"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
	"github.com/amahane-love/amahane-sla/internal/store"
	"github.com/amahane-love/amahane-sla/internal/syncer"
	"github.com/amahane-love/amahane-sla/internal/web"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg, err := config.LoadHubConfig()
	if err != nil {
		logger.Error("load hub config failed", "error", err)
		os.Exit(2)
	}

	policy := sla.DefaultPolicy()
	policy.SnapshotTTL = cfg.SnapshotTTL

	st, err := store.Open(cfg.DBPath, policy)
	if err != nil {
		logger.Error("open sqlite store failed", "error", err)
		os.Exit(1)
	}
	st.SetExpectedObservers(cfg.HubID, cfg.ExpectedObservers, cfg.PeerStaleAfter)
	defer st.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	now := time.Now().UTC()
	if err := st.UpsertConfigTargets(ctx, cfg.ProjectName, cfg.Targets, now); err != nil {
		logger.Error("seed config targets failed", "error", err)
		os.Exit(1)
	}
	if err := st.TouchObserver(ctx, cfg.HubID, cfg.HubRegion, "hub", "ok", 0, now); err != nil {
		logger.Error("touch self observer failed", "error", err)
		os.Exit(1)
	}

	srv := web.NewServer(cfg, st, logger)
	httpServer := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	runner := prober.NewRunner(5*time.Second, 4*time.Second)
	notifier := notify.New(cfg.AlertDiscordHook, cfg.AlertTelegramBot, cfg.AlertTelegramChat)
	syncClient := syncer.NewPeerSyncClient(cfg.HubID, cfg.HMACSecret, cfg.SyncPeerURL, cfg.SyncPeerAddr)
	bridgeClient := bridge.NewRosterClient(cfg.BridgeNodesURL, cfg.BridgeOrigin, cfg.HubID, cfg.BridgeSecret, cfg.BridgeProject, false)

	var probeStart int
	// Run initial bridge poll + local probe + peer sync + full rollup immediately at startup.
	runBridge(ctx, cfg, st, bridgeClient, srv, logger)
	runSelfProbe(ctx, cfg, st, runner, srv, logger, &probeStart)
	runPeerSync(ctx, cfg, st, syncClient, srv, logger)
	if err := st.RollupDailyWithQuorum(ctx, time.Now().UTC(), cfg.ExpectedObservers, cfg.PeerStaleAfter, 90); err != nil {
		logger.Warn("startup sla daily rollup failed", "error", err)
	}

	// Keep scheduled probes on the same slot grid on every hub, with a small
	// margin after the boundary for clock skew and scheduling jitter.
	var probeOffset time.Duration
	if cfg.ProbeInterval >= 10*time.Second {
		probeOffset = 2 * time.Second
	}
	go alignedLoopTicker(ctx, cfg.ProbeInterval, probeOffset, func() {
		runSelfProbe(ctx, cfg, st, runner, srv, logger, &probeStart)
		evaluateAlerts(ctx, cfg, st, notifier, logger)
	})
	go loopTicker(ctx, cfg.SyncInterval, func() {
		runPeerSync(ctx, cfg, st, syncClient, srv, logger)
	})
	if cfg.BridgeNodesURL != "" || cfg.BridgeOrigin != "" {
		go loopTicker(ctx, cfg.BridgeInterval, func() {
			runBridge(ctx, cfg, st, bridgeClient, srv, logger)
		})
	}
	go loopTicker(ctx, 5*time.Minute, func() {
		t := time.Now().UTC()
		if err := st.RollupDailyWithQuorum(ctx, t, cfg.ExpectedObservers, cfg.PeerStaleAfter, 3); err != nil {
			logger.Warn("sla daily rollup failed", "error", err)
		}
		if err := st.PruneOldObservations(ctx, t, 92*24*time.Hour); err != nil {
			logger.Warn("sla prune failed", "error", err)
		}
	})

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutCtx)
	}()

	logger.Info("sla-hub listening", "addr", cfg.ListenAddr, "hub_id", cfg.HubID, "region", cfg.HubRegion, "targets", len(cfg.Targets))
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("http server failed", "error", err)
		os.Exit(1)
	}
}

func loopTicker(ctx context.Context, interval time.Duration, fn func()) {
	if interval <= 0 {
		interval = time.Minute
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fn()
		}
	}
}

func alignedLoopTicker(ctx context.Context, interval, offset time.Duration, fn func()) {
	if interval <= 0 {
		interval = time.Minute
	}
	for {
		now := time.Now()
		next := sla.NormalizeSlot(now.Add(-offset), interval, 0).Add(interval).Add(offset)
		for !next.After(now) {
			next = next.Add(interval)
		}
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			fn()
		}
	}
}

func runSelfProbe(ctx context.Context, cfg config.HubConfig, st *store.Store, runner *prober.Runner, srv *web.Server, logger *slog.Logger, start *int) {
	budget := 50 * time.Second
	if cfg.ProbeInterval > 0 {
		budget = min(budget, cfg.ProbeInterval)
	}
	probeCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	now := time.Now().UTC()
	listCtx, cancelList := context.WithTimeout(probeCtx, min(5*time.Second, budget/4))
	bridgeTargets, err := st.ListBridgeProbeTargets(listCtx)
	cancelList()
	if err != nil {
		logger.Warn("load bridge probe targets failed", "error", err)
	}
	targets := config.MergeTargets(cfg.Targets, bridgeTargets)
	samples := probeBatch(probeCtx, targets, now, start, runner.ProbeTarget)
	if len(samples) < len(targets) && ctx.Err() == nil {
		logger.Warn("self probe batch deadline reached", "completed", len(samples), "targets", len(targets))
	}
	if len(samples) == 0 {
		return
	}
	report := proto.ProbeReport{
		ProbeID: cfg.HubID,
		Region:  cfg.HubRegion,
		SentAt:  now,
		Samples: samples,
	}
	ingestCtx, cancelIngest := context.WithTimeout(ctx, 5*time.Second)
	defer cancelIngest()
	if err := st.IngestReport(ingestCtx, report, "hub", now, true); err != nil {
		logger.Warn("self probe ingest failed", "error", err)
		return
	}
	srv.InvalidateCache()
}

// probeBatch starts where the prior batch left off rather than always probing the same prefix.
// start belongs to the single caller that runs both the startup probe and the ticker.
func probeBatch(ctx context.Context, targets []config.TargetConfig, now time.Time, start *int, probe func(context.Context, config.TargetConfig, time.Time) proto.Sample) []proto.Sample {
	const maxProbeWorkers = 32
	if len(targets) == 0 {
		return nil
	}
	first := *start % len(targets)
	jobs := make(chan int, len(targets))
	for i := range targets {
		jobs <- (first + i) % len(targets)
	}
	close(jobs)
	results := make([]proto.Sample, len(targets))
	var workers sync.WaitGroup
	for range min(maxProbeWorkers, len(targets)) {
		workers.Go(func() {
			for i := range jobs {
				if ctx.Err() != nil {
					return
				}
				sample := probe(ctx, targets[i], now)
				if ctx.Err() == nil {
					results[i] = sample
				}
			}
		})
	}
	workers.Wait()
	samples := results[:0]
	for _, sample := range results {
		if sample.ComponentID != "" {
			samples = append(samples, sample)
		}
	}
	// Move forward even if everything timed out or the full roster completed.
	advance := len(samples)
	if advance == 0 || advance == len(targets) {
		advance = 1
	}
	*start = (first + advance) % len(targets)
	return samples
}

func runBridge(ctx context.Context, cfg config.HubConfig, st *store.Store, client *bridge.OriginClient, srv *web.Server, logger *slog.Logger) {
	if client == nil || (cfg.BridgeNodesURL == "" && cfg.BridgeOrigin == "") {
		return
	}
	nodes, err := client.PollNodes(ctx)
	if err != nil {
		logger.Warn("origin bridge poll failed (keeping last known nodes)", "error", err)
		return
	}
	if err := st.UpsertBridgeNodes(ctx, cfg.BridgeProject, nodes, time.Now().UTC()); err != nil {
		logger.Warn("upsert bridge nodes failed", "error", err)
		return
	}
	srv.InvalidateCache()
}

func runPeerSync(ctx context.Context, cfg config.HubConfig, st *store.Store, client *syncer.PeerSyncClient, srv *web.Server, logger *slog.Logger) {
	if cfg.SyncPeerURL == "" || cfg.SyncPeerID == "" {
		return
	}
	applied, err := client.SyncOnce(ctx, st, cfg.SyncPeerID, time.Time{})
	if err != nil {
		logger.Warn("peer sync failed", "peer", cfg.SyncPeerID, "error", err)
		return
	}
	if applied > 0 {
		srv.InvalidateCache()
		logger.Info("peer sync applied records", "peer", cfg.SyncPeerID, "count", applied)
	}
}

func alertProjects(cfg config.HubConfig) []string {
	seen := map[string]bool{}
	var out []string
	add := func(p string) {
		if p != "" && !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	add(cfg.ProjectName)
	for _, p := range cfg.HostProjects {
		add(p)
	}
	return out
}

func evaluateAlerts(ctx context.Context, cfg config.HubConfig, st *store.Store, notifier *notify.Notifier, logger *slog.Logger) {
	now := time.Now().UTC()
	projects := alertProjects(cfg)
	for _, project := range projects {
		if strings.EqualFold(strings.TrimSpace(project), "all") {
			// One unfiltered component snapshot covers all projects.
			projects = []string{"all"}
			break
		}
	}
	for _, project := range projects {
		scope := project
		if project == "all" {
			scope = "" // An unfiltered internal read retains individual nodes for alerting.
		}
		resp, err := st.BuildStatusResponse(ctx, now, scope, cfg.HubID, cfg.ExpectedObservers, cfg.PeerStaleAfter)
		if err != nil {
			logger.Warn("alert status build failed", "project", project, "error", err)
			continue
		}
		transitions, err := st.ReconcileTransitions(ctx, resp, now, cfg.AlertCooldown)
		if err != nil {
			logger.Warn("reconcile transitions failed", "project", project, "error", err)
			continue
		}
		for _, tr := range transitions {
			title := fmt.Sprintf("[%s/%s] %s -> %s", cfg.HubID, project, tr.Name, tr.NewStatus)
			msg := fmt.Sprintf("Previous: %s | Reason: %s | Observers: %d/%d (%s)",
				tr.PrevStatus, tr.Reason, resp.Quorum.HealthyCount, resp.Quorum.ObserverCount, resp.Quorum.Mode)
			if err := notifier.Send(ctx, title, msg); err != nil {
				logger.Warn("send alert failed", "component", tr.ComponentID, "error", err)
			}
		}
	}
}
