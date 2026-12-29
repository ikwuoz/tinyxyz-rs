//! Lock-free single-owner Tokio [`Engine`] orchestrating feeds, catalog, strategy,
//! portfolio risk guard, execution venue, JSONL journal, and `ArcSwap` status snapshots.

use arc_swap::ArcSwap;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tinyxyz::client::TinyClient;
use tinyxyz::market_stream::MarketStreamHandle;
use tinyxyz::units::{complement_price, ppm_to_cents};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::catalog::{MarketFilter, MarketRegistry};
use crate::env_config::EnvConfig;
use crate::feeds::{CompositeSpotFeed, FeedConfig, MarketSignalFeed};
use crate::journal::{JournalRecord, JournalWriter};
use crate::live::TinyLiveVenue;
use crate::paper::PaperVenue;
use crate::recorder::{RecordedTick, TickRecorder};
use crate::risk::{PortfolioRiskGuard, RiskConfig, RiskDecision};
use crate::strategy::{MarketView, Strategy};
use crate::types::{
    AssetId, BookLevelView, BookTop, EngineStatus, ExecutionEvent, OrderIntent, WindowTelemetry,
};
use crate::venue::ExecutionVenue;
use crate::vol::{RangeVol, digital_yes_prob};

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub filters: Vec<MarketFilter>,
    pub risk: RiskConfig,
    pub tick_interval_ms: u64,
    pub catalog_interval_secs: u64,
    pub status_interval_secs: u64,
    pub clock_resync_secs: u64,
    pub duration_secs: Option<u64>,
    pub journal_path: Option<PathBuf>,
    pub record_ticks_path: Option<PathBuf>,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            filters: vec![MarketFilter::crypto_15m(AssetId::Btc)],
            risk: RiskConfig::default(),
            tick_interval_ms: 250,
            catalog_interval_secs: 15,
            status_interval_secs: 15,
            clock_resync_secs: 900,
            duration_secs: None,
            journal_path: None,
            record_ticks_path: None,
        }
    }
}

/// External commands accepted by a running [`Engine`] via [`EngineHandle`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineCommand {
    /// Pause new entries/quotes while keeping feeds, settlements, and stop-losses active.
    Pause,
    /// Resume normal strategy execution.
    Resume,
    /// Atomically toggle pause state inside the single-owner engine loop.
    TogglePause,
    /// Cancel all resting orders on the venue.
    CancelAll,
    /// Gracefully shut down the engine loop.
    Shutdown,
}

/// Lock-free external control and telemetry handle for a running [`Engine`].
///
/// Safe to clone and pass to an MCP server, CLI controller, or monitoring task.
#[derive(Clone)]
pub struct EngineHandle {
    cmd_tx: mpsc::Sender<EngineCommand>,
    status: Arc<ArcSwap<EngineStatus>>,
}

impl EngineHandle {
    pub fn status(&self) -> Arc<EngineStatus> {
        self.status.load_full()
    }

    pub async fn send(&self, cmd: EngineCommand) -> Result<(), String> {
        self.cmd_tx
            .send(cmd)
            .await
            .map_err(|_| "engine command channel closed".to_string())
    }

    pub async fn pause(&self) -> Result<(), String> {
        self.send(EngineCommand::Pause).await
    }

    pub async fn resume(&self) -> Result<(), String> {
        self.send(EngineCommand::Resume).await
    }

    pub async fn toggle_pause(&self) -> Result<(), String> {
        self.send(EngineCommand::TogglePause).await
    }

    pub async fn cancel_all(&self) -> Result<(), String> {
        self.send(EngineCommand::CancelAll).await
    }

    pub async fn shutdown(&self) -> Result<(), String> {
        self.send(EngineCommand::Shutdown).await
    }
}

/// Pure gating helper: when paused, only risk-reducing intents (`ExitReduceOnly`, `CancelMarket`) pass.
pub fn intent_allowed_when_paused(intent: &OrderIntent, paused: bool) -> bool {
    !paused || intent.is_risk_reducing()
}

/// Pure gating helper: without a synced order book (reconnect, sequence gap), only risk-reducing intents pass.
pub fn intent_allowed_on_book(intent: &OrderIntent, book_synced: bool) -> bool {
    book_synced || intent.is_risk_reducing()
}

pub struct Engine {
    cfg: EngineConfig,
    client: Arc<TinyClient>,
    feeds: HashMap<AssetId, Box<dyn MarketSignalFeed>>,
    strategy: Box<dyn Strategy>,
    venue: Box<dyn ExecutionVenue>,
    status: Arc<ArcSwap<EngineStatus>>,
    cmd_tx: mpsc::Sender<EngineCommand>,
    cmd_rx: mpsc::Receiver<EngineCommand>,
}

impl Engine {
    pub fn new(
        cfg: EngineConfig,
        client: Arc<TinyClient>,
        feeds: HashMap<AssetId, Box<dyn MarketSignalFeed>>,
        strategy: Box<dyn Strategy>,
        venue: Box<dyn ExecutionVenue>,
    ) -> Self {
        let initial = EngineStatus {
            running: false,
            paused: false,
            mode: venue.mode_name().to_string(),
            strategy: strategy.name().to_string(),
            ..Default::default()
        };
        let (cmd_tx, cmd_rx) = mpsc::channel(32);
        Self {
            cfg,
            client,
            feeds,
            strategy,
            venue,
            status: Arc::new(ArcSwap::from_pointee(initial)),
            cmd_tx,
            cmd_rx,
        }
    }

    /// Wait-free handle to inspect live engine metrics from another task (e.g. MCP server).
    pub fn status_handle(&self) -> Arc<ArcSwap<EngineStatus>> {
        Arc::clone(&self.status)
    }

    /// Lock-free control + status handle to pause, resume, cancel all, or shut down the engine.
    pub fn control_handle(&self) -> EngineHandle {
        EngineHandle {
            cmd_tx: self.cmd_tx.clone(),
            status: Arc::clone(&self.status),
        }
    }

    /// Runs the engine until `duration_secs`, daily drawdown halt, or `Ctrl+C`.
    pub async fn run(mut self) -> Result<EngineStatus, String> {
        let sync = self
            .client
            .sync_clock()
            .await
            .map_err(|e| format!("clock sync failed: {e}"))?;
        info!(
            strategy = self.strategy.name(),
            mode = self.venue.mode_name(),
            clock_offset_ms = sync.offset_ms,
            rtt_ms = sync.rtt_ms,
            filters = self.cfg.filters.len(),
            "engine initialized"
        );

        let mut risk = PortfolioRiskGuard::new(self.cfg.risk.clone());
        let mut last_equity = self.venue.sync_equity().await;
        if let Some(eq) = last_equity {
            risk.set_start_equity(eq);
            info!(
                start_equity_usd = format_args!("{eq:.2}"),
                max_daily_loss_usd = format_args!("-{:.2}", self.cfg.risk.max_daily_loss_usd),
                max_open = self.cfg.risk.max_open_positions,
                "portfolio risk initialized"
            );
        }

        let mut journal = match &self.cfg.journal_path {
            Some(p) => Some(JournalWriter::open_append(p)?),
            None => None,
        };
        let mut recorder = match &self.cfg.record_ticks_path {
            Some(p) => Some(TickRecorder::open_append(p)?),
            None => None,
        };

        let market_stream = MarketStreamHandle::spawn_with_url(
            self.client.endpoints().market_ws_url.clone(),
            Vec::new(),
        );
        let mut registry = MarketRegistry::new(self.cfg.filters.clone());
        let mut vols: HashMap<AssetId, RangeVol> = HashMap::new();
        let min_sigma = self.strategy.min_sigma_per_sqrt_sec();
        for f in &self.cfg.filters {
            vols.entry(f.asset.clone())
                .or_insert_with(|| RangeVol::with_bounds(min_sigma, crate::vol::DEFAULT_MAX_SIGMA));
        }
        let mut traded_markets: HashSet<String> = HashSet::new();

        let mut wins: u32 = 0;
        let mut losses: u32 = 0;
        let mut stops: u32 = 0;
        let mut paused = false;
        let mut recent_events: VecDeque<String> = VecDeque::with_capacity(64);
        let mut pnl_history: VecDeque<f64> = VecDeque::with_capacity(128);
        pnl_history.push_back(0.0);
        let push_event = |buf: &mut VecDeque<String>, msg: String| {
            if buf.len() >= 50 {
                buf.pop_front();
            }
            buf.push_back(msg);
        };
        push_event(
            &mut recent_events,
            format!(
                "INIT strategy={} mode={} offset={}ms rtt={}ms",
                self.strategy.name(),
                self.venue.mode_name(),
                sync.offset_ms,
                sync.rtt_ms
            ),
        );

        let init_refresh = registry
            .refresh(&self.client, &market_stream, self.client.now_ms())
            .await;
        info!(
            subscribed = init_refresh.subscribed.len(),
            strikes_synced = init_refresh.strikes_synced,
            "initial catalog refresh complete"
        );

        let started = Instant::now();
        let mut tick_iv = tokio::time::interval(Duration::from_millis(self.cfg.tick_interval_ms));
        let mut cat_iv = tokio::time::interval(Duration::from_secs(self.cfg.catalog_interval_secs));
        let mut clock_iv = tokio::time::interval(Duration::from_secs(self.cfg.clock_resync_secs));
        let mut status_iv =
            tokio::time::interval(Duration::from_secs(self.cfg.status_interval_secs));

        loop {
            if let Some(limit) = self.cfg.duration_secs
                && started.elapsed() >= Duration::from_secs(limit)
            {
                info!(
                    wins,
                    losses,
                    stops,
                    pnl_usd = format_args!("{:+.2}", risk.realized_pnl_usd()),
                    "duration reached; exiting"
                );
                break;
            }

            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    info!("Ctrl+C received; shutting down cleanly");
                    break;
                }
                Some(cmd) = self.cmd_rx.recv() => {
                    match cmd {
                        EngineCommand::Pause => {
                            paused = true;
                            push_event(&mut recent_events, "PAUSED entries (stop-losses active)".into());
                            let mut cur = (*self.status.load_full()).clone();
                            cur.paused = true;
                            cur.recent_events = recent_events.iter().cloned().collect();
                            self.status.store(Arc::new(cur));
                            warn!("engine paused via control handle (risk-reducing exits still active)");
                        }
                        EngineCommand::Resume => {
                            paused = false;
                            push_event(&mut recent_events, "RESUMED normal trading".into());
                            let mut cur = (*self.status.load_full()).clone();
                            cur.paused = false;
                            cur.recent_events = recent_events.iter().cloned().collect();
                            self.status.store(Arc::new(cur));
                            info!("engine resumed via control handle");
                        }
                        EngineCommand::TogglePause => {
                            paused = !paused;
                            let msg = if paused {
                                "PAUSED entries (stop-losses active)"
                            } else {
                                "RESUMED normal trading"
                            };
                            push_event(&mut recent_events, msg.into());
                            let mut cur = (*self.status.load_full()).clone();
                            cur.paused = paused;
                            cur.recent_events = recent_events.iter().cloned().collect();
                            self.status.store(Arc::new(cur));
                            info!(paused, "engine pause toggled via control handle");
                        }
                        EngineCommand::CancelAll => {
                            if let Err(e) = self.venue.cancel_all().await {
                                push_event(&mut recent_events, format!("CANCEL_ALL ERROR: {e}"));
                                error!(error = %e, "cancel_all command failed");
                            } else {
                                push_event(&mut recent_events, "CANCEL_ALL executed".into());
                                info!("cancel_all command executed");
                            }
                        }
                        EngineCommand::Shutdown => {
                            push_event(&mut recent_events, "SHUTDOWN requested".into());
                            info!("shutdown command received; exiting cleanly");
                            break;
                        }
                    }
                }
                _ = clock_iv.tick() => {
                    let _ = self.client.sync_clock().await;
                }
                _ = cat_iv.tick() => {
                    let now_ms = self.client.now_ms();
                    let res = registry.refresh(&self.client, &market_stream, now_ms).await;
                    for id in &res.unsubscribed {
                        traded_markets.remove(id);
                        risk.clear_market(id);
                    }
                    if self.venue.positions().is_empty()
                        && let Some(eq) = self.venue.sync_equity().await
                    {
                        last_equity = Some(eq);
                        risk.sync_flat_equity(eq, 0);
                    }
                }
                _ = status_iv.tick() => {
                    let now_ms = self.client.now_ms();
                    let books = market_stream.books_snapshot();
                    info!(
                        strategy = self.strategy.name(),
                        mode = self.venue.mode_name(),
                        tracked = registry.len(),
                        open = self.venue.positions().len(),
                        stats = format_args!("{wins}W-{losses}L"),
                        stops,
                        pnl_usd = format_args!("{:+.2}", risk.realized_pnl_usd()),
                        "heartbeat"
                    );
                    let mut active: Vec<_> = registry
                        .windows()
                        .values()
                        .filter(|w| now_ms >= w.window_start_ms && now_ms < w.close_ms)
                        .collect();
                    active.sort_by(|a, b| a.slug.cmp(&b.slug));
                    for w in active {
                        let tau = ((w.close_ms - now_ms) as f64) / 1_000.0;
                        let ob = books.get(&w.market_id);
                        let ya = ob.and_then(|b| b.best_ask()).map(ppm_to_cents).unwrap_or_else(|| "-".into());
                        let na = ob
                            .and_then(|b| b.best_bid())
                            .map(|b| ppm_to_cents(complement_price(b)))
                            .unwrap_or_else(|| "-".into());
                        let sig_opt = self.feeds.get(&w.asset).and_then(|f| f.latest(now_ms));
                        let sigma = vols
                            .get(&w.asset)
                            .map_or(min_sigma, RangeVol::sigma_per_sqrt_sec);
                        let feed_s = match sig_opt {
                            Some(s) => {
                                let p = s.pyth_price.map(|v| format!("${v:.2}")).unwrap_or_else(|| "off".into());
                                let b = s.binance_drift_bps.map(|d| format!("{d:+.1}bps")).unwrap_or_else(|| "-".into());
                                format!("pyth={p} drift={b}")
                            }
                            None => "feed=waiting".to_string(),
                        };
                        let fair_s = match (sig_opt, w.strike) {
                            (Some(s), Some(k)) => {
                                let (py, d2) = digital_yes_prob(s.spot, k, sigma, tau);
                                format!("d2={d2:+.2} fairY={:.1}c", py * 100.0)
                            }
                            _ => "strike=pending".to_string(),
                        };
                        info!(
                            slug = %w.slug,
                            tau_s = format_args!("{tau:.0}"),
                            feed = %feed_s,
                            sigma = format_args!("{sigma:.6}"),
                            fair = %fair_s,
                            ask_y_c = %ya,
                            ask_n_c = %na,
                            "active window"
                        );
                    }
                }
                _ = tick_iv.tick() => {
                    let now_ms = self.client.now_ms();

                    // 1. Sample all feeds and update per-asset RangeVol.
                    let mut latest_signals = HashMap::new();
                    for (asset, feed) in &self.feeds {
                        if let Some(sig) = feed.latest(now_ms) {
                            vols.entry(asset.clone())
                                .or_insert_with(|| {
                                    RangeVol::with_bounds(min_sigma, crate::vol::DEFAULT_MAX_SIGMA)
                                })
                                .update(sig.spot, sig.spot_ts_ms);
                            latest_signals.insert(asset.clone(), sig);
                        }
                    }

                    // 2. Build spot map for settlement and poll venue events.
                    let mut spots_by_market = HashMap::new();
                    let market_ids: Vec<String> = registry.windows().keys().cloned().collect();
                    for mid in &market_ids {
                        if let Some(w) = registry.get(mid)
                            && let Some(sig) = latest_signals.get(&w.asset)
                        {
                            spots_by_market.insert(mid.clone(), sig.spot);
                            if sig.pyth_price.is_some() {
                                let _ = registry.lock_live_strike(mid, sig.spot, now_ms);
                            }
                        }
                    }

                    let events = self
                        .venue
                        .poll_events(now_ms, &spots_by_market, registry.windows())
                        .await;
                    for ev in events {
                        match &ev {
                            ExecutionEvent::CanceledUnfilled { market_id } => {
                                if !self.venue.positions().contains_key(market_id) {
                                    traded_markets.remove(market_id);
                                    risk.set_cancel_cooldown(market_id.clone(), now_ms);
                                }
                            }
                            ExecutionEvent::StopFilled { slug, exit_price_ppm, net_pnl_usd, .. } => {
                                stops += 1;
                                losses += 1;
                                if self.venue.mode_name() != "live" {
                                    risk.record_realized_pnl(*net_pnl_usd);
                                }
                                push_event(
                                    &mut recent_events,
                                    format!(
                                        "STOP-FILLED {slug} @ {}c | net=${net_pnl_usd:+.2}",
                                        ppm_to_cents(*exit_price_ppm)
                                    ),
                                );
                                info!(
                                    slug = %slug,
                                    exit_c = %ppm_to_cents(*exit_price_ppm),
                                    net_usd = format_args!("{net_pnl_usd:+.2}"),
                                    stats = format_args!("{wins}W-{losses}L"),
                                    stops,
                                    "stop-loss filled"
                                );
                            }
                            ExecutionEvent::Settled { slug, outcome, won, net_pnl_usd, .. } => {
                                if *won { wins += 1; } else { losses += 1; }
                                if self.venue.mode_name() != "live" {
                                    risk.record_realized_pnl(*net_pnl_usd);
                                }
                                push_event(
                                    &mut recent_events,
                                    format!(
                                        "SETTLE {slug} {outcome:?} {} | net=${net_pnl_usd:+.2}",
                                        if *won { "WON" } else { "LOST" }
                                    ),
                                );
                                info!(
                                    slug = %slug,
                                    outcome = ?outcome,
                                    result = if *won { "WON" } else { "LOST" },
                                    net_usd = format_args!("{net_pnl_usd:+.2}"),
                                    stats = format_args!("{wins}W-{losses}L"),
                                    stops,
                                    "position settled"
                                );
                            }
                            ExecutionEvent::Filled { slug, outcome, price_ppm, cost_usd, .. } => {
                                push_event(
                                    &mut recent_events,
                                    format!(
                                        "FILLED {slug} {outcome:?} @ {}c | cost=${cost_usd:.2}",
                                        ppm_to_cents(*price_ppm)
                                    ),
                                );
                                info!(
                                    slug = %slug,
                                    outcome = ?outcome,
                                    price_c = %ppm_to_cents(*price_ppm),
                                    cost_usd = format_args!("{cost_usd:.2}"),
                                    "order filled"
                                );
                            }
                        }
                        self.strategy.on_event(&ev);
                        if let Some(j) = &mut journal {
                            let _ = j.write(&JournalRecord::Event { ts_ms: now_ms, event: ev });
                        }
                    }

                    // 3. Check portfolio drawdown halt.
                    let open_count = self.venue.positions().len();
                    if let Some(reason) = risk.check_halt(open_count) {
                        push_event(&mut recent_events, format!("RISK HALT: {reason}"));
                        warn!(reason = %reason, "daily drawdown halt triggered; stopping cleanly");
                        if let Some(j) = &mut journal {
                            let _ = j.write(&JournalRecord::RiskHalt {
                                ts_ms: now_ms,
                                reason: reason.to_string(),
                                realized_pnl_usd: risk.realized_pnl_usd(),
                            });
                        }
                        break;
                    }

                    // 4. Evaluate strategy across all tracked markets. The last book stays readable while a
                    // market is out of sync, so check sync first: a book read afterwards is at least that new.
                    let synced: HashSet<&String> = market_ids
                        .iter()
                        .filter(|id| market_stream.is_ready(id))
                        .collect();
                    let books = market_stream.books_snapshot();
                    let mut pending_submits: Vec<(OrderIntent, BookTop)> = Vec::new();
                    for mid in &market_ids {
                        let Some(w) = registry.get(mid) else { continue };
                        let Some(sig) = latest_signals.get(&w.asset) else { continue };
                        let ob = books.get(mid);
                        let book = BookTop {
                            best_yes_bid: ob.and_then(|b| b.best_bid()),
                            best_yes_ask: ob.and_then(|b| b.best_ask()),
                        };
                        if let Some(rec) = &mut recorder
                            && now_ms >= w.window_start_ms
                            && now_ms <= w.close_ms.saturating_add(3_000)
                        {
                            let _ = rec.write_tick(&RecordedTick {
                                ts_ms: now_ms,
                                market_id: w.market_id.clone(),
                                slug: w.slug.clone(),
                                asset: w.asset.clone(),
                                window_start_ms: w.window_start_ms,
                                close_ms: w.close_ms,
                                strike: w.strike,
                                tick_size: w.tick_size,
                                fee_rate_bps: w.fee_terms.fee_rate_bps,
                                fee_exponent: w.fee_terms.fee_exponent,
                                best_yes_bid: book.best_yes_bid,
                                best_yes_ask: book.best_yes_ask,
                                signal: *sig,
                            });
                        }
                        let sigma = vols
                            .get(&w.asset)
                            .map_or(min_sigma, RangeVol::sigma_per_sqrt_sec);
                        let view = MarketView {
                            now_ms,
                            window: w,
                            book,
                            signal: sig,
                            sigma_per_sqrt_sec: sigma,
                            position: self.venue.positions().get(mid),
                            has_traded: traded_markets.contains(mid),
                        };
                        for intent in self.strategy.on_tick(&view) {
                            if intent_allowed_on_book(&intent, synced.contains(mid)) {
                                pending_submits.push((intent, book));
                            }
                        }
                    }

                    // 5. Filter intents through pause gate + PortfolioRiskGuard and submit to venue.
                    for (intent, book) in pending_submits {
                        if !intent_allowed_when_paused(&intent, paused) {
                            continue;
                        }
                        let cur_open = self.venue.positions().len();
                        if let RiskDecision::Rejected(_) = risk.check_intent(&intent, now_ms, cur_open) {
                            continue;
                        }
                        let mid = intent.market_id().to_string();
                        let Some(w) = registry.get(&mid).cloned() else { continue };
                        match &intent {
                            OrderIntent::Enter { outcome, limit_price_ppm, reason, .. } => {
                                traded_markets.insert(mid.clone());
                                push_event(
                                    &mut recent_events,
                                    format!(
                                        "SIGNAL {} BUY {outcome:?} @ {}c | {reason}",
                                        w.slug,
                                        ppm_to_cents(*limit_price_ppm)
                                    ),
                                );
                                info!(
                                    slug = %w.slug,
                                    outcome = ?outcome,
                                    limit_c = %ppm_to_cents(*limit_price_ppm),
                                    reason = %reason,
                                    "entry signal"
                                );
                                if let Some(j) = &mut journal {
                                    let _ = j.write(&JournalRecord::Signal {
                                        ts_ms: now_ms,
                                        market_id: mid.clone(),
                                        slug: w.slug.clone(),
                                        reason: reason.clone(),
                                    });
                                }
                            }
                            OrderIntent::ExitReduceOnly { outcome, limit_price_ppm, reason, .. } => {
                                self.venue.mark_stop_sent(&mid);
                                push_event(
                                    &mut recent_events,
                                    format!(
                                        "STOP {} SELL {outcome:?} @ {}c | {reason}",
                                        w.slug,
                                        ppm_to_cents(*limit_price_ppm)
                                    ),
                                );
                                warn!(
                                    slug = %w.slug,
                                    outcome = ?outcome,
                                    limit_c = %ppm_to_cents(*limit_price_ppm),
                                    reason = %reason,
                                    "submitting reduce_only stop-loss"
                                );
                            }
                            _ => {}
                        }
                        if let Err(e) = self.venue.submit(&intent, &w, book).await {
                            push_event(&mut recent_events, format!("SUBMIT ERR {}: {e}", w.slug));
                            error!(slug = %w.slug, error = %e, "order submission failed");
                        }
                    }

                    // 6. Publish wait-free rich telemetry snapshot (runs at 4Hz off strategy hot path).
                    let cur_pnl = risk.realized_pnl_usd();
                    if pnl_history
                        .back()
                        .is_none_or(|last| (last - cur_pnl).abs() > 1e-6)
                    {
                        if pnl_history.len() >= 120 {
                            pnl_history.pop_front();
                        }
                        pnl_history.push_back(cur_pnl);
                    }
                    let mut active_windows: Vec<WindowTelemetry> = registry
                        .windows()
                        .values()
                        .filter(|w| now_ms >= w.window_start_ms && now_ms < w.close_ms)
                        .map(|w| {
                            let tau = ((w.close_ms - now_ms) as f64) / 1_000.0;
                            let ob = books.get(&w.market_id);
                            let sig_opt = latest_signals.get(&w.asset).copied();
                            let sigma = vols
                                .get(&w.asset)
                                .map_or(min_sigma, RangeVol::sigma_per_sqrt_sec);
                            let (fair_yes_pct, d2) = match (sig_opt, w.strike) {
                                (Some(s), Some(k)) => {
                                    let (py, d) = digital_yes_prob(s.spot, k, sigma, tau);
                                    (Some(py * 100.0), Some(d))
                                }
                                _ => (None, None),
                            };
                            let top_bids = ob
                                .map(|b| {
                                    b.bids
                                        .iter()
                                        .rev()
                                        .take(5)
                                        .map(|(_, lvl)| BookLevelView {
                                            price_ppm: lvl.price,
                                            size_micro: lvl.size,
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            let top_asks = ob
                                .map(|b| {
                                    b.asks
                                        .iter()
                                        .take(5)
                                        .map(|(_, lvl)| BookLevelView {
                                            price_ppm: lvl.price,
                                            size_micro: lvl.size,
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            WindowTelemetry {
                                market_id: w.market_id.clone(),
                                slug: w.slug.clone(),
                                asset: w.asset.clone(),
                                tau_secs: tau,
                                strike: w.strike,
                                spot: sig_opt.map(|s| s.spot),
                                pyth_price: sig_opt.and_then(|s| s.pyth_price),
                                binance_drift_bps: sig_opt.and_then(|s| s.binance_drift_bps),
                                sigma,
                                d2,
                                fair_yes_pct,
                                best_yes_bid: ob.and_then(|b| b.best_bid()),
                                best_yes_ask: ob.and_then(|b| b.best_ask()),
                                top_bids,
                                top_asks,
                            }
                        })
                        .collect();
                    active_windows.sort_by(|a, b| a.slug.cmp(&b.slug));
                    let mut positions: Vec<_> = self.venue.positions().values().cloned().collect();
                    positions.sort_by(|a, b| a.slug.cmp(&b.slug));

                    self.status.store(Arc::new(EngineStatus {
                        running: true,
                        paused,
                        mode: self.venue.mode_name().to_string(),
                        strategy: self.strategy.name().to_string(),
                        equity_usd: last_equity,
                        realized_pnl_usd: cur_pnl,
                        wins,
                        losses,
                        stops,
                        open_positions: positions.len(),
                        tracked_markets: registry.len(),
                        last_tick_ms: now_ms,
                        halted_reason: risk.halted_reason().map(ToString::to_string),
                        active_windows,
                        positions,
                        recent_events: recent_events.iter().cloned().collect(),
                        pnl_history: pnl_history.iter().copied().collect(),
                    }));
                }
            }
        }

        self.venue.shutdown().await;
        market_stream.stop().await;

        let final_status = EngineStatus {
            running: false,
            paused,
            mode: self.venue.mode_name().to_string(),
            strategy: self.strategy.name().to_string(),
            equity_usd: last_equity,
            realized_pnl_usd: risk.realized_pnl_usd(),
            wins,
            losses,
            stops,
            open_positions: self.venue.positions().len(),
            tracked_markets: registry.len(),
            last_tick_ms: self.client.now_ms(),
            halted_reason: risk.halted_reason().map(ToString::to_string),
            active_windows: Vec::new(),
            positions: self.venue.positions().values().cloned().collect(),
            recent_events: recent_events.into_iter().collect(),
            pnl_history: pnl_history.into_iter().collect(),
        };
        self.status.store(Arc::new(final_status.clone()));
        Ok(final_status)
    }
}

#[derive(Debug, Clone, Copy)]
enum BuilderVenueMode {
    Paper(f64),
    Live,
}

#[derive(Debug, Clone, Copy)]
enum BuilderTimeframe {
    M15,
    M2,
    H1,
}

/// Fluent builder for launching any [`Strategy`] with zero boilerplate.
pub struct EngineBuilder {
    strategy: Box<dyn Strategy>,
    assets: Vec<AssetId>,
    timeframe: BuilderTimeframe,
    custom_filters: Option<Vec<MarketFilter>>,
    custom_feeds: HashMap<AssetId, Box<dyn MarketSignalFeed>>,
    mode: BuilderVenueMode,
    heartbeat_ms: Option<u32>,
    risk: RiskConfig,
    duration_secs: Option<u64>,
    journal_path: Option<PathBuf>,
    record_ticks_path: Option<PathBuf>,
}

impl EngineBuilder {
    pub fn new<S: Strategy + 'static>(strategy: S) -> Self {
        Self {
            strategy: Box::new(strategy),
            assets: vec![AssetId::Btc],
            timeframe: BuilderTimeframe::M15,
            custom_filters: None,
            custom_feeds: HashMap::new(),
            mode: BuilderVenueMode::Paper(20.0),
            heartbeat_ms: None,
            risk: RiskConfig::default(),
            duration_secs: None,
            journal_path: None,
            record_ticks_path: None,
        }
    }

    pub fn assets(mut self, assets: impl IntoIterator<Item = AssetId>) -> Self {
        let list: Vec<AssetId> = assets.into_iter().collect();
        if !list.is_empty() {
            self.assets = list;
        }
        self
    }

    pub fn timeframe_15m(mut self) -> Self {
        self.timeframe = BuilderTimeframe::M15;
        self
    }

    pub fn timeframe_2m(mut self) -> Self {
        self.timeframe = BuilderTimeframe::M2;
        self
    }

    pub fn timeframe_1h(mut self) -> Self {
        self.timeframe = BuilderTimeframe::H1;
        self
    }

    pub fn filters(mut self, filters: Vec<MarketFilter>) -> Self {
        self.custom_filters = Some(filters);
        self
    }

    pub fn with_feed(mut self, asset: AssetId, feed: Box<dyn MarketSignalFeed>) -> Self {
        self.custom_feeds.insert(asset, feed);
        self
    }

    pub fn with_feed_config(mut self, asset: AssetId, cfg: FeedConfig) -> Self {
        let feed = CompositeSpotFeed::spawn_with_config(asset.clone(), cfg);
        self.custom_feeds.insert(asset, Box::new(feed));
        self
    }

    pub fn paper(mut self, initial_cash_usd: f64) -> Self {
        self.mode = BuilderVenueMode::Paper(initial_cash_usd);
        self
    }

    pub fn live(mut self) -> Self {
        self.mode = BuilderVenueMode::Live;
        self
    }

    pub fn heartbeat_ms(mut self, window_ms: u32) -> Self {
        self.heartbeat_ms = Some(window_ms);
        self
    }

    pub fn max_daily_loss_usd(mut self, usd: f64) -> Self {
        self.risk.max_daily_loss_usd = usd;
        self
    }

    pub fn max_open_positions(mut self, n: usize) -> Self {
        self.risk.max_open_positions = n;
        self
    }

    pub fn max_order_stake_micro(mut self, micro: u64) -> Self {
        self.risk.max_order_stake_micro = micro;
        self
    }

    pub fn duration_secs(mut self, secs: u64) -> Self {
        self.duration_secs = Some(secs);
        self
    }

    pub fn journal(mut self, path: impl Into<PathBuf>) -> Self {
        self.journal_path = Some(path.into());
        self
    }

    pub fn record_ticks(mut self, path: impl Into<PathBuf>) -> Self {
        self.record_ticks_path = Some(path.into());
        self
    }

    pub async fn build(mut self) -> Result<Engine, String> {
        let env_cfg = EnvConfig::load();
        let client = env_cfg
            .build_tiny_client()
            .map_err(|e| format!("TinyClient init failed: {e}"))?;
        let pyth_token = env_cfg.pyth_token();
        let filters = self.custom_filters.unwrap_or_else(|| {
            self.assets
                .iter()
                .cloned()
                .map(|a| match self.timeframe {
                    BuilderTimeframe::M15 => MarketFilter::crypto_15m(a),
                    BuilderTimeframe::M2 => MarketFilter::crypto_2m(a),
                    BuilderTimeframe::H1 => MarketFilter::crypto_1h(a),
                })
                .collect()
        });

        let mut feeds = std::mem::take(&mut self.custom_feeds);
        for f in &filters {
            feeds.entry(f.asset.clone()).or_insert_with(|| {
                Box::new(CompositeSpotFeed::spawn_with_token(
                    f.asset.clone(),
                    pyth_token.clone(),
                ))
            });
        }

        let venue: Box<dyn ExecutionVenue> = match self.mode {
            BuilderVenueMode::Paper(cash) => Box::new(PaperVenue::new(cash)),
            BuilderVenueMode::Live => {
                let hb = self
                    .heartbeat_ms
                    .or_else(|| self.strategy.uses_resting_orders().then_some(15_000));
                Box::new(
                    TinyLiveVenue::connect(
                        Arc::clone(&client),
                        hb,
                        self.strategy.uses_resting_orders(),
                    )
                    .await?,
                )
            }
        };

        let cfg = EngineConfig {
            filters,
            risk: self.risk,
            duration_secs: self.duration_secs,
            journal_path: self.journal_path,
            record_ticks_path: self.record_ticks_path,
            ..Default::default()
        };

        Ok(Engine::new(cfg, client, feeds, self.strategy, venue))
    }

    pub async fn run(self) -> Result<EngineStatus, String> {
        self.build().await?.run().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tinyxyz::units::{Kind, Outcome};

    #[test]
    fn paused_engine_or_unsynced_book_blocks_entries_but_allows_stop_exits() {
        let enter = OrderIntent::Enter {
            market_id: "0x1".into(),
            outcome: Outcome::Yes,
            limit_price_ppm: 650_000,
            stake_micro: 2_000_000,
            kind: Kind::Ioc,
            reason: "test".into(),
        };
        let exit = OrderIntent::ExitReduceOnly {
            market_id: "0x1".into(),
            outcome: Outcome::Yes,
            limit_price_ppm: 360_000,
            shares_micro: 3_000_000,
            reason: "stop".into(),
        };
        assert!(intent_allowed_when_paused(&enter, false));
        assert!(!intent_allowed_when_paused(&enter, true));
        assert!(intent_allowed_when_paused(&exit, true));

        assert!(intent_allowed_on_book(&enter, true));
        assert!(!intent_allowed_on_book(&enter, false));
        assert!(intent_allowed_on_book(&exit, false));
    }
}
