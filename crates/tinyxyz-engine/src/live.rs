//! Production [`ExecutionVenue`] backed by [`tinyxyz::client::TinyClient`],
//! [`tinyxyz::user_stream::UserStreamHandle`], and Tiny's server-side heartbeat dead-man's switch.

use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tinyxyz::client::{OrderInput, PlaceResult, TinyClient};
use tinyxyz::units::{Kind, Outcome, Side, complement_price, ppm_to_cents, yes_order_from_outcome};
use tinyxyz::user_stream::{UserStreamEvent, UserStreamHandle};
use tokio::sync::{broadcast, mpsc, watch};
use tracing::{error, info, warn};

use crate::types::{BookTop, ExecutionEvent, MarketWindow, OrderIntent, PositionSnapshot};
use crate::venue::{BoxFuture, ExecutionVenue};
use crate::vol::compute_shares_micro;

/// Default grace period (ms) past `close_ms` before clearing a live open position whose
/// `UserStream` settlement event was missed during a network drop.
pub const STALE_SETTLEMENT_TIMEOUT_MS: u64 = 30_000;

/// Pause (ms) before a stop that was canceled unfilled or rejected may be sent again.
pub const STOP_RETRY_COOLDOWN_MS: u64 = 1_000;

enum RawUserUpdate {
    Filled {
        market_id: String,
        side: Side,
        price_ppm: u32,
        shares_micro: u64,
    },
    CanceledUnfilled {
        market_id: String,
    },
    Rejected {
        market_id: String,
    },
    Settled {
        market_id: String,
        payout_ppm: u32,
    },
}

/// Next user-stream event, or `None` once the stream is closed.
///
/// A lagged receiver has lost events but is still usable, so it must not end the forwarding task.
async fn next_user_event(rx: &mut broadcast::Receiver<UserStreamEvent>) -> Option<UserStreamEvent> {
    loop {
        match rx.recv().await {
            Ok(ev) => return Some(ev),
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                error!(
                    target: "tinyxyz::live",
                    missed,
                    "user-ws receiver lagged; events were lost, check open positions"
                );
            }
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

/// Clears `stop_sent` on open positions whose stop retry is due, so the strategy can send a new stop.
fn rearm_due_stops(
    positions: &mut HashMap<String, PositionSnapshot>,
    stop_retry_at: &mut HashMap<String, u64>,
    now_ms: u64,
) {
    stop_retry_at.retain(|market_id, due_ms| {
        let Some(pos) = positions.get_mut(market_id) else {
            return false;
        };
        if now_ms < *due_ms {
            return true;
        }
        pos.stop_sent = false;
        warn!(target: "tinyxyz::live", slug = %pos.slug, "stop did not fill; re-armed");
        false
    });
}

/// Pure reconciliation helper: removes live positions expired beyond `close_ms + timeout_ms`
/// when a WebSocket disconnect dropped the settlement event.
pub fn reconcile_expired_live_positions(
    positions: &mut HashMap<String, PositionSnapshot>,
    now_ms: u64,
    timeout_ms: u64,
) -> Vec<PositionSnapshot> {
    let expired_ids: Vec<String> = positions
        .iter()
        .filter(|(_, p)| now_ms >= p.close_ms.saturating_add(timeout_ms))
        .map(|(id, _)| id.clone())
        .collect();
    let mut cleared = Vec::with_capacity(expired_ids.len());
    for id in expired_ids {
        if let Some(pos) = positions.remove(&id) {
            cleared.push(pos);
        }
    }
    cleared
}

pub struct TinyLiveVenue {
    client: Arc<TinyClient>,
    user_stream: UserStreamHandle,
    user_rx: mpsc::Receiver<RawUserUpdate>,
    positions: HashMap<String, PositionSnapshot>,
    stop_retry_at: HashMap<String, u64>,
    heartbeat_stop_tx: Option<watch::Sender<bool>>,
    heartbeat_active: bool,
    cancel_on_shutdown: bool,
}

impl TinyLiveVenue {
    /// Connects `UserStream`, optionally enables Tiny's server-side heartbeat dead-man's switch,
    /// and returns a ready live venue.
    pub async fn connect(
        client: Arc<TinyClient>,
        heartbeat_window_ms: Option<u32>,
        cancel_on_shutdown: bool,
    ) -> Result<Self, String> {
        if !client.can_sign() {
            return Err(
                "TinyLiveVenue requires TINY_ADDRESS, TINY_API_KEY, TINY_SECRET, TINY_SIGNER_KEY, TINY_WALLET"
                    .to_string(),
            );
        }

        let user_stream = UserStreamHandle::spawn(Arc::clone(&client), Vec::new());
        let mut urx = user_stream.subscribe_events();
        let (tx, user_rx) = mpsc::channel::<RawUserUpdate>(256);

        tokio::spawn(async move {
            while let Some(ev) = next_user_event(&mut urx).await {
                match ev {
                    UserStreamEvent::Live => {
                        info!(target: "tinyxyz::live", "user-ws authenticated")
                    }
                    UserStreamEvent::Resync { account } => {
                        info!(target: "tinyxyz::live", account = %account, "user-ws resynced");
                    }
                    UserStreamEvent::Event(ue) => {
                        let mid = ue
                            .extra
                            .get("market_id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_ascii_lowercase();
                        let status = ue
                            .extra
                            .get("status")
                            .and_then(Value::as_str)
                            .unwrap_or("-");
                        if ue.event_type == "order" || ue.event_type == "trade" {
                            let oid = ue
                                .extra
                                .get("order_id")
                                .and_then(Value::as_str)
                                .unwrap_or("-");
                            let price_ppm =
                                ue.extra.get("price").and_then(Value::as_u64).unwrap_or(0) as u32;
                            let size_str = ue
                                .extra
                                .get("size")
                                .or_else(|| ue.extra.get("size_matched"))
                                .and_then(Value::as_str)
                                .unwrap_or("");
                            info!(
                                target: "tinyxyz::live",
                                event_type = %ue.event_type,
                                status = %status,
                                order_id = %oid,
                                price_cents = %ppm_to_cents(price_ppm),
                                size = %size_str,
                                "user-ws order/trade event"
                            );
                            if ue.event_type == "order"
                                && status == "canceled"
                                && size_str == "0"
                                && !mid.is_empty()
                            {
                                let _ = tx
                                    .send(RawUserUpdate::CanceledUnfilled { market_id: mid })
                                    .await;
                            } else if ue.event_type == "order"
                                && status == "rejected"
                                && !mid.is_empty()
                            {
                                let _ = tx.send(RawUserUpdate::Rejected { market_id: mid }).await;
                            } else if ue.event_type == "trade"
                                && status == "matched"
                                && !mid.is_empty()
                            {
                                let side = match ue.extra.get("side").and_then(Value::as_str) {
                                    Some("sell") => Side::Sell,
                                    _ => Side::Buy,
                                };
                                let _ = tx
                                    .send(RawUserUpdate::Filled {
                                        market_id: mid,
                                        side,
                                        price_ppm,
                                        shares_micro: size_str.parse::<u64>().unwrap_or(0),
                                    })
                                    .await;
                            }
                        } else if ue.event_type == "position"
                            && let Some(payout) = ue.extra.get("payout").and_then(Value::as_u64)
                            && !mid.is_empty()
                        {
                            let _ = tx
                                .send(RawUserUpdate::Settled {
                                    market_id: mid,
                                    payout_ppm: payout as u32,
                                })
                                .await;
                        }
                    }
                    UserStreamEvent::Error(e) => {
                        error!(target: "tinyxyz::live", error = %e, "user-ws error")
                    }
                    UserStreamEvent::Listen { .. } => {}
                }
            }
        });

        let mut heartbeat_stop_tx = None;
        let mut heartbeat_active = false;
        if let Some(window_ms) = heartbeat_window_ms
            && window_ms > 0
        {
            client
                .set_heartbeat_window(window_ms)
                .await
                .map_err(|e| format!("failed to arm heartbeat dead-man's switch: {e}"))?;
            info!(target: "tinyxyz::live", window_ms, "armed server-side heartbeat dead-man's switch");
            let (stop_tx, mut stop_rx) = watch::channel(false);
            let hb_client = Arc::clone(&client);
            let ping_ms = u64::from(window_ms / 3).max(2_000);
            tokio::spawn(async move {
                let mut iv = tokio::time::interval(Duration::from_millis(ping_ms));
                loop {
                    tokio::select! {
                        _ = iv.tick() => {
                            if let Err(e) = hb_client.heartbeat().await {
                                warn!(target: "tinyxyz::live", error = %e, "heartbeat error");
                            }
                        }
                        res = stop_rx.changed() => {
                            if res.is_err() || *stop_rx.borrow() {
                                break;
                            }
                        }
                    }
                }
            });
            heartbeat_stop_tx = Some(stop_tx);
            heartbeat_active = true;
        }

        Ok(Self {
            client,
            user_stream,
            user_rx,
            positions: HashMap::new(),
            stop_retry_at: HashMap::new(),
            heartbeat_stop_tx,
            heartbeat_active,
            cancel_on_shutdown,
        })
    }

    pub fn client(&self) -> &Arc<TinyClient> {
        &self.client
    }

    /// Schedules a retry if `market_id` has an open position with a stop in flight.
    fn schedule_stop_retry(&mut self, market_id: String, now_ms: u64) {
        if self.positions.get(&market_id).is_some_and(|p| p.stop_sent) {
            self.stop_retry_at
                .insert(market_id, now_ms.saturating_add(STOP_RETRY_COOLDOWN_MS));
        }
    }
}

impl ExecutionVenue for TinyLiveVenue {
    fn mode_name(&self) -> &'static str {
        "live"
    }

    fn positions(&self) -> &HashMap<String, PositionSnapshot> {
        &self.positions
    }

    fn mark_stop_sent(&mut self, market_id: &str) {
        if let Some(p) = self.positions.get_mut(market_id) {
            p.stop_sent = true;
        }
    }

    fn submit<'a>(
        &'a mut self,
        intent: &'a OrderIntent,
        window: &'a MarketWindow,
        _book: BookTop,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            match intent {
                OrderIntent::Enter {
                    market_id,
                    outcome,
                    limit_price_ppm,
                    stake_micro,
                    kind,
                    ..
                } => {
                    let shares_micro = compute_shares_micro(*stake_micro, *limit_price_ppm);
                    let (yes_side, yes_price) =
                        yes_order_from_outcome(*outcome, Side::Buy, *limit_price_ppm);
                    match self
                        .client
                        .place_order(&OrderInput {
                            market_id: market_id.clone(),
                            side: yes_side,
                            price: Some(yes_price),
                            amount: shares_micro,
                            kind: *kind,
                            reduce_only: false,
                            deadline: None,
                            tick_size: Some(window.tick_size),
                        })
                        .await
                    {
                        Ok(PlaceResult::Submitted { order_id, salt, .. }) => {
                            info!(target: "tinyxyz::live", order_id = %order_id, salt, "order submitted");
                            Ok(())
                        }
                        Ok(PlaceResult::AcceptedEarlier { salt }) => {
                            info!(target: "tinyxyz::live", salt, "order accepted earlier");
                            Ok(())
                        }
                        Err(e) => Err(format!("place_order failed: {e}")),
                    }
                }
                OrderIntent::ExitReduceOnly {
                    market_id,
                    outcome,
                    limit_price_ppm,
                    shares_micro,
                    ..
                } => {
                    let (yes_side, yes_price) =
                        yes_order_from_outcome(*outcome, Side::Sell, *limit_price_ppm);
                    if let Err(e) = self
                        .client
                        .place_order(&OrderInput {
                            market_id: market_id.clone(),
                            side: yes_side,
                            price: Some(yes_price),
                            amount: *shares_micro,
                            kind: Kind::Ioc,
                            reduce_only: true,
                            deadline: None,
                            tick_size: Some(window.tick_size),
                        })
                        .await
                    {
                        if let Some(p) = self.positions.get_mut(market_id) {
                            p.stop_sent = false;
                        }
                        return Err(format!("reduce_only stop failed: {e}"));
                    }
                    Ok(())
                }
                OrderIntent::QuoteBatch { market_id, legs } => {
                    if legs.is_empty() {
                        return Ok(());
                    }
                    let inputs: Vec<OrderInput> = legs
                        .iter()
                        .map(|leg| {
                            let (yes_side, yes_price) =
                                yes_order_from_outcome(leg.outcome, leg.side, leg.price_ppm);
                            OrderInput {
                                market_id: market_id.clone(),
                                side: yes_side,
                                price: Some(yes_price),
                                amount: leg.shares_micro,
                                kind: leg.kind,
                                reduce_only: leg.reduce_only,
                                deadline: None,
                                tick_size: Some(window.tick_size),
                            }
                        })
                        .collect();
                    self.client
                        .place_batch(&inputs)
                        .await
                        .map(|_| ())
                        .map_err(|e| format!("place_batch failed: {e}"))
                }
                OrderIntent::CancelMarket { market_id, side } => self
                    .client
                    .cancel_market(market_id, *side)
                    .await
                    .map(|_| ())
                    .map_err(|e| format!("cancel_market failed: {e}")),
            }
        })
    }

    fn poll_events<'a>(
        &'a mut self,
        now_ms: u64,
        _spots_by_market: &'a HashMap<String, f64>,
        windows: &'a HashMap<String, MarketWindow>,
    ) -> BoxFuture<'a, Vec<ExecutionEvent>> {
        Box::pin(async move {
            let mut out = Vec::new();
            while let Ok(upd) = self.user_rx.try_recv() {
                match upd {
                    RawUserUpdate::CanceledUnfilled { market_id } => {
                        if self.positions.contains_key(&market_id) {
                            self.schedule_stop_retry(market_id, now_ms);
                        } else {
                            out.push(ExecutionEvent::CanceledUnfilled { market_id });
                        }
                    }
                    RawUserUpdate::Rejected { market_id } => {
                        self.schedule_stop_retry(market_id, now_ms);
                    }
                    RawUserUpdate::Filled {
                        market_id,
                        side,
                        price_ppm,
                        shares_micro,
                    } => {
                        if let Some(existing) = self.positions.get(&market_id) {
                            let is_exit = matches!(
                                (existing.outcome, side),
                                (Outcome::Yes, Side::Sell) | (Outcome::No, Side::Buy)
                            );
                            if is_exit {
                                let exit_p = match existing.outcome {
                                    Outcome::Yes => price_ppm,
                                    Outcome::No => complement_price(price_ppm),
                                };
                                let recovered_usd = (shares_micro as f64 / 1_000_000.0)
                                    * (f64::from(exit_p) / 1_000_000.0);
                                let net_pnl_usd = recovered_usd - existing.cost_usd;
                                let slug = existing.slug.clone();
                                let outcome = existing.outcome;
                                self.positions.remove(&market_id);
                                out.push(ExecutionEvent::StopFilled {
                                    market_id,
                                    slug,
                                    outcome,
                                    exit_price_ppm: exit_p,
                                    recovered_usd,
                                    net_pnl_usd,
                                });
                            }
                        } else if let Some(w) = windows.get(&market_id) {
                            let outcome = match side {
                                Side::Buy => Outcome::Yes,
                                Side::Sell => Outcome::No,
                            };
                            let eff_p = match outcome {
                                Outcome::Yes => price_ppm,
                                Outcome::No => complement_price(price_ppm),
                            };
                            let cost_usd = (shares_micro as f64 / 1_000_000.0)
                                * (f64::from(eff_p) / 1_000_000.0);
                            self.positions.insert(
                                market_id.clone(),
                                PositionSnapshot {
                                    market_id: market_id.clone(),
                                    slug: w.slug.clone(),
                                    outcome,
                                    strike: w.strike.unwrap_or(0.0),
                                    close_ms: w.close_ms,
                                    shares_micro,
                                    cost_usd,
                                    stop_sent: false,
                                },
                            );
                            out.push(ExecutionEvent::Filled {
                                market_id,
                                slug: w.slug.clone(),
                                outcome,
                                side,
                                price_ppm: eff_p,
                                shares_micro,
                                cost_usd,
                            });
                        }
                    }
                    RawUserUpdate::Settled {
                        market_id,
                        payout_ppm,
                    } => {
                        if let Some(pos) = self.positions.remove(&market_id) {
                            let yes_won = payout_ppm >= 500_000;
                            let won = matches!(
                                (pos.outcome, yes_won),
                                (Outcome::Yes, true) | (Outcome::No, false)
                            );
                            let payout_usd = if won {
                                pos.shares_micro as f64 / 1_000_000.0
                            } else {
                                0.0
                            };
                            let net_pnl_usd = payout_usd - pos.cost_usd;
                            out.push(ExecutionEvent::Settled {
                                market_id,
                                slug: pos.slug,
                                outcome: pos.outcome,
                                won,
                                payout_usd,
                                net_pnl_usd,
                            });
                        }
                    }
                }
            }

            rearm_due_stops(&mut self.positions, &mut self.stop_retry_at, now_ms);

            // Stale settlement fallback: if UserStream dropped right at close and missed the
            // `position` event, clear the expired slot so balance polling resumes immediately.
            let cleared = reconcile_expired_live_positions(
                &mut self.positions,
                now_ms,
                STALE_SETTLEMENT_TIMEOUT_MS,
            );
            for pos in cleared {
                warn!(
                    target: "tinyxyz::live",
                    slug = %pos.slug,
                    "expired past settlement (missed WS event); clearing open slot to resync balance"
                );
            }
            out
        })
    }

    fn sync_equity<'a>(&'a mut self) -> BoxFuture<'a, Option<f64>> {
        Box::pin(async move {
            // Prefer authoritative AccountState balance if available, else REST balance.
            if let Ok(b) = self.client.balance(None).await {
                let av = b.figures.available.parse::<u128>().unwrap_or(0) as f64 / 1_000_000.0;
                let lk = b.figures.locked.parse::<u128>().unwrap_or(0) as f64 / 1_000_000.0;
                return Some(av + lk);
            }
            None
        })
    }

    fn cancel_all<'a>(&'a mut self) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            self.client
                .cancel_all(None)
                .await
                .map(|_| ())
                .map_err(|e| format!("cancel_all failed: {e}"))
        })
    }

    fn shutdown<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if let Some(tx) = self.heartbeat_stop_tx.take() {
                let _ = tx.send(true);
            }
            if self.cancel_on_shutdown {
                let _ = self.client.cancel_all(None).await;
            }
            if self.heartbeat_active {
                let _ = self.client.set_heartbeat_window(0).await;
                self.heartbeat_active = false;
            }
            self.user_stream.stop().await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MARKET: &str = "0xabc";

    /// A venue that is not connected: updates are injected through the returned sender.
    fn offline_venue(stop_sent: bool) -> (TinyLiveVenue, mpsc::Sender<RawUserUpdate>) {
        let client = TinyClient::new(None, None, None, None, None).unwrap();
        let user_stream = UserStreamHandle::spawn(Arc::clone(&client), Vec::new());
        let (tx, user_rx) = mpsc::channel(8);
        let position = PositionSnapshot {
            market_id: MARKET.to_string(),
            slug: "btc-15m-test".to_string(),
            outcome: Outcome::Yes,
            strike: 90_000.0,
            close_ms: 900_000,
            shares_micro: 3_000_000,
            cost_usd: 2.0,
            stop_sent,
        };
        let venue = TinyLiveVenue {
            client,
            user_stream,
            user_rx,
            positions: HashMap::from([(MARKET.to_string(), position)]),
            stop_retry_at: HashMap::new(),
            heartbeat_stop_tx: None,
            heartbeat_active: false,
            cancel_on_shutdown: false,
        };
        (venue, tx)
    }

    async fn poll(venue: &mut TinyLiveVenue, now_ms: u64) -> Vec<ExecutionEvent> {
        venue
            .poll_events(now_ms, &HashMap::new(), &HashMap::new())
            .await
    }

    async fn assert_stop_rearms_after(update: RawUserUpdate) {
        let (mut venue, tx) = offline_venue(true);
        assert!(tx.send(update).await.is_ok());

        assert!(poll(&mut venue, 10_000).await.is_empty());
        assert!(venue.positions[MARKET].stop_sent, "waits for the cooldown");

        poll(&mut venue, 10_000 + STOP_RETRY_COOLDOWN_MS).await;
        assert!(!venue.positions[MARKET].stop_sent, "stop can be sent again");

        // The retried stop is in flight now: nothing may re-arm it a second time.
        venue.mark_stop_sent(MARKET);
        poll(&mut venue, 10_000 + 5 * STOP_RETRY_COOLDOWN_MS).await;
        assert!(venue.positions[MARKET].stop_sent);
    }

    #[tokio::test]
    async fn stop_canceled_unfilled_is_rearmed_after_cooldown() {
        assert_stop_rearms_after(RawUserUpdate::CanceledUnfilled {
            market_id: MARKET.to_string(),
        })
        .await;
    }

    #[tokio::test]
    async fn rejected_stop_is_rearmed_after_cooldown() {
        assert_stop_rearms_after(RawUserUpdate::Rejected {
            market_id: MARKET.to_string(),
        })
        .await;
    }

    #[tokio::test]
    async fn stop_filled_during_cooldown_is_not_retried() {
        let (mut venue, tx) = offline_venue(true);
        let canceled = RawUserUpdate::CanceledUnfilled {
            market_id: MARKET.to_string(),
        };
        assert!(tx.send(canceled).await.is_ok());
        poll(&mut venue, 10_000).await;

        let filled = RawUserUpdate::Filled {
            market_id: MARKET.to_string(),
            side: Side::Sell,
            price_ppm: 400_000,
            shares_micro: 3_000_000,
        };
        assert!(tx.send(filled).await.is_ok());
        let events = poll(&mut venue, 10_100).await;
        assert!(matches!(
            events.as_slice(),
            [ExecutionEvent::StopFilled { .. }]
        ));
        assert!(venue.positions.is_empty());
        assert!(venue.stop_retry_at.is_empty());
    }

    #[tokio::test]
    async fn lagged_user_stream_keeps_forwarding() {
        let (tx, mut rx) = broadcast::channel(2);
        for i in 0..5 {
            assert!(tx.send(UserStreamEvent::Error(i.to_string())).is_ok());
        }
        // Events 0-2 were overwritten; 3 and 4 must still arrive.
        for expected in ["3", "4"] {
            match next_user_event(&mut rx).await {
                Some(UserStreamEvent::Error(e)) => assert_eq!(e, expected),
                other => panic!("unexpected event: {other:?}"),
            }
        }
        drop(tx);
        assert!(next_user_event(&mut rx).await.is_none());
    }

    #[test]
    fn stale_settlement_reconciliation_clears_only_expired_positions() {
        let mut pos = HashMap::new();
        pos.insert(
            "0xold".to_string(),
            PositionSnapshot {
                market_id: "0xold".to_string(),
                slug: "btc-15m-old".to_string(),
                outcome: Outcome::Yes,
                strike: 90_000.0,
                close_ms: 100_000,
                shares_micro: 3_000_000,
                cost_usd: 2.0,
                stop_sent: false,
            },
        );
        pos.insert(
            "0xnew".to_string(),
            PositionSnapshot {
                market_id: "0xnew".to_string(),
                slug: "btc-15m-new".to_string(),
                outcome: Outcome::No,
                strike: 90_100.0,
                close_ms: 200_000,
                shares_micro: 3_000_000,
                cost_usd: 2.0,
                stop_sent: false,
            },
        );

        let cleared = reconcile_expired_live_positions(&mut pos, 130_000, 30_000);
        assert_eq!(cleared.len(), 1);
        assert_eq!(cleared[0].market_id, "0xold");
        assert_eq!(pos.len(), 1);
        assert!(pos.contains_key("0xnew"));
    }
}
