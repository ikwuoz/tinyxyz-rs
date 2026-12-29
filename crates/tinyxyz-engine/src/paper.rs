//! Realistic paper-trading [`ExecutionVenue`] using exact Tiny fee math and live book crossing.

use std::collections::{HashMap, VecDeque};
use tinyxyz::fees::{estimate_order_cost, taker_fee};
use tinyxyz::units::{Side, yes_order_from_outcome};

use crate::types::{BookTop, ExecutionEvent, MarketWindow, OrderIntent, PositionSnapshot};
use crate::venue::{BoxFuture, ExecutionVenue};
use crate::vol::compute_shares_micro;

#[derive(Debug, Clone)]
pub struct PaperVenue {
    cash_usd: f64,
    positions: HashMap<String, PositionSnapshot>,
    pending_events: VecDeque<ExecutionEvent>,
    mode_label: &'static str,
}

impl PaperVenue {
    pub fn new(initial_cash_usd: f64) -> Self {
        Self::with_mode(initial_cash_usd, "paper")
    }

    pub fn with_mode(initial_cash_usd: f64, mode_label: &'static str) -> Self {
        Self {
            cash_usd: initial_cash_usd,
            positions: HashMap::new(),
            pending_events: VecDeque::new(),
            mode_label,
        }
    }

    pub fn cash_usd(&self) -> f64 {
        self.cash_usd
    }
}

impl ExecutionVenue for PaperVenue {
    fn mode_name(&self) -> &'static str {
        self.mode_label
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
        book: BookTop,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            match intent {
                OrderIntent::Enter {
                    market_id,
                    outcome,
                    limit_price_ppm,
                    stake_micro,
                    ..
                } => {
                    let Some(ask_ppm) = book.best_ask_for(*outcome) else {
                        self.pending_events
                            .push_back(ExecutionEvent::CanceledUnfilled {
                                market_id: market_id.clone(),
                            });
                        return Ok(());
                    };
                    if ask_ppm > *limit_price_ppm {
                        self.pending_events
                            .push_back(ExecutionEvent::CanceledUnfilled {
                                market_id: market_id.clone(),
                            });
                        return Ok(());
                    }
                    let shares_micro = compute_shares_micro(*stake_micro, ask_ppm);
                    let (yes_side, yes_price) =
                        yes_order_from_outcome(*outcome, Side::Buy, ask_ppm);
                    let cost =
                        estimate_order_cost(window.fee_terms, yes_side, yes_price, shares_micro)
                            .map_err(|e| format!("fee estimate failed: {e}"))?;
                    let total_cost_usd =
                        (cost.stake.saturating_add(cost.taker_fee_at_limit) as f64) / 1_000_000.0;
                    self.cash_usd -= total_cost_usd;

                    let pos = PositionSnapshot {
                        market_id: market_id.clone(),
                        slug: window.slug.clone(),
                        outcome: *outcome,
                        strike: window.strike.unwrap_or(0.0),
                        close_ms: window.close_ms,
                        shares_micro,
                        cost_usd: total_cost_usd,
                        stop_sent: false,
                    };
                    self.positions.insert(market_id.clone(), pos);
                    self.pending_events.push_back(ExecutionEvent::Filled {
                        market_id: market_id.clone(),
                        slug: window.slug.clone(),
                        outcome: *outcome,
                        side: yes_side,
                        price_ppm: ask_ppm,
                        shares_micro,
                        cost_usd: total_cost_usd,
                    });
                }
                OrderIntent::ExitReduceOnly {
                    market_id,
                    outcome,
                    limit_price_ppm,
                    ..
                } => {
                    let Some(bid_ppm) = book.best_bid_for(*outcome) else {
                        if let Some(p) = self.positions.get_mut(market_id) {
                            p.stop_sent = false;
                        }
                        self.pending_events
                            .push_back(ExecutionEvent::CanceledUnfilled {
                                market_id: market_id.clone(),
                            });
                        return Ok(());
                    };
                    if bid_ppm < *limit_price_ppm {
                        if let Some(p) = self.positions.get_mut(market_id) {
                            p.stop_sent = false;
                        }
                        self.pending_events
                            .push_back(ExecutionEvent::CanceledUnfilled {
                                market_id: market_id.clone(),
                            });
                        return Ok(());
                    }
                    let shares_micro = self.positions.get(market_id).map_or(0, |p| p.shares_micro);
                    let fee = taker_fee(window.fee_terms, shares_micro, bid_ppm)
                        .map_err(|e| format!("fee estimate failed: {e}"))?;
                    if let Some(pos) = self.positions.remove(market_id) {
                        let shares = pos.shares_micro as f64 / 1_000_000.0;
                        let recovered_usd =
                            shares * (f64::from(bid_ppm) / 1_000_000.0) - fee as f64 / 1_000_000.0;
                        let net_pnl_usd = recovered_usd - pos.cost_usd;
                        self.cash_usd += recovered_usd;
                        self.pending_events.push_back(ExecutionEvent::StopFilled {
                            market_id: market_id.clone(),
                            slug: pos.slug,
                            outcome: pos.outcome,
                            exit_price_ppm: bid_ppm,
                            recovered_usd,
                            net_pnl_usd,
                        });
                    }
                }
                OrderIntent::QuoteBatch { .. } | OrderIntent::CancelMarket { .. } => {
                    // Resting batch quote simulation is a no-op in immediate paper mode.
                }
            }
            Ok(())
        })
    }

    fn poll_events<'a>(
        &'a mut self,
        now_ms: u64,
        spots_by_market: &'a HashMap<String, f64>,
        _windows: &'a HashMap<String, MarketWindow>,
    ) -> BoxFuture<'a, Vec<ExecutionEvent>> {
        Box::pin(async move {
            let mut out: Vec<ExecutionEvent> = self.pending_events.drain(..).collect();
            let due: Vec<String> = self
                .positions
                .iter()
                .filter(|(_, p)| now_ms >= p.close_ms.saturating_add(1_500))
                .map(|(id, _)| id.clone())
                .collect();

            for mid in due {
                let Some(&spot) = spots_by_market.get(&mid) else {
                    continue;
                };
                if let Some(pos) = self.positions.remove(&mid) {
                    let up_won = spot >= pos.strike;
                    let won = matches!(
                        (pos.outcome, up_won),
                        (tinyxyz::units::Outcome::Yes, true) | (tinyxyz::units::Outcome::No, false)
                    );
                    let payout_usd = if won {
                        pos.shares_micro as f64 / 1_000_000.0
                    } else {
                        0.0
                    };
                    let net_pnl_usd = payout_usd - pos.cost_usd;
                    self.cash_usd += payout_usd;
                    out.push(ExecutionEvent::Settled {
                        market_id: mid,
                        slug: pos.slug,
                        outcome: pos.outcome,
                        won,
                        payout_usd,
                        net_pnl_usd,
                    });
                }
            }
            out
        })
    }

    fn sync_equity<'a>(&'a mut self) -> BoxFuture<'a, Option<f64>> {
        Box::pin(async move { Some(self.cash_usd) })
    }

    fn shutdown<'a>(&'a mut self) -> BoxFuture<'a, ()> {
        Box::pin(async move {})
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::AssetId;
    use tinyxyz::fees::FeeTerms;
    use tinyxyz::units::{Kind, Outcome};

    fn sample_window() -> MarketWindow {
        MarketWindow {
            market_id: "0x01".to_string(),
            slug: "btc-15m-test".to_string(),
            asset: AssetId::Btc,
            window_start_ms: 0,
            close_ms: 900_000,
            strike: Some(90_000.0),
            tick_size: 1_000,
            fee_terms: FeeTerms {
                fee_rate_bps: 250,
                fee_exponent: 1,
            },
        }
    }

    #[tokio::test]
    async fn paper_venue_handles_ioc_cancel_fill_stop_and_settlement() {
        let mut venue = PaperVenue::new(20.0);
        let w = sample_window();
        let windows = HashMap::from([(w.market_id.clone(), w.clone())]);

        // 1. Ask above limit -> CanceledUnfilled
        let intent = OrderIntent::Enter {
            market_id: w.market_id.clone(),
            outcome: Outcome::Yes,
            limit_price_ppm: 650_000,
            stake_micro: 2_000_000,
            kind: Kind::Ioc,
            reason: "test".to_string(),
        };
        let high_book = BookTop {
            best_yes_bid: Some(640_000),
            best_yes_ask: Some(680_000),
        };
        venue.submit(&intent, &w, high_book).await.unwrap();
        let evs = venue.poll_events(500_000, &HashMap::new(), &windows).await;
        assert!(matches!(
            evs.as_slice(),
            [ExecutionEvent::CanceledUnfilled { .. }]
        ));
        assert!(venue.positions().is_empty());

        // 2. Ask <= limit -> Filled at ask (64c)
        let fill_book = BookTop {
            best_yes_bid: Some(610_000),
            best_yes_ask: Some(640_000),
        };
        venue.submit(&intent, &w, fill_book).await.unwrap();
        let evs = venue.poll_events(500_000, &HashMap::new(), &windows).await;
        assert!(matches!(
            evs.as_slice(),
            [ExecutionEvent::Filled {
                price_ppm: 640_000,
                ..
            }]
        ));
        assert_eq!(venue.positions().len(), 1);

        // 3. Settle winner at close + 1.5s
        let spots = HashMap::from([(w.market_id.clone(), 90_200.0)]);
        let evs = venue.poll_events(901_500, &spots, &windows).await;
        assert!(matches!(
            evs.as_slice(),
            [ExecutionEvent::Settled { won: true, .. }]
        ));
        assert!(venue.positions().is_empty());
        assert!(venue.cash_usd() > 20.0);
    }

    #[tokio::test]
    async fn paper_venue_executes_stop_loss_and_recovers_cash() {
        let mut venue = PaperVenue::new(20.0);
        let w = sample_window();
        let windows = HashMap::from([(w.market_id.clone(), w.clone())]);

        let enter = OrderIntent::Enter {
            market_id: w.market_id.clone(),
            outcome: Outcome::Yes,
            limit_price_ppm: 700_000,
            stake_micro: 2_000_000,
            kind: Kind::Ioc,
            reason: "entry".to_string(),
        };
        venue
            .submit(
                &enter,
                &w,
                BookTop {
                    best_yes_bid: Some(650_000),
                    best_yes_ask: Some(680_000),
                },
            )
            .await
            .unwrap();
        let _ = venue.poll_events(500_000, &HashMap::new(), &windows).await;

        let shares = venue.positions().get(&w.market_id).unwrap().shares_micro;
        let cash_before_stop = venue.cash_usd();
        let stop = OrderIntent::ExitReduceOnly {
            market_id: w.market_id.clone(),
            outcome: Outcome::Yes,
            limit_price_ppm: 340_000,
            shares_micro: shares,
            reason: "strike_crossed".to_string(),
        };
        venue
            .submit(
                &stop,
                &w,
                BookTop {
                    best_yes_bid: Some(400_000),
                    best_yes_ask: Some(430_000),
                },
            )
            .await
            .unwrap();
        let evs = venue.poll_events(600_000, &HashMap::new(), &windows).await;
        assert!(matches!(
            evs.as_slice(),
            [ExecutionEvent::StopFilled {
                exit_price_ppm: 400_000,
                ..
            }]
        ));
        assert!(venue.positions().is_empty());
        // Lost less than full $2 stake because stop recovered 40c/share!
        assert!(venue.cash_usd() > 18.8 && venue.cash_usd() < 20.0);
        // The exit is a taker sale: 40c a share less 250 bps * p * (1 - p) = 0.6c a share.
        let per_share = (venue.cash_usd() - cash_before_stop) / (shares as f64 / 1_000_000.0);
        assert!((per_share - 0.394).abs() < 1e-4, "got {per_share}");
    }
}
