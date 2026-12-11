use std::collections::HashMap;

use crate::{
    backtest::{
        BacktestError,
        assettype::AssetType,
        models::{FeeModel, LatencyModel},
        order::ExchToLocal,
        proc::Processor,
        state::State,
    },
    depth::{L2MarketDepth, MarketDepth},
    types::*,
};

struct RestingOrder {
    order: Order,
    accepted_at: i64,
    reference_at: Option<i64>,
    // External quantity ahead. Own orders are ordered separately by price/time/id.
    ahead: f64,
}

/// GTX-only, volume-limited trade matching with conservative shared queues.
///
/// The first same-side trade strictly after acceptance confirms (or expires) the order.
/// Only strictly later opposing trades execute, at the limit price, as maker. Each trade
/// has one quantity budget shared across all orders. Book updates never execute or
/// advance queues; book size is used only when initializing an order's external queue.
pub struct TradeOnlyPartialFillExchange<AT, LM, MD, FM>
where
    AT: AssetType,
    LM: LatencyModel,
    MD: MarketDepth,
    FM: FeeModel,
{
    orders: HashMap<OrderId, RestingOrder>,
    depth: MD,
    state: State<AT, FM>,
    order_e2l: ExchToLocal<LM>,
}

impl<AT, LM, MD, FM> TradeOnlyPartialFillExchange<AT, LM, MD, FM>
where
    AT: AssetType,
    LM: LatencyModel,
    MD: MarketDepth,
    FM: FeeModel,
{
    /// Constructs a GTX-only exchange. Queue allocation is built in, rather than per order.
    pub fn new(depth: MD, state: State<AT, FM>, order_e2l: ExchToLocal<LM>) -> Self {
        Self {
            orders: HashMap::new(),
            depth,
            state,
            order_e2l,
        }
    }

    fn valid_quantity(&self, qty: f64) -> bool {
        let lots = qty / self.depth.lot_size();
        let tolerance = 1e-9_f64.max(8.0 * f64::EPSILON * lots.abs());
        lots.is_finite() && lots >= 1.0 - 1e-9 && (lots - lots.round()).abs() <= tolerance
    }

    fn ack_new(&mut self, order: &mut Order, timestamp: i64) -> Result<(), BacktestError> {
        if order.order_type != OrdType::Limit
            || order.time_in_force != TimeInForce::GTX
            || !matches!(order.side, Side::Buy | Side::Sell)
            || !self.valid_quantity(order.qty)
        {
            return Err(BacktestError::InvalidOrderRequest);
        }
        if self.orders.contains_key(&order.order_id) {
            return Err(BacktestError::OrderIdExist);
        }
        order.qty = (order.qty / self.depth.lot_size()).round() * self.depth.lot_size();
        order.exch_timestamp = timestamp;
        order.exec_qty = 0.0;
        order.leaves_qty = order.qty;
        order.status = Status::New;
        let ahead = if order.side == Side::Buy {
            self.depth.bid_qty_at_tick(order.price_tick)
        } else {
            self.depth.ask_qty_at_tick(order.price_tick)
        }
        .max(0.0);
        self.orders.insert(
            order.order_id,
            RestingOrder {
                order: order.clone(),
                accepted_at: timestamp,
                reference_at: None,
                ahead,
            },
        );
        Ok(())
    }

    fn ack_cancel(&mut self, request: &mut Order, timestamp: i64) {
        if let Some(resting) = self.orders.remove(&request.order_id) {
            let local_timestamp = request.local_timestamp;
            *request = resting.order;
            request.local_timestamp = local_timestamp;
            request.status = Status::Canceled;
        } else {
            request.req = Status::Rejected;
        }
        request.exec_qty = 0.0;
        request.exch_timestamp = timestamp;
    }

    fn ack_modify(&mut self, request: &mut Order, timestamp: i64) -> Result<(), BacktestError> {
        if !self.valid_quantity(request.qty) {
            return Err(BacktestError::InvalidOrderRequest);
        }
        let Some(resting) = self.orders.get_mut(&request.order_id) else {
            request.req = Status::Rejected;
            request.exec_qty = 0.0;
            request.exch_timestamp = timestamp;
            return Ok(());
        };
        // The request specifies remaining quantity at the caller's last observed fill.
        // Executions not yet visible to that caller must not be recreated by the amendment.
        // Subtract whole-lot counts to avoid cancellation error after partial fills.
        let lot = self.depth.lot_size();
        let unseen_lots = ((request.leaves_qty / lot).round()
            - (resting.order.leaves_qty / lot).round())
        .max(0.0);
        request.qty = ((request.qty / lot).round() - unseen_lots).max(0.0) * lot;
        if request.qty == 0.0 {
            self.ack_cancel(request, timestamp);
            return Ok(());
        }
        if request.price_tick != resting.order.price_tick || request.qty > resting.order.leaves_qty
        {
            self.orders.remove(&request.order_id);
            return self.ack_new(request, timestamp);
        }
        resting.order.qty = request.qty;
        resting.order.leaves_qty = request.qty;
        resting.order.exec_qty = 0.0;
        resting.order.exch_timestamp = timestamp;
        resting.order.local_timestamp = request.local_timestamp;
        resting.order.status = Status::New;
        *request = resting.order.clone();
        Ok(())
    }

    fn match_trade(&mut self, event: &Event, aggressor: Side) {
        if !event.px.is_finite() || event.px <= 0.0 || !event.qty.is_finite() || event.qty <= 0.0 {
            return;
        }
        let tick = (event.px / self.depth.tick_size()).round() as i64;
        let mut candidates: Vec<_> = self
            .orders
            .iter()
            .filter(|(_, r)| event.exch_ts > r.accepted_at)
            .filter(|(_, r)| {
                if r.order.side == aggressor {
                    r.reference_at.is_none()
                } else {
                    r.reference_at.is_some_and(|ts| event.exch_ts > ts)
                        && if r.order.side == Side::Buy {
                            r.order.price_tick >= tick
                        } else {
                            r.order.price_tick <= tick
                        }
                }
            })
            .map(|(&id, r)| (r.order.side, r.order.price_tick, r.accepted_at, id))
            .collect();
        candidates.sort_unstable_by(|a, b| {
            (a.0 == aggressor)
                .cmp(&(b.0 == aggressor))
                .then_with(|| {
                    if a.0 == Side::Buy {
                        b.1.cmp(&a.1)
                    } else {
                        a.1.cmp(&b.1)
                    }
                })
                .then(a.2.cmp(&b.2))
                .then(a.3.cmp(&b.3))
        });
        let mut budget = event.qty;
        let mut external_consumed = 0.0;
        let lot = self.depth.lot_size();
        for &(side, price, _, id) in &candidates {
            let resting = self.orders.get_mut(&id).unwrap();
            if side == aggressor {
                resting.reference_at = Some(event.exch_ts);
                let crosses = if side == Side::Buy {
                    price >= tick
                } else {
                    price <= tick
                };
                if crosses {
                    resting.order.status = Status::Expired;
                    resting.order.exec_qty = 0.0;
                    resting.order.exch_timestamp = event.exch_ts;
                    self.order_e2l.respond(resting.order.clone());
                }
                continue;
            }
            if price == tick {
                // The same external queue must not be charged again for each own order.
                let consumed = (resting.ahead - external_consumed).max(0.0).min(budget);
                external_consumed += consumed;
                budget -= consumed;
            } else {
                // A through-price print establishes that the external queue was passed.
                resting.ahead = 0.0;
            }
            let leaves_lots = (resting.order.leaves_qty / lot).round();
            let fill_lots = (budget / lot + 1e-9).floor().min(leaves_lots);
            if fill_lots <= 0.0 {
                continue;
            }
            let qty = fill_lots * lot;
            budget = (budget - qty).max(0.0);
            let order = &mut resting.order;
            order.exec_qty = qty;
            order.exec_price_tick = order.price_tick;
            order.maker = true;
            order.leaves_qty = (leaves_lots - fill_lots) * lot;
            if order.leaves_qty == 0.0 {
                order.status = Status::Filled;
            } else {
                order.status = Status::PartiallyFilled;
            }
            order.exch_timestamp = event.exch_ts;
            self.state.apply_fill(order);
            self.order_e2l.respond(order.clone());
        }
        for (side, price, _, id) in candidates {
            let resting = self.orders.get_mut(&id).unwrap();
            if side != aggressor && price == tick {
                resting.ahead = (resting.ahead - external_consumed).max(0.0);
            }
            if matches!(resting.order.status, Status::Filled | Status::Expired) {
                self.orders.remove(&id);
            }
        }
    }
}

impl<AT, LM, MD, FM> Processor for TradeOnlyPartialFillExchange<AT, LM, MD, FM>
where
    AT: AssetType,
    LM: LatencyModel,
    MD: MarketDepth + L2MarketDepth,
    FM: FeeModel,
{
    fn event_seen_timestamp(&self, event: &Event) -> Option<i64> {
        event.is(EXCH_EVENT).then_some(event.exch_ts)
    }

    fn process(&mut self, event: &Event) -> Result<(), BacktestError> {
        if event.is(EXCH_BID_DEPTH_CLEAR_EVENT) {
            self.depth.clear_depth(Side::Buy, event.px);
        } else if event.is(EXCH_ASK_DEPTH_CLEAR_EVENT) {
            self.depth.clear_depth(Side::Sell, event.px);
        } else if event.is(EXCH_DEPTH_CLEAR_EVENT) {
            self.depth.clear_depth(Side::None, event.px);
        } else if event.is(EXCH_BID_DEPTH_EVENT) || event.is(EXCH_BID_DEPTH_SNAPSHOT_EVENT) {
            self.depth
                .update_bid_depth(event.px, event.qty, event.exch_ts);
        } else if event.is(EXCH_ASK_DEPTH_EVENT) || event.is(EXCH_ASK_DEPTH_SNAPSHOT_EVENT) {
            self.depth
                .update_ask_depth(event.px, event.qty, event.exch_ts);
        } else if event.is(EXCH_BUY_TRADE_EVENT) {
            self.match_trade(event, Side::Buy);
        } else if event.is(EXCH_SELL_TRADE_EVENT) {
            self.match_trade(event, Side::Sell);
        }
        Ok(())
    }

    fn process_recv_order(
        &mut self,
        timestamp: i64,
        _: Option<OrderId>,
    ) -> Result<bool, BacktestError> {
        while let Some(mut order) = self.order_e2l.receive(timestamp) {
            let request = order.req;
            order.req = Status::None;
            match request {
                Status::New => self.ack_new(&mut order, timestamp)?,
                Status::Canceled => self.ack_cancel(&mut order, timestamp),
                Status::Replaced => self.ack_modify(&mut order, timestamp)?,
                _ => return Err(BacktestError::InvalidOrderRequest),
            }
            self.order_e2l.respond(order);
        }
        Ok(false)
    }

    fn earliest_recv_order_timestamp(&self) -> i64 {
        self.order_e2l
            .earliest_recv_order_timestamp()
            .unwrap_or(i64::MAX)
    }

    fn earliest_send_order_timestamp(&self) -> i64 {
        self.order_e2l
            .earliest_send_order_timestamp()
            .unwrap_or(i64::MAX)
    }
}

#[cfg(test)]
mod tests;
