use super::*;
use crate::{
    backtest::{
        Backtest, ExchangeKind, L2AssetBuilder, MatchingMode,
        assettype::LinearAsset,
        data::{Data, DataSource},
        models::{CommonFees, ConstantLatency, RiskAdverseQueueModel, TradingValueFeeModel},
        order::order_bus,
    },
    depth::HashMapMarketDepth,
};

type Exchange = TradeOnlyPartialFillExchange<
    LinearAsset,
    ConstantLatency,
    HashMapMarketDepth,
    TradingValueFeeModel<CommonFees>,
>;

fn event(kind: u64, ts: i64, px: f64, qty: f64) -> Event {
    Event {
        ev: kind,
        exch_ts: ts,
        local_ts: ts,
        px,
        qty,
        order_id: 0,
        ival: 0,
        fval: 0.0,
    }
}

fn exchange() -> Exchange {
    let (bus, _) = order_bus(ConstantLatency::new(0, 0));
    Exchange::new(
        HashMapMarketDepth::new(1.0, 1.0),
        State::new(
            LinearAsset::new(1.0),
            TradingValueFeeModel::new(CommonFees::new(0.001, 0.01)),
        ),
        bus,
    )
}

fn order(id: u64, side: Side, px: i64, qty: f64) -> Order {
    Order::new(id, px, 1.0, qty, side, OrdType::Limit, TimeInForce::GTX)
}

#[test]
fn shared_external_queue_and_own_fifo_on_both_sides() {
    for (side, depth, reference, trade, ref_px) in [
        (
            Side::Buy,
            EXCH_BID_DEPTH_EVENT,
            EXCH_BUY_TRADE_EVENT,
            EXCH_SELL_TRADE_EVENT,
            101.0,
        ),
        (
            Side::Sell,
            EXCH_ASK_DEPTH_EVENT,
            EXCH_SELL_TRADE_EVENT,
            EXCH_BUY_TRADE_EVENT,
            99.0,
        ),
    ] {
        let mut ex = exchange();
        ex.process(&event(depth, 0, 100.0, 5.0)).unwrap();
        // IDs deliberately reverse arrival priority.
        ex.ack_new(&mut order(2, side, 100, 2.0), 1).unwrap();
        ex.ack_new(&mut order(1, side, 100, 4.0), 2).unwrap();
        ex.process(&event(reference, 3, ref_px, 1.0)).unwrap();
        ex.process(&event(depth, 4, 100.0, 0.0)).unwrap(); // no queue advancement
        ex.process(&event(trade, 5, 100.0, 8.0)).unwrap();
        assert!(!ex.orders.contains_key(&2));
        assert_eq!(ex.orders[&1].order.leaves_qty, 3.0);
        assert_eq!(ex.orders[&1].order.status, Status::PartiallyFilled);
        assert_eq!(ex.orders[&1].ahead, 0.0);
        assert_eq!(ex.state.values().trading_volume, 3.0);
        assert!((ex.state.values().fee - 0.3).abs() < 1e-12);
        ex.process(&event(trade, 6, 100.0, 1.0)).unwrap();
        assert_eq!(ex.orders[&1].order.leaves_qty, 2.0);
        ex.process(&event(trade, 7, 100.0, 2.0)).unwrap();
        assert!(ex.orders.is_empty());
        assert_eq!(ex.state.values().trading_volume, 6.0);
    }
}

#[test]
fn through_price_uses_one_budget_in_price_priority_and_never_rounds_up_a_lot() {
    let mut ex = exchange();
    ex.ack_new(&mut order(1, Side::Buy, 99, 3.0), 1).unwrap();
    ex.ack_new(&mut order(2, Side::Buy, 100, 2.0), 2).unwrap();
    ex.process(&event(EXCH_BUY_TRADE_EVENT, 3, 101.0, 1.0))
        .unwrap();
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 4, 98.0, 3.5))
        .unwrap();
    assert!(!ex.orders.contains_key(&2));
    assert_eq!(ex.orders[&1].order.leaves_qty, 2.0);
    assert_eq!(ex.state.values().trading_volume, 3.0);
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 5, 98.0, 0.5))
        .unwrap();
    assert_eq!(ex.state.values().trading_volume, 3.0);
}

#[test]
fn confirmation_is_strict_and_gtx_crossing_expires_without_consuming_volume() {
    let mut ex = exchange();
    ex.ack_new(&mut order(1, Side::Buy, 100, 2.0), 10).unwrap();
    ex.process(&event(EXCH_BUY_TRADE_EVENT, 10, 101.0, 10.0))
        .unwrap();
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 11, 99.0, 10.0))
        .unwrap();
    assert!(ex.orders[&1].reference_at.is_none());
    ex.process(&event(EXCH_BUY_TRADE_EVENT, 12, 101.0, 1.0))
        .unwrap();
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 12, 99.0, 10.0))
        .unwrap();
    assert_eq!(ex.state.values().trading_volume, 0.0);
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 13, 99.0, 1.0))
        .unwrap();
    assert_eq!(ex.orders[&1].order.leaves_qty, 1.0);
    ex.ack_new(&mut order(2, Side::Buy, 102, 5.0), 14).unwrap();
    ex.process(&event(EXCH_BUY_TRADE_EVENT, 15, 101.0, 0.5))
        .unwrap();
    assert!(!ex.orders.contains_key(&2));
    assert_eq!(ex.state.values().trading_volume, 1.0);
}

#[test]
fn modify_preserves_reduction_priority_but_reconfirms_increases_and_repricing() {
    let mut ex = exchange();
    ex.ack_new(&mut order(1, Side::Buy, 100, 5.0), 1).unwrap();
    ex.process(&event(EXCH_BUY_TRADE_EVENT, 2, 101.0, 1.0))
        .unwrap();
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 3, 99.0, 1.0))
        .unwrap();
    let mut req = order(1, Side::Buy, 100, 3.0);
    ex.ack_modify(&mut req, 4).unwrap();
    assert_eq!(req.exec_qty, 0.0);
    assert_eq!(ex.orders[&1].accepted_at, 1);
    assert_eq!(ex.orders[&1].reference_at, Some(2));
    req.qty = 4.0;
    ex.ack_modify(&mut req, 5).unwrap();
    assert_eq!(ex.orders[&1].reference_at, None);
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 6, 99.0, 20.0))
        .unwrap();
    assert_eq!(ex.orders[&1].order.leaves_qty, 4.0);
    req.price_tick = 99;
    ex.ack_modify(&mut req, 7).unwrap();
    assert_eq!(ex.orders[&1].accepted_at, 7);
    ex.ack_cancel(&mut req, 8);
    assert_eq!(req.status, Status::Canceled);
    assert_eq!(req.exec_qty, 0.0);
    assert!(ex.orders.is_empty());
}

#[test]
fn modification_subtracts_unseen_fills_and_nonfill_responses_carry_no_execution() {
    let mut ex = exchange();
    ex.ack_new(&mut order(1, Side::Buy, 100, 5.0), 1).unwrap();
    ex.process(&event(EXCH_BUY_TRADE_EVENT, 2, 101.0, 1.0))
        .unwrap();
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 3, 99.0, 2.0))
        .unwrap();
    let mut request = ex.orders[&1].order.clone();
    request.qty = 2.0; // caller has seen 2 filled, 3 remaining
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 4, 99.0, 1.0))
        .unwrap();
    ex.ack_modify(&mut request, 5).unwrap();
    assert_eq!(request.exec_qty, 0.0);
    assert_eq!(request.leaves_qty, 1.0); // the in-flight fill also reduces the new target
    assert_eq!(ex.orders[&1].accepted_at, 1);
    assert_eq!(ex.orders[&1].reference_at, Some(2));
    ex.process(&event(EXCH_SELL_TRADE_EVENT, 6, 99.0, 1.0))
        .unwrap();
    assert_eq!(ex.state.values().trading_volume, 4.0);
    ex.ack_cancel(&mut request, 7);
    assert_eq!(request.req, Status::Rejected);
    assert_eq!(request.exec_qty, 0.0);
    assert!(ex.ack_new(&mut order(2, Side::Buy, 100, 0.5), 8).is_err());
}

#[test]
fn fractional_lots_stay_aligned_across_fills_and_inflight_modifications() {
    for lot in [0.001, 0.01, 0.1] {
        for side in [Side::Buy, Side::Sell] {
            for reprice in [false, true] {
                let (bus, _) = order_bus(ConstantLatency::new(0, 0));
                let mut ex = Exchange::new(
                    HashMapMarketDepth::new(1.0, lot),
                    State::new(
                        LinearAsset::new(1.0),
                        TradingValueFeeModel::new(CommonFees::new(0.0, 0.0)),
                    ),
                    bus,
                );
                let (reference, trade, reference_px, trade_px) = if side == Side::Buy {
                    (EXCH_BUY_TRADE_EVENT, EXCH_SELL_TRADE_EVENT, 101.0, 98.0)
                } else {
                    (EXCH_SELL_TRADE_EVENT, EXCH_BUY_TRADE_EVENT, 99.0, 102.0)
                };
                ex.ack_new(&mut order(1, side, 100, 1_000_000.0 * lot), 1)
                    .unwrap();
                ex.process(&event(reference, 2, reference_px, lot)).unwrap();
                let mut request = ex.orders[&1].order.clone();
                request.qty = 101.0 * lot;
                if reprice {
                    request.price_tick = trade_px as i64;
                }
                for ts in 3..103 {
                    ex.process(&event(trade, ts, trade_px, lot)).unwrap();
                }
                ex.ack_modify(&mut request, 103).unwrap();
                assert_eq!(request.qty, lot);
                assert_eq!(request.leaves_qty, lot);
                ex.process(&event(reference, 104, reference_px, lot)).unwrap();
                ex.process(&event(trade, 105, trade_px, lot)).unwrap();
                assert!(ex.orders.is_empty());
                assert!((ex.state.values().trading_volume - 101.0 * lot).abs() < lot * 1e-10);
            }
        }
    }
}

#[test]
fn terminal_fill_does_not_release_a_pending_modify() {
    let data = Data::from_data(&[
        event(EXCH_BID_DEPTH_EVENT | LOCAL_EVENT, 0, 99.0, 5.0),
        event(EXCH_ASK_DEPTH_EVENT | LOCAL_EVENT, 0, 101.0, 5.0),
        event(EXCH_BUY_TRADE_EVENT | LOCAL_EVENT, 11, 101.0, 1.0),
        event(EXCH_SELL_TRADE_EVENT | LOCAL_EVENT, 12, 99.0, 2.0),
        event(EXCH_SELL_TRADE_EVENT | LOCAL_EVENT, 20, 99.0, 3.0),
        event(EXCH_BID_DEPTH_EVENT | LOCAL_EVENT, 100, 99.0, 5.0),
    ]);
    let asset = L2AssetBuilder::new()
        .data(vec![DataSource::Data(data)])
        .latency_model(ConstantLatency::new(10, 2))
        .asset_type(LinearAsset::new(1.0))
        .fee_model(TradingValueFeeModel::new(CommonFees::new(0.0, 0.0)))
        .queue_model(RiskAdverseQueueModel::new())
        .depth(|| HashMapMarketDepth::new(1.0, 1.0))
        .matching_mode(MatchingMode::TradeOnly)
        .exchange(ExchangeKind::PartialFillExchange)
        .build()
        .unwrap();
    let mut hbt = Backtest::builder().add_asset(asset).build().unwrap();
    hbt.elapse(0).unwrap();
    hbt.submit_buy_order(0, 1, 100.0, 5.0, TimeInForce::GTX, OrdType::Limit, false).unwrap();
    hbt.elapse(14).unwrap();
    hbt.modify(0, 1, 98.0, 3.0, false).unwrap();
    hbt.elapse(8).unwrap();
    assert_eq!(hbt.position(0), 5.0);
    hbt.clear_inactive_orders(None);
    let pending = &hbt.orders(0)[&1];
    assert_eq!(pending.status, Status::Filled);
    assert_eq!(pending.req, Status::Replaced);
    assert_eq!(pending.price(), 98.0);
    assert_eq!(pending.qty, 3.0);
    assert_eq!(pending.leaves_qty, 0.0);
    hbt.elapse(4).unwrap();
    assert_eq!(hbt.orders(0)[&1].req, Status::None);
    assert_eq!(hbt.state_values(0).num_trades, 2);
    hbt.clear_inactive_orders(None);
    assert!(hbt.orders(0).is_empty());
}

#[test]
fn local_partial_position_fees_and_cancel_in_flight_are_accounted_once() {
    let data = Data::from_data(&[
        event(EXCH_BID_DEPTH_EVENT | LOCAL_EVENT, 0, 99.0, 5.0),
        event(EXCH_ASK_DEPTH_EVENT | LOCAL_EVENT, 0, 101.0, 5.0),
        event(EXCH_BUY_TRADE_EVENT | LOCAL_EVENT, 11, 101.0, 1.0),
        event(EXCH_SELL_TRADE_EVENT | LOCAL_EVENT, 12, 99.0, 2.0),
        event(EXCH_SELL_TRADE_EVENT | LOCAL_EVENT, 20, 99.0, 1.0),
        event(EXCH_SELL_TRADE_EVENT | LOCAL_EVENT, 20, 99.0, 1.0),
        event(EXCH_SELL_TRADE_EVENT | LOCAL_EVENT, 25, 99.0, 20.0),
        event(EXCH_BID_DEPTH_EVENT | LOCAL_EVENT, 100, 99.0, 5.0),
    ]);
    let asset = L2AssetBuilder::new()
        .data(vec![DataSource::Data(data)])
        .latency_model(ConstantLatency::new(10, 2))
        .asset_type(LinearAsset::new(1.0))
        .fee_model(TradingValueFeeModel::new(CommonFees::new(0.001, 0.01)))
        .queue_model(RiskAdverseQueueModel::new())
        .depth(|| HashMapMarketDepth::new(1.0, 1.0))
        .matching_mode(MatchingMode::TradeOnly)
        .exchange(ExchangeKind::PartialFillExchange)
        .build()
        .unwrap();
    let mut hbt = Backtest::builder().add_asset(asset).build().unwrap();
    let mut responses = Vec::new();
    hbt.drain_order_responses(&mut responses);
    assert!(responses.is_empty());
    hbt.enable_order_response_buffer(true);
    hbt.elapse(0).unwrap();
    for tif in [TimeInForce::GTC, TimeInForce::IOC, TimeInForce::FOK] {
        assert!(
            hbt.submit_buy_order(0, 99, 100.0, 5.0, tif, OrdType::Limit, false)
                .is_err()
        );
    }
    assert!(
        hbt.submit_buy_order(0, 99, 100.0, 5.0, TimeInForce::GTX, OrdType::Market, false)
            .is_err()
    );
    hbt.submit_buy_order(0, 1, 100.0, 5.0, TimeInForce::GTX, OrdType::Limit, false)
        .unwrap();
    hbt.elapse(13).unwrap();
    assert_eq!(hbt.position(0), 0.0); // response is still in flight
    hbt.elapse(1).unwrap();
    assert_eq!(hbt.position(0), 2.0);
    assert_eq!(hbt.orders(0)[&1].status, Status::PartiallyFilled);
    hbt.cancel(0, 1, false).unwrap(); // effective at 24
    hbt.elapse(8).unwrap();
    assert_eq!(hbt.position(0), 4.0);
    assert_eq!(hbt.orders(0)[&1].req, Status::Canceled);
    assert!(!hbt.orders(0)[&1].cancellable());
    hbt.elapse(12).unwrap();
    assert_eq!(hbt.position(0), 4.0);
    assert_eq!(hbt.orders(0)[&1].leaves_qty, 1.0);
    assert_eq!(hbt.orders(0)[&1].status, Status::Canceled);
    assert!((hbt.state_values(0).fee - 0.4).abs() < 1e-12);
    assert_eq!(hbt.state_values(0).num_trades, 3);
    hbt.clear_inactive_orders(None);
    hbt.drain_order_responses(&mut responses);
    assert_eq!(responses.len(), 5); // new, three partial executions, cancel
    assert!(responses.iter().all(|r| r.asset_no == 0));
    assert_eq!(
        responses.iter().map(|r| r.received_ts).collect::<Vec<_>>(),
        [12, 14, 22, 22, 26]
    );
    assert_eq!(
        responses
            .iter()
            .map(|r| r.order.exec_qty)
            .collect::<Vec<_>>(),
        [0.0, 2.0, 1.0, 1.0, 0.0]
    );
    responses.clear();
    hbt.drain_order_responses(&mut responses);
    assert!(responses.is_empty());
    hbt.enable_order_response_buffer(false);
}
