use std::{
    collections::HashMap,
    io::Error as IoError,
    ops::{Deref, DerefMut},
    sync::Arc,
};

pub use data::DataSource;
use data::Reader;
use models::FeeModel;
use thiserror::Error;

pub use crate::backtest::{
    models::L3QueueModel,
    proc::{L3Local, L3NoPartialFillExchange},
};
use crate::{
    backtest::{
        assettype::AssetType,
        data::{Data, FeedLatencyAdjustment, NpyDTyped, StreamPrefetchLimiter},
        evs::{EventIntentKind, EventSet},
        models::{LatencyModel, QueueModel},
        order::order_bus,
        proc::{
            Local, LocalProcessor, NoPartialFillExchange, PartialFillExchange, Processor,
            TradeOnlyPartialFillExchange,
        },
        state::State,
    },
    depth::{L2MarketDepth, L3MarketDepth, MarketDepth},
    prelude::{
        Bot, OrdType, Order, OrderId, OrderRequest, Side, StateValues, TimeInForce,
        UNTIL_END_OF_DATA, WaitOrderResponse,
    },
    types::{BuildError, ElapseResult, Event, LOCAL_TRADE_EVENT},
};

/// Provides asset types.
pub mod assettype;

pub mod models;

/// OrderBus implementation
pub mod order;

/// Local and exchange models
pub mod proc;

/// Trading state.
pub mod state;

/// Recorder for a bot's trading statistics.
pub mod recorder;

pub mod data;
mod evs;

/// Errors that can occur during backtesting.
#[derive(Error, Debug)]
pub enum BacktestError {
    #[error("Order related to a given order id already exists")]
    OrderIdExist,
    #[error("Order request is in process")]
    OrderRequestInProcess,
    #[error("Order not found")]
    OrderNotFound,
    #[error("order request is invalid")]
    InvalidOrderRequest,
    #[error("order status is invalid to proceed the request")]
    InvalidOrderStatus,
    #[error("end of data")]
    EndOfData,
    #[error("data error: {0:?}")]
    DataError(#[from] IoError),
}

/// Backtesting Asset
pub struct Asset<L: ?Sized, E: ?Sized, D: NpyDTyped + Clone /* todo: ugly bounds */> {
    pub local: Box<L>,
    pub exch: Box<E>,
    pub reader: Reader<D>,
}

impl<L, E, D: NpyDTyped + Clone> Asset<L, E, D> {
    /// Constructs an instance of `Asset`. Use this method if a custom local processor or an
    /// exchange processor is needed.
    pub fn new(local: L, exch: E, reader: Reader<D>) -> Self {
        Self {
            local: Box::new(local),
            exch: Box::new(exch),
            reader,
        }
    }

    /// Returns an `L2AssetBuilder`.
    pub fn l2_builder<LM, AT, QM, MD, FM>() -> L2AssetBuilder<LM, AT, QM, MD, FM>
    where
        AT: AssetType + Clone + 'static,
        MD: MarketDepth + L2MarketDepth + 'static,
        QM: QueueModel<MD> + 'static,
        LM: LatencyModel + Clone + 'static,
        FM: FeeModel + Clone + 'static,
    {
        L2AssetBuilder::new()
    }

    /// Returns an `L3AssetBuilder`.
    pub fn l3_builder<LM, AT, QM, MD, FM>() -> L3AssetBuilder<LM, AT, QM, MD, FM>
    where
        AT: AssetType + Clone + 'static,
        MD: MarketDepth + L3MarketDepth + 'static,
        QM: L3QueueModel<MD> + 'static,
        LM: LatencyModel + Clone + 'static,
        FM: FeeModel + Clone + 'static,
        BacktestError: From<<MD as L3MarketDepth>::Error>,
    {
        L3AssetBuilder::new()
    }
}

/// Exchange model kind.
pub enum ExchangeKind {
    /// Uses [NoPartialFillExchange](`NoPartialFillExchange`).
    NoPartialFillExchange,
    /// Uses [PartialFillExchange](`PartialFillExchange`).
    PartialFillExchange,
}

/// Events allowed to trigger level-2 executions.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum MatchingMode {
    /// Match on both order-book updates and trades, including immediate liquidity taking.
    #[default]
    BookAndTrade,
    /// Match only on subsequent trades, with a one-time same-side reference for liquidity taking.
    ///
    /// The first same-side aggressor trade estimates the opposite quote: crossing GTC orders
    /// take at that price, while GTX orders expire. Opposing trades can fill as maker at the
    /// limit price only strictly after a noncrossing reference. Until then, opposing trades
    /// neither fill orders nor advance queues. Book data only initializes queue positions;
    /// depth updates do not advance queues, trigger executions or classify fees.
    /// NoPartialFillExchange supports GTC/GTX limits. PartialFillExchange selects
    /// [`TradeOnlyPartialFillExchange`], supporting only GTX limits and a shared conservative
    /// queue (the builder's per-order queue model is not used in this combination).
    TradeOnly,
}

/// A level-2 asset builder.
pub struct L2AssetBuilder<LM, AT, QM, MD, FM> {
    latency_model: Option<LM>,
    asset_type: Option<AT>,
    data: Vec<DataSource<Event>>,
    parallel_load: bool,
    latency_offset: i64,
    fee_model: Option<FM>,
    exch_kind: ExchangeKind,
    matching_mode: MatchingMode,
    last_trades_cap: usize,
    queue_model: Option<QM>,
    depth_builder: Option<Box<dyn Fn() -> MD>>,
}

impl<LM, AT, QM, MD, FM> L2AssetBuilder<LM, AT, QM, MD, FM>
where
    AT: AssetType + Clone + 'static,
    MD: MarketDepth + L2MarketDepth + 'static,
    QM: QueueModel<MD> + 'static,
    LM: LatencyModel + Clone + 'static,
    FM: FeeModel + Clone + 'static,
{
    /// Constructs an `L2AssetBuilder`.
    pub fn new() -> Self {
        Self {
            latency_model: None,
            asset_type: None,
            data: vec![],
            parallel_load: false,
            latency_offset: 0,
            fee_model: None,
            exch_kind: ExchangeKind::NoPartialFillExchange,
            matching_mode: MatchingMode::default(),
            last_trades_cap: 0,
            queue_model: None,
            depth_builder: None,
        }
    }

    /// Sets the feed data.
    pub fn data(self, data: Vec<DataSource<Event>>) -> Self {
        Self { data, ..self }
    }

    /// Sets whether to load the next data in parallel with backtesting. This can speed up the
    /// backtest by reducing data loading time, but it also increases memory usage.
    /// The default value is `true`.
    pub fn parallel_load(self, parallel_load: bool) -> Self {
        Self {
            parallel_load,
            ..self
        }
    }

    /// Sets the latency offset to adjust the feed latency by the specified amount. This is
    /// particularly useful in cross-exchange backtesting, where the feed data is collected from a
    /// different site than the one where the strategy is intended to run.
    pub fn latency_offset(self, latency_offset: i64) -> Self {
        Self {
            latency_offset,
            ..self
        }
    }

    /// Sets a latency model.
    pub fn latency_model(self, latency_model: LM) -> Self {
        Self {
            latency_model: Some(latency_model),
            ..self
        }
    }

    /// Sets an asset type.
    pub fn asset_type(self, asset_type: AT) -> Self {
        Self {
            asset_type: Some(asset_type),
            ..self
        }
    }

    /// Sets a fee model.
    pub fn fee_model(self, fee_model: FM) -> Self {
        Self {
            fee_model: Some(fee_model),
            ..self
        }
    }

    /// Sets an exchange model. The default value is [`NoPartialFillExchange`].
    pub fn exchange(self, exch_kind: ExchangeKind) -> Self {
        Self { exch_kind, ..self }
    }

    /// Selects which events can trigger executions. Defaults to [`MatchingMode::BookAndTrade`].
    pub fn matching_mode(self, matching_mode: MatchingMode) -> Self {
        Self {
            matching_mode,
            ..self
        }
    }

    /// Sets the initial capacity of the vector storing the last market trades.
    /// The default value is `0`, indicating that no last trades are stored.
    pub fn last_trades_capacity(self, capacity: usize) -> Self {
        Self {
            last_trades_cap: capacity,
            ..self
        }
    }

    /// Sets a queue model.
    pub fn queue_model(self, queue_model: QM) -> Self {
        Self {
            queue_model: Some(queue_model),
            ..self
        }
    }

    /// Sets a market depth builder.
    pub fn depth<Builder>(self, builder: Builder) -> Self
    where
        Builder: Fn() -> MD + 'static,
    {
        Self {
            depth_builder: Some(Box::new(builder)),
            ..self
        }
    }

    /// Builds an `Asset`.
    pub fn build(self) -> Result<Asset<dyn LocalProcessor<MD>, dyn Processor, Event>, BuildError> {
        let trade_partial = self.matching_mode == MatchingMode::TradeOnly
            && matches!(self.exch_kind, ExchangeKind::PartialFillExchange);
        let reader = if self.latency_offset == 0 {
            Reader::builder()
                .parallel_load(self.parallel_load)
                .data(self.data)
                .build()
                .map_err(|err| BuildError::Error(err.into()))?
        } else {
            Reader::builder()
                .parallel_load(self.parallel_load)
                .data(self.data)
                .preprocessor(FeedLatencyAdjustment::new(self.latency_offset))
                .build()
                .map_err(|err| BuildError::Error(err.into()))?
        };

        let create_depth = self
            .depth_builder
            .as_ref()
            .ok_or(BuildError::BuilderIncomplete("depth"))?;
        let order_latency = self
            .latency_model
            .clone()
            .ok_or(BuildError::BuilderIncomplete("order_latency"))?;
        let asset_type = self
            .asset_type
            .clone()
            .ok_or(BuildError::BuilderIncomplete("asset_type"))?;
        let fee_model = self
            .fee_model
            .clone()
            .ok_or(BuildError::BuilderIncomplete("fee_model"))?;

        let (order_e2l, order_l2e) = order_bus(order_latency);

        let local = Local::new(
            create_depth(),
            State::new(asset_type, fee_model),
            self.last_trades_cap,
            order_l2e,
        )
        .gtx_only(trade_partial);

        let queue_model = self
            .queue_model
            .ok_or(BuildError::BuilderIncomplete("queue_model"))?;
        let asset_type = self
            .asset_type
            .clone()
            .ok_or(BuildError::BuilderIncomplete("asset_type"))?;
        let fee_model = self
            .fee_model
            .clone()
            .ok_or(BuildError::BuilderIncomplete("fee_model"))?;

        match self.exch_kind {
            ExchangeKind::NoPartialFillExchange => {
                let exch = NoPartialFillExchange::new(
                    create_depth(),
                    State::new(asset_type, fee_model),
                    queue_model,
                    order_e2l,
                )
                .matching_mode(self.matching_mode);

                Ok(Asset {
                    local: Box::new(local),
                    exch: Box::new(exch),
                    reader,
                })
            }
            ExchangeKind::PartialFillExchange => {
                if trade_partial {
                    return Ok(Asset {
                        local: Box::new(local),
                        exch: Box::new(TradeOnlyPartialFillExchange::new(
                            create_depth(),
                            State::new(asset_type, fee_model),
                            order_e2l,
                        )),
                        reader,
                    });
                }
                let exch = PartialFillExchange::new(
                    create_depth(),
                    State::new(asset_type, fee_model),
                    queue_model,
                    order_e2l,
                );

                Ok(Asset {
                    local: Box::new(local),
                    exch: Box::new(exch),
                    reader,
                })
            }
        }
    }
}

impl<LM, AT, QM, MD, FM> Default for L2AssetBuilder<LM, AT, QM, MD, FM>
where
    AT: AssetType + Clone + 'static,
    MD: MarketDepth + L2MarketDepth + 'static,
    QM: QueueModel<MD> + 'static,
    LM: LatencyModel + Clone + 'static,
    FM: FeeModel + Clone + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

/// A level-3 asset builder.
pub struct L3AssetBuilder<LM, AT, QM, MD, FM> {
    latency_model: Option<LM>,
    asset_type: Option<AT>,
    data: Vec<DataSource<Event>>,
    parallel_load: bool,
    latency_offset: i64,
    fee_model: Option<FM>,
    exch_kind: ExchangeKind,
    last_trades_cap: usize,
    queue_model: Option<QM>,
    depth_builder: Option<Box<dyn Fn() -> MD>>,
}

impl<LM, AT, QM, MD, FM> L3AssetBuilder<LM, AT, QM, MD, FM>
where
    AT: AssetType + Clone + 'static,
    MD: MarketDepth + L3MarketDepth + 'static,
    QM: L3QueueModel<MD> + 'static,
    LM: LatencyModel + Clone + 'static,
    FM: FeeModel + Clone + 'static,
    BacktestError: From<<MD as L3MarketDepth>::Error>,
{
    /// Constructs an `L3AssetBuilder`.
    pub fn new() -> Self {
        Self {
            latency_model: None,
            asset_type: None,
            data: vec![],
            parallel_load: false,
            latency_offset: 0,
            fee_model: None,
            exch_kind: ExchangeKind::NoPartialFillExchange,
            last_trades_cap: 0,
            queue_model: None,
            depth_builder: None,
        }
    }

    /// Sets the feed data.
    pub fn data(self, data: Vec<DataSource<Event>>) -> Self {
        Self { data, ..self }
    }

    /// Sets whether to load the next data in parallel with backtesting. This can speed up the
    /// backtest by reducing data loading time, but it also increases memory usage.
    /// The default value is `true`.
    pub fn parallel_load(self, parallel_load: bool) -> Self {
        Self {
            parallel_load,
            ..self
        }
    }

    /// Sets the latency offset to adjust the feed latency by the specified amount. This is
    /// particularly useful in cross-exchange backtesting, where the feed data is collected from a
    /// different site than the one where the strategy is intended to run.
    pub fn latency_offset(self, latency_offset: i64) -> Self {
        Self {
            latency_offset,
            ..self
        }
    }

    /// Sets a latency model.
    pub fn latency_model(self, latency_model: LM) -> Self {
        Self {
            latency_model: Some(latency_model),
            ..self
        }
    }

    /// Sets an asset type.
    pub fn asset_type(self, asset_type: AT) -> Self {
        Self {
            asset_type: Some(asset_type),
            ..self
        }
    }

    /// Sets a fee model.
    pub fn fee_model(self, fee_model: FM) -> Self {
        Self {
            fee_model: Some(fee_model),
            ..self
        }
    }

    /// Sets an exchange model. The default value is [`NoPartialFillExchange`].
    pub fn exchange(self, exch_kind: ExchangeKind) -> Self {
        Self { exch_kind, ..self }
    }

    /// Sets the initial capacity of the vector storing the last market trades.
    /// The default value is `0`, indicating that no last trades are stored.
    pub fn last_trades_capacity(self, capacity: usize) -> Self {
        Self {
            last_trades_cap: capacity,
            ..self
        }
    }

    /// Sets a queue model.
    pub fn queue_model(self, queue_model: QM) -> Self {
        Self {
            queue_model: Some(queue_model),
            ..self
        }
    }

    /// Sets a market depth builder.
    pub fn depth<Builder>(self, builder: Builder) -> Self
    where
        Builder: Fn() -> MD + 'static,
    {
        Self {
            depth_builder: Some(Box::new(builder)),
            ..self
        }
    }

    /// Builds an `Asset`.
    pub fn build(self) -> Result<Asset<dyn LocalProcessor<MD>, dyn Processor, Event>, BuildError> {
        let reader = if self.latency_offset == 0 {
            Reader::builder()
                .parallel_load(self.parallel_load)
                .data(self.data)
                .build()
                .map_err(|err| BuildError::Error(err.into()))?
        } else {
            Reader::builder()
                .parallel_load(self.parallel_load)
                .data(self.data)
                .preprocessor(FeedLatencyAdjustment::new(self.latency_offset))
                .build()
                .map_err(|err| BuildError::Error(err.into()))?
        };

        let create_depth = self
            .depth_builder
            .as_ref()
            .ok_or(BuildError::BuilderIncomplete("depth"))?;
        let order_latency = self
            .latency_model
            .clone()
            .ok_or(BuildError::BuilderIncomplete("order_latency"))?;
        let asset_type = self
            .asset_type
            .clone()
            .ok_or(BuildError::BuilderIncomplete("asset_type"))?;
        let fee_model = self
            .fee_model
            .clone()
            .ok_or(BuildError::BuilderIncomplete("fee_model"))?;

        let (order_e2l, order_l2e) = order_bus(order_latency);

        let local = L3Local::new(
            create_depth(),
            State::new(asset_type, fee_model),
            self.last_trades_cap,
            order_l2e,
        );

        let queue_model = self
            .queue_model
            .ok_or(BuildError::BuilderIncomplete("queue_model"))?;
        let asset_type = self
            .asset_type
            .clone()
            .ok_or(BuildError::BuilderIncomplete("asset_type"))?;
        let fee_model = self
            .fee_model
            .clone()
            .ok_or(BuildError::BuilderIncomplete("fee_model"))?;

        match self.exch_kind {
            ExchangeKind::NoPartialFillExchange => {
                let exch = L3NoPartialFillExchange::new(
                    create_depth(),
                    State::new(asset_type, fee_model),
                    queue_model,
                    order_e2l,
                );

                Ok(Asset {
                    local: Box::new(local),
                    exch: Box::new(exch),
                    reader,
                })
            }
            ExchangeKind::PartialFillExchange => {
                unimplemented!();
            }
        }
    }
}

impl<LM, AT, QM, MD, FM> Default for L3AssetBuilder<LM, AT, QM, MD, FM>
where
    AT: AssetType + Clone + 'static,
    MD: MarketDepth + L3MarketDepth + 'static,
    QM: L3QueueModel<MD> + 'static,
    LM: LatencyModel + Clone + 'static,
    FM: FeeModel + Clone + 'static,
    BacktestError: From<<MD as L3MarketDepth>::Error>,
{
    fn default() -> Self {
        Self::new()
    }
}

/// [`Backtest`] builder.
pub struct BacktestBuilder<MD> {
    local: Vec<BacktestProcessorState<Box<dyn LocalProcessor<MD>>>>,
    exch: Vec<BacktestProcessorState<Box<dyn Processor>>>,
    stream_prefetch_threads: usize,
}

impl<MD> BacktestBuilder<MD> {
    /// Sets the maximum number of stream chunks that can be prefetched concurrently.
    ///
    /// The default value is `0`, which disables stream prefetching. Stream prefetching is also
    /// gated by each asset reader's `parallel_load` setting.
    pub fn stream_prefetch_threads(self, stream_prefetch_threads: usize) -> Self {
        Self {
            stream_prefetch_threads,
            ..self
        }
    }

    /// Adds [`Asset`], which will undergo simulation within the backtester.
    pub fn add_asset(self, asset: Asset<dyn LocalProcessor<MD>, dyn Processor, Event>) -> Self {
        let mut self_ = Self { ..self };
        let mut reader = asset.reader;
        reader.set_data_consumers(2);
        self_
            .local
            .push(BacktestProcessorState::new(asset.local, reader.clone()));
        self_
            .exch
            .push(BacktestProcessorState::new(asset.exch, reader));
        self_
    }

    /// Builds [`Backtest`].
    pub fn build(self) -> Result<Backtest<MD>, BuildError> {
        let mut local = self.local;
        let mut exch = self.exch;
        let num_assets = local.len();
        if local.len() != num_assets || exch.len() != num_assets {
            panic!();
        }
        if self.stream_prefetch_threads > 0 {
            let limiter = Some(Arc::new(StreamPrefetchLimiter::new(
                self.stream_prefetch_threads,
            )));
            for state in local.iter_mut() {
                state.reader.set_stream_prefetch_limiter(limiter.clone());
            }
            for state in exch.iter_mut() {
                state.reader.set_stream_prefetch_limiter(limiter.clone());
            }
        }
        Ok(Backtest {
            cur_ts: i64::MAX,
            evs: EventSet::new(num_assets),
            local,
            exch,
            market_feed_updates: Vec::with_capacity(num_assets),
            market_feed_update_pos: vec![None; num_assets],
            order_responses: None,
        })
    }
}

/// This backtester provides multi-asset and multi-exchange model backtesting, allowing you to
/// configure different setups such as queue models or asset types for each asset. However, this may
/// result in slightly slower performance compared to [`Backtest`].
pub struct Backtest<MD> {
    cur_ts: i64,
    evs: EventSet,
    local: Vec<BacktestProcessorState<Box<dyn LocalProcessor<MD>>>>,
    exch: Vec<BacktestProcessorState<Box<dyn Processor>>>,
    market_feed_updates: Vec<MarketFeedUpdate>,
    market_feed_update_pos: Vec<Option<usize>>,
    order_responses: Option<Vec<OrderResponse>>,
}

/// One raw response in local receipt order. `order.exec_qty` is an execution delta,
/// not a cumulative quantity; only Filled/PartiallyFilled non-rejected responses execute.
#[derive(Debug, Clone)]
pub struct OrderResponse {
    pub asset_no: usize,
    pub received_ts: i64,
    pub order: Order,
}

#[derive(Debug, Clone, Copy)]
pub struct MarketFeedUpdate {
    pub asset_no: usize,
    pub exch_ts: i64,
    pub local_ts: i64,
    pub trade_seen: bool,
    pub bbo_changed: bool,
    pub best_bid: f64,
    pub best_bid_qty: f64,
    pub best_ask: f64,
    pub best_ask_qty: f64,
}

impl<P: Processor> Deref for BacktestProcessorState<P> {
    type Target = P;

    fn deref(&self) -> &Self::Target {
        &self.processor
    }
}

impl<P: Processor> DerefMut for BacktestProcessorState<P> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.processor
    }
}

/// Per asset backtesting state used internally to advance event buffers.
pub struct BacktestProcessorState<P: Processor> {
    data: Data<Event>,
    processor: P,
    reader: Reader<Event>,
    row: Option<usize>,
}

impl<P: Processor> BacktestProcessorState<P> {
    fn new(processor: P, reader: Reader<Event>) -> BacktestProcessorState<P> {
        Self {
            data: Data::empty(),
            processor,
            reader,
            row: None,
        }
    }

    /// Get the index of the next available row, only advancing the reader if there's no
    /// row currently available.
    fn next_row(&mut self) -> Result<usize, BacktestError> {
        if self.row.is_none() {
            let _ = self.advance()?;
        }

        self.row.ok_or(BacktestError::EndOfData)
    }

    /// Advance the state of this processor to the next available event and return the
    /// timestamp it occurred at, if any.
    fn advance(&mut self) -> Result<i64, BacktestError> {
        loop {
            let start = self.row.map(|rn| rn + 1).unwrap_or(0);

            for rn in start..self.data.len() {
                if let Some(ts) = self.processor.event_seen_timestamp(&self.data[rn]) {
                    self.row = Some(rn);
                    return Ok(ts);
                }
            }

            let next = self.reader.next_data()?;

            self.reader.release(std::mem::replace(&mut self.data, next));
            self.row = None;
        }
    }
}

impl<MD> Backtest<MD>
where
    MD: MarketDepth,
{
    pub fn builder() -> BacktestBuilder<MD> {
        BacktestBuilder {
            local: vec![],
            exch: vec![],
            stream_prefetch_threads: 0,
        }
    }

    pub fn new(
        local: Vec<Box<dyn LocalProcessor<MD>>>,
        exch: Vec<Box<dyn Processor>>,
        reader: Vec<Reader<Event>>,
    ) -> Self {
        let num_assets = local.len();
        if local.len() != num_assets || exch.len() != num_assets || reader.len() != num_assets {
            panic!();
        }

        let reader = reader
            .into_iter()
            .map(|mut reader| {
                reader.set_data_consumers(2);
                reader
            })
            .collect::<Vec<_>>();

        let local = local
            .into_iter()
            .zip(reader.iter())
            .map(|(proc, reader)| BacktestProcessorState::new(proc, reader.clone()))
            .collect();
        let exch = exch
            .into_iter()
            .zip(reader.iter())
            .map(|(proc, reader)| BacktestProcessorState::new(proc, reader.clone()))
            .collect();

        Self {
            local,
            exch,
            cur_ts: i64::MAX,
            evs: EventSet::new(num_assets),
            market_feed_updates: Vec::with_capacity(num_assets),
            market_feed_update_pos: vec![None; num_assets],
            order_responses: None,
        }
    }

    pub fn drain_market_feed_updates(&mut self, out: &mut Vec<MarketFeedUpdate>) {
        out.extend(self.market_feed_updates.drain(..));
        self.market_feed_update_pos.fill(None);
    }

    /// Enables lossless response buffering from this point onward. Disabled by default.
    /// Drain regularly; responses are never dropped or coalesced. Disabling drops the buffer.
    pub fn enable_order_response_buffer(&mut self, enabled: bool) {
        if enabled {
            self.order_responses.get_or_insert_with(Vec::new);
        } else {
            self.order_responses = None;
        }
    }

    /// Appends buffered responses in receipt order, preserving equal-timestamp responses.
    pub fn drain_order_responses(&mut self, out: &mut Vec<OrderResponse>) {
        if let Some(responses) = &mut self.order_responses {
            out.append(responses);
        }
    }

    fn record_market_feed_update(&mut self, update: MarketFeedUpdate) {
        if let Some(pos) = self.market_feed_update_pos[update.asset_no] {
            let old = &mut self.market_feed_updates[pos];
            old.exch_ts = update.exch_ts;
            old.local_ts = update.local_ts;
            old.trade_seen |= update.trade_seen;
            old.bbo_changed |= update.bbo_changed;
            old.best_bid = update.best_bid;
            old.best_bid_qty = update.best_bid_qty;
            old.best_ask = update.best_ask;
            old.best_ask_qty = update.best_ask_qty;
        } else {
            self.market_feed_update_pos[update.asset_no] = Some(self.market_feed_updates.len());
            self.market_feed_updates.push(update);
        }
    }

    fn initialize_evs(&mut self) -> Result<(), BacktestError> {
        for (asset_no, local) in self.local.iter_mut().enumerate() {
            match local.advance() {
                Ok(ts) => self.evs.update_local_data(asset_no, ts),
                Err(BacktestError::EndOfData) => {
                    self.evs.invalidate_local_data(asset_no);
                }
                Err(e) => {
                    return Err(e);
                }
            }
        }
        for (asset_no, exch) in self.exch.iter_mut().enumerate() {
            match exch.advance() {
                Ok(ts) => self.evs.update_exch_data(asset_no, ts),
                Err(BacktestError::EndOfData) => {
                    self.evs.invalidate_exch_data(asset_no);
                }
                Err(e) => {
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    pub fn goto_end(&mut self) -> Result<ElapseResult, BacktestError> {
        if self.cur_ts == i64::MAX {
            self.initialize_evs()?;
            match self.evs.next() {
                Some(ev) => {
                    self.cur_ts = ev.timestamp;
                }
                None => {
                    return Ok(ElapseResult::EndOfData);
                }
            }
        }
        self.goto::<false>(UNTIL_END_OF_DATA, WaitOrderResponse::None)
    }

    fn goto<const WAIT_NEXT_FEED: bool>(
        &mut self,
        timestamp: i64,
        wait_order_response: WaitOrderResponse,
    ) -> Result<ElapseResult, BacktestError> {
        let mut result = ElapseResult::Ok;
        let mut timestamp = timestamp;
        for (asset_no, local) in self.local.iter().enumerate() {
            self.evs
                .update_exch_order(asset_no, local.earliest_send_order_timestamp());
            self.evs
                .update_local_order(asset_no, local.earliest_recv_order_timestamp());
        }
        loop {
            match self.evs.next() {
                Some(ev) => {
                    if ev.timestamp > timestamp {
                        self.cur_ts = timestamp;
                        return Ok(result);
                    }
                    match ev.kind {
                        EventIntentKind::LocalData => {
                            let (next, update) = {
                                let local = unsafe { self.local.get_unchecked_mut(ev.asset_no) };
                                match local.next_row() {
                                    Ok(row) => {
                                        let event = &local.data[row];
                                        let depth = local.processor.depth();
                                        let before = (
                                            depth.best_bid(),
                                            depth.best_bid_qty(),
                                            depth.best_ask(),
                                            depth.best_ask_qty(),
                                        );

                                        local.processor.process(event)?;

                                        let depth = local.processor.depth();
                                        let after = (
                                            depth.best_bid(),
                                            depth.best_bid_qty(),
                                            depth.best_ask(),
                                            depth.best_ask_qty(),
                                        );
                                        let update = MarketFeedUpdate {
                                            asset_no: ev.asset_no,
                                            exch_ts: event.exch_ts,
                                            local_ts: event.local_ts,
                                            trade_seen: event.is(LOCAL_TRADE_EVENT),
                                            bbo_changed: before != after,
                                            best_bid: after.0,
                                            best_bid_qty: after.1,
                                            best_ask: after.2,
                                            best_ask_qty: after.3,
                                        };

                                        (local.advance(), Some(update))
                                    }
                                    Err(e) => (Err(e), None),
                                }
                            };

                            if let Some(update) = update {
                                self.record_market_feed_update(update);
                            }

                            match next {
                                Ok(next_ts) => {
                                    self.evs.update_local_data(ev.asset_no, next_ts);
                                }
                                Err(BacktestError::EndOfData) => {
                                    self.evs.invalidate_local_data(ev.asset_no);
                                }
                                Err(e) => {
                                    return Err(e);
                                }
                            }
                            if WAIT_NEXT_FEED {
                                timestamp = ev.timestamp;
                                result = ElapseResult::MarketFeed;
                            }
                        }
                        EventIntentKind::LocalOrder => {
                            let local = unsafe { self.local.get_unchecked_mut(ev.asset_no) };
                            let wait_order_resp_id = match wait_order_response {
                                WaitOrderResponse::Specified {
                                    asset_no: wait_order_asset_no,
                                    order_id: wait_order_id,
                                } if ev.asset_no == wait_order_asset_no => Some(wait_order_id),
                                _ => None,
                            };
                            let received = if let Some(responses) = &mut self.order_responses {
                                local.process_recv_order_with_handler(
                                    ev.timestamp,
                                    wait_order_resp_id,
                                    &mut |order| {
                                        responses.push(OrderResponse {
                                            asset_no: ev.asset_no,
                                            received_ts: ev.timestamp,
                                            order: order.clone(),
                                        })
                                    },
                                )?
                            } else {
                                local.process_recv_order(ev.timestamp, wait_order_resp_id)?
                            };
                            if received || wait_order_response == WaitOrderResponse::Any {
                                timestamp = ev.timestamp;
                                if WAIT_NEXT_FEED {
                                    result = ElapseResult::OrderResponse;
                                }
                            }
                            self.evs.update_local_order(
                                ev.asset_no,
                                local.earliest_recv_order_timestamp(),
                            );
                        }
                        EventIntentKind::ExchData => {
                            let exch = unsafe { self.exch.get_unchecked_mut(ev.asset_no) };
                            let next = exch.next_row().and_then(|row| {
                                exch.processor.process(&exch.data[row])?;
                                exch.advance()
                            });

                            match next {
                                Ok(next_ts) => {
                                    self.evs.update_exch_data(ev.asset_no, next_ts);
                                }
                                Err(BacktestError::EndOfData) => {
                                    self.evs.invalidate_exch_data(ev.asset_no);
                                }
                                Err(e) => {
                                    return Err(e);
                                }
                            }
                            self.evs.update_local_order(
                                ev.asset_no,
                                exch.earliest_send_order_timestamp(),
                            );
                        }
                        EventIntentKind::ExchOrder => {
                            let exch = unsafe { self.exch.get_unchecked_mut(ev.asset_no) };
                            let _ = exch.process_recv_order(ev.timestamp, None)?;
                            self.evs.update_exch_order(
                                ev.asset_no,
                                exch.earliest_recv_order_timestamp(),
                            );
                            self.evs.update_local_order(
                                ev.asset_no,
                                exch.earliest_send_order_timestamp(),
                            );
                        }
                    }
                }
                None => {
                    return Ok(ElapseResult::EndOfData);
                }
            }
        }
    }
}

impl<MD> Bot<MD> for Backtest<MD>
where
    MD: MarketDepth,
{
    type Error = BacktestError;

    #[inline]
    fn current_timestamp(&self) -> i64 {
        self.cur_ts
    }

    #[inline]
    fn num_assets(&self) -> usize {
        self.local.len()
    }

    #[inline]
    fn position(&self, asset_no: usize) -> f64 {
        self.local.get(asset_no).unwrap().position()
    }

    #[inline]
    fn state_values(&self, asset_no: usize) -> &StateValues {
        self.local.get(asset_no).unwrap().state_values()
    }

    fn depth(&self, asset_no: usize) -> &MD {
        self.local.get(asset_no).unwrap().depth()
    }

    fn last_trades(&self, asset_no: usize) -> &[Event] {
        self.local.get(asset_no).unwrap().last_trades()
    }

    #[inline]
    fn clear_last_trades(&mut self, asset_no: Option<usize>) {
        match asset_no {
            Some(an) => {
                let local = self.local.get_mut(an).unwrap();
                local.clear_last_trades();
            }
            None => {
                for local in self.local.iter_mut() {
                    local.clear_last_trades();
                }
            }
        }
    }

    #[inline]
    fn orders(&self, asset_no: usize) -> &HashMap<u64, Order> {
        self.local.get(asset_no).unwrap().orders()
    }

    #[inline]
    fn submit_buy_order(
        &mut self,
        asset_no: usize,
        order_id: OrderId,
        price: f64,
        qty: f64,
        time_in_force: TimeInForce,
        order_type: OrdType,
        wait: bool,
    ) -> Result<ElapseResult, Self::Error> {
        let local = self.local.get_mut(asset_no).unwrap();
        local.submit_order(
            order_id,
            Side::Buy,
            price,
            qty,
            order_type,
            time_in_force,
            self.cur_ts,
        )?;

        if wait {
            return self.goto::<false>(
                UNTIL_END_OF_DATA,
                WaitOrderResponse::Specified { asset_no, order_id },
            );
        }
        Ok(ElapseResult::Ok)
    }

    #[inline]
    fn submit_sell_order(
        &mut self,
        asset_no: usize,
        order_id: OrderId,
        price: f64,
        qty: f64,
        time_in_force: TimeInForce,
        order_type: OrdType,
        wait: bool,
    ) -> Result<ElapseResult, Self::Error> {
        let local = self.local.get_mut(asset_no).unwrap();
        local.submit_order(
            order_id,
            Side::Sell,
            price,
            qty,
            order_type,
            time_in_force,
            self.cur_ts,
        )?;

        if wait {
            return self.goto::<false>(
                UNTIL_END_OF_DATA,
                WaitOrderResponse::Specified { asset_no, order_id },
            );
        }
        Ok(ElapseResult::Ok)
    }

    fn submit_order(
        &mut self,
        asset_no: usize,
        order: OrderRequest,
        wait: bool,
    ) -> Result<ElapseResult, Self::Error> {
        let local = self.local.get_mut(asset_no).unwrap();
        local.submit_order(
            order.order_id,
            order.side,
            order.price,
            order.qty,
            order.order_type,
            order.time_in_force,
            self.cur_ts,
        )?;

        if wait {
            return self.goto::<false>(
                UNTIL_END_OF_DATA,
                WaitOrderResponse::Specified {
                    asset_no,
                    order_id: order.order_id,
                },
            );
        }
        Ok(ElapseResult::Ok)
    }

    #[inline]
    fn modify(
        &mut self,
        asset_no: usize,
        order_id: OrderId,
        price: f64,
        qty: f64,
        wait: bool,
    ) -> Result<ElapseResult, Self::Error> {
        let local = self.local.get_mut(asset_no).unwrap();
        local.modify(order_id, price, qty, self.cur_ts)?;

        if wait {
            return self.goto::<false>(
                UNTIL_END_OF_DATA,
                WaitOrderResponse::Specified { asset_no, order_id },
            );
        }
        Ok(ElapseResult::Ok)
    }

    #[inline]
    fn cancel(
        &mut self,
        asset_no: usize,
        order_id: OrderId,
        wait: bool,
    ) -> Result<ElapseResult, Self::Error> {
        let local = self.local.get_mut(asset_no).unwrap();
        local.cancel(order_id, self.cur_ts)?;

        if wait {
            return self.goto::<false>(
                UNTIL_END_OF_DATA,
                WaitOrderResponse::Specified { asset_no, order_id },
            );
        }
        Ok(ElapseResult::Ok)
    }

    #[inline]
    fn clear_inactive_orders(&mut self, asset_no: Option<usize>) {
        match asset_no {
            Some(asset_no) => {
                self.local
                    .get_mut(asset_no)
                    .unwrap()
                    .clear_inactive_orders();
            }
            None => {
                for local in self.local.iter_mut() {
                    local.clear_inactive_orders();
                }
            }
        }
    }

    #[inline]
    fn wait_order_response(
        &mut self,
        asset_no: usize,
        order_id: OrderId,
        timeout: i64,
    ) -> Result<ElapseResult, BacktestError> {
        self.goto::<false>(
            self.cur_ts + timeout,
            WaitOrderResponse::Specified { asset_no, order_id },
        )
    }

    #[inline]
    fn wait_next_feed(
        &mut self,
        include_order_resp: bool,
        timeout: i64,
    ) -> Result<ElapseResult, Self::Error> {
        if self.cur_ts == i64::MAX {
            self.initialize_evs()?;
            match self.evs.next() {
                Some(ev) => {
                    self.cur_ts = ev.timestamp;
                }
                None => {
                    return Ok(ElapseResult::EndOfData);
                }
            }
        }
        if include_order_resp {
            self.goto::<true>(self.cur_ts + timeout, WaitOrderResponse::Any)
        } else {
            self.goto::<true>(self.cur_ts + timeout, WaitOrderResponse::None)
        }
    }

    #[inline]
    fn elapse(&mut self, duration: i64) -> Result<ElapseResult, Self::Error> {
        if self.cur_ts == i64::MAX {
            self.initialize_evs()?;
            match self.evs.next() {
                Some(ev) => {
                    self.cur_ts = ev.timestamp;
                }
                None => {
                    return Ok(ElapseResult::EndOfData);
                }
            }
        }
        self.goto::<false>(self.cur_ts + duration, WaitOrderResponse::None)
    }

    #[inline]
    fn elapse_bt(&mut self, duration: i64) -> Result<ElapseResult, Self::Error> {
        self.elapse(duration)
    }

    #[inline]
    fn close(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }

    #[inline]
    fn feed_latency(&self, asset_no: usize) -> Option<(i64, i64)> {
        self.local.get(asset_no).unwrap().feed_latency()
    }

    #[inline]
    fn order_latency(&self, asset_no: usize) -> Option<(i64, i64, i64)> {
        self.local.get(asset_no).unwrap().order_latency()
    }
}

#[cfg(test)]
mod test {
    use std::{cell::Cell, error::Error, io::Error as IoError, rc::Rc, sync::Arc};

    use crate::{
        backtest::{
            Backtest, DataSource,
            ExchangeKind::NoPartialFillExchange,
            L2AssetBuilder,
            assettype::LinearAsset,
            data::{Data, DataStream, Reader, StreamPrefetchLimiter},
            models::{
                CommonFees, ConstantLatency, PowerProbQueueFunc3, ProbQueueModel,
                TradingValueFeeModel,
            },
        },
        depth::HashMapMarketDepth,
        prelude::{Bot, Event},
        types::{
            EXCH_EVENT, LOCAL_ASK_DEPTH_EVENT, LOCAL_BID_DEPTH_EVENT, LOCAL_BUY_TRADE_EVENT,
            LOCAL_EVENT,
        },
    };

    fn event(ev: u64, ts: i64, px: f64, qty: f64) -> Event {
        Event {
            ev,
            exch_ts: ts,
            local_ts: ts,
            px,
            qty,
            order_id: 0,
            ival: 0,
            fval: 0.0,
        }
    }

    fn event_with_timestamps(ev: u64, exch_ts: i64, local_ts: i64) -> Event {
        Event {
            ev,
            exch_ts,
            local_ts,
            px: 0.0,
            qty: 0.0,
            order_id: 0,
            ival: 0,
            fval: 0.0,
        }
    }

    #[derive(Debug)]
    struct ChunkStream {
        chunks: Vec<Vec<Event>>,
        pos: usize,
    }

    impl ChunkStream {
        fn new(chunks: Vec<Vec<Event>>) -> Self {
            Self { chunks, pos: 0 }
        }
    }

    impl DataStream<Event> for ChunkStream {
        fn next_data(&mut self) -> Result<Option<Data<Event>>, IoError> {
            if self.pos >= self.chunks.len() {
                return Ok(None);
            }
            let data = Data::from_data(&self.chunks[self.pos]);
            self.pos += 1;
            Ok(Some(data))
        }
    }

    #[derive(Debug)]
    struct PrefetchCountingStream {
        chunks: Vec<Vec<Event>>,
        pos: usize,
        calls: Rc<Cell<usize>>,
        limiter: Option<Arc<StreamPrefetchLimiter>>,
    }

    impl PrefetchCountingStream {
        fn new(chunks: Vec<Vec<Event>>, calls: Rc<Cell<usize>>) -> Self {
            Self {
                chunks,
                pos: 0,
                calls,
                limiter: None,
            }
        }
    }

    impl DataStream<Event> for PrefetchCountingStream {
        fn next_data(&mut self) -> Result<Option<Data<Event>>, IoError> {
            if self.pos >= self.chunks.len() {
                return Ok(None);
            }
            let data = Data::from_data(&self.chunks[self.pos]);
            self.pos += 1;
            Ok(Some(data))
        }

        fn set_prefetch_limiter(&mut self, limiter: Option<Arc<StreamPrefetchLimiter>>) {
            self.limiter = limiter;
        }

        fn prefetch_next(&mut self) {
            if self
                .limiter
                .as_ref()
                .and_then(|limiter| limiter.try_acquire())
                .is_some()
            {
                self.calls.set(self.calls.get() + 1);
            }
        }
    }

    fn build_l2_backtest(
        data: Vec<Vec<Event>>,
    ) -> Result<Backtest<HashMapMarketDepth>, Box<dyn Error>> {
        let mut builder = Backtest::builder();
        for events in data {
            builder = builder.add_asset(
                L2AssetBuilder::default()
                    .data(vec![DataSource::Data(Data::from_data(&events))])
                    .latency_model(ConstantLatency::new(0, 0))
                    .asset_type(LinearAsset::new(1.0))
                    .fee_model(TradingValueFeeModel::new(CommonFees::new(0.0, 0.0)))
                    .queue_model(ProbQueueModel::new(PowerProbQueueFunc3::new(3.0)))
                    .exchange(NoPartialFillExchange)
                    .depth(|| HashMapMarketDepth::new(1.0, 1.0))
                    .build()?,
            );
        }
        Ok(builder.build()?)
    }

    fn build_stream_backtest<Stream>(
        stream: Stream,
        parallel_load: bool,
        stream_prefetch_threads: usize,
    ) -> Result<Backtest<HashMapMarketDepth>, Box<dyn Error>>
    where
        Stream: DataStream<Event> + 'static,
    {
        Ok(Backtest::builder()
            .stream_prefetch_threads(stream_prefetch_threads)
            .add_asset(
                L2AssetBuilder::default()
                    .data(vec![DataSource::stream(stream)])
                    .parallel_load(parallel_load)
                    .latency_model(ConstantLatency::new(0, 0))
                    .asset_type(LinearAsset::new(1.0))
                    .fee_model(TradingValueFeeModel::new(CommonFees::new(0.0, 0.0)))
                    .queue_model(ProbQueueModel::new(PowerProbQueueFunc3::new(3.0)))
                    .exchange(NoPartialFillExchange)
                    .depth(|| HashMapMarketDepth::new(1.0, 1.0))
                    .build()?,
            )
            .build()?)
    }

    #[test]
    fn builder_stream_chunks_wait_for_both_sides() -> Result<(), Box<dyn Error>> {
        let stream = ChunkStream::new(vec![
            vec![event_with_timestamps(LOCAL_EVENT | EXCH_EVENT, 100, 0)],
            vec![event_with_timestamps(LOCAL_EVENT | EXCH_EVENT, 101, 1)],
        ]);

        let mut backtester = Backtest::builder()
            .add_asset(
                L2AssetBuilder::default()
                    .data(vec![DataSource::stream(stream)])
                    .latency_model(ConstantLatency::new(0, 0))
                    .asset_type(LinearAsset::new(1.0))
                    .fee_model(TradingValueFeeModel::new(CommonFees::new(0.0, 0.0)))
                    .queue_model(ProbQueueModel::new(PowerProbQueueFunc3::new(3.0)))
                    .exchange(NoPartialFillExchange)
                    .depth(|| HashMapMarketDepth::new(1.0, 1.0))
                    .build()?,
            )
            .build()?;

        backtester.goto_end()?;
        Ok(())
    }

    #[test]
    fn stream_prefetch_requires_threads_and_parallel_load() -> Result<(), Box<dyn Error>> {
        let chunks = vec![
            vec![event_with_timestamps(LOCAL_EVENT | EXCH_EVENT, 100, 0)],
            vec![event_with_timestamps(LOCAL_EVENT | EXCH_EVENT, 101, 1)],
        ];

        let calls = Rc::new(Cell::new(0));
        let stream = PrefetchCountingStream::new(chunks.clone(), calls.clone());
        let mut backtester = build_stream_backtest(stream, true, 1)?;
        backtester.goto_end()?;
        assert!(calls.get() > 0);

        let calls = Rc::new(Cell::new(0));
        let stream = PrefetchCountingStream::new(chunks.clone(), calls.clone());
        let mut backtester = build_stream_backtest(stream, true, 0)?;
        backtester.goto_end()?;
        assert_eq!(calls.get(), 0);

        let calls = Rc::new(Cell::new(0));
        let stream = PrefetchCountingStream::new(chunks, calls.clone());
        let mut backtester = build_stream_backtest(stream, false, 1)?;
        backtester.goto_end()?;
        assert_eq!(calls.get(), 0);

        Ok(())
    }

    #[test]
    fn parallel_load_skips_stream_data_source() -> Result<(), Box<dyn Error>> {
        let first = [event_with_timestamps(LOCAL_EVENT, 0, 0)];
        let stream = ChunkStream::new(vec![vec![event_with_timestamps(LOCAL_EVENT, 1, 1)]]);
        let mut reader = Reader::builder()
            .parallel_load(true)
            .data(vec![
                DataSource::Data(Data::from_data(&first)),
                DataSource::stream(stream),
            ])
            .build()?;

        let data = reader.next_data()?;
        assert_eq!(data.len(), 1);
        reader.release(data);

        let data = reader.next_data()?;
        assert_eq!(data.len(), 1);
        assert_eq!(data[0].local_ts, 1);
        reader.release(data);

        Ok(())
    }

    #[test]
    fn skips_unseen_events() -> Result<(), Box<dyn Error>> {
        let data = Data::from_data(&[
            Event {
                ev: EXCH_EVENT | LOCAL_EVENT,
                exch_ts: 0,
                local_ts: 0,
                px: 0.0,
                qty: 0.0,
                order_id: 0,
                ival: 0,
                fval: 0.0,
            },
            Event {
                ev: LOCAL_EVENT | EXCH_EVENT,
                exch_ts: 1,
                local_ts: 1,
                px: 0.0,
                qty: 0.0,
                order_id: 0,
                ival: 0,
                fval: 0.0,
            },
            Event {
                ev: EXCH_EVENT,
                exch_ts: 3,
                local_ts: 4,
                px: 0.0,
                qty: 0.0,
                order_id: 0,
                ival: 0,
                fval: 0.0,
            },
            Event {
                ev: LOCAL_EVENT,
                exch_ts: 3,
                local_ts: 4,
                px: 0.0,
                qty: 0.0,
                order_id: 0,
                ival: 0,
                fval: 0.0,
            },
        ]);

        let mut backtester = Backtest::builder()
            .add_asset(
                L2AssetBuilder::default()
                    .data(vec![DataSource::Data(data)])
                    .latency_model(ConstantLatency::new(50, 50))
                    .asset_type(LinearAsset::new(1.0))
                    .fee_model(TradingValueFeeModel::new(CommonFees::new(0.0, 0.0)))
                    .queue_model(ProbQueueModel::new(PowerProbQueueFunc3::new(3.0)))
                    .exchange(NoPartialFillExchange)
                    .depth(|| HashMapMarketDepth::new(0.01, 1.0))
                    .build()?,
            )
            .build()?;

        // Process first events and advance a single timestep
        backtester.elapse_bt(1)?;
        assert_eq!(1, backtester.cur_ts);

        // Check that we correctly skip past events that aren't seen by a given processor
        backtester.elapse_bt(1)?;
        assert_eq!(2, backtester.cur_ts);
        assert_eq!(Some(3), backtester.local[0].row);
        assert_eq!(Some(2), backtester.exch[0].row);

        backtester.elapse_bt(1)?;
        assert_eq!(3, backtester.cur_ts);

        Ok(())
    }

    #[test]
    fn drain_market_feed_updates_returns_feed_assets_and_clears() -> Result<(), Box<dyn Error>> {
        let mut backtester = build_l2_backtest(vec![
            vec![event(LOCAL_BID_DEPTH_EVENT, 0, 100.0, 1.0)],
            vec![event(LOCAL_BID_DEPTH_EVENT, 5, 200.0, 1.0)],
        ])?;

        backtester.elapse(0)?;

        let mut updates = Vec::new();
        backtester.drain_market_feed_updates(&mut updates);

        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].asset_no, 0);
        assert_eq!(updates[0].local_ts, 0);
        assert_eq!(updates[0].best_bid, 100.0);

        updates.clear();
        backtester.drain_market_feed_updates(&mut updates);
        assert!(updates.is_empty());

        Ok(())
    }

    #[test]
    fn drain_market_feed_updates_coalesces_same_asset() -> Result<(), Box<dyn Error>> {
        let mut backtester = build_l2_backtest(vec![vec![
            event(LOCAL_BID_DEPTH_EVENT, 0, 100.0, 1.0),
            event(LOCAL_ASK_DEPTH_EVENT, 1, 101.0, 2.0),
        ]])?;

        backtester.elapse(1)?;

        let mut updates = Vec::new();
        backtester.drain_market_feed_updates(&mut updates);

        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].asset_no, 0);
        assert_eq!(updates[0].local_ts, 1);
        assert!(updates[0].bbo_changed);
        assert_eq!(updates[0].best_bid, 100.0);
        assert_eq!(updates[0].best_ask, 101.0);
        assert_eq!(updates[0].best_ask_qty, 2.0);

        Ok(())
    }

    #[test]
    fn drain_market_feed_updates_marks_trade_only_feed() -> Result<(), Box<dyn Error>> {
        let mut backtester = build_l2_backtest(vec![vec![
            event(LOCAL_BID_DEPTH_EVENT, 0, 100.0, 1.0),
            event(LOCAL_ASK_DEPTH_EVENT, 0, 101.0, 2.0),
            event(LOCAL_BUY_TRADE_EVENT, 1, 100.0, 3.0),
        ]])?;

        backtester.elapse(0)?;
        let mut updates = Vec::new();
        backtester.drain_market_feed_updates(&mut updates);
        updates.clear();

        backtester.elapse(1)?;
        backtester.drain_market_feed_updates(&mut updates);

        assert_eq!(updates.len(), 1);
        assert!(updates[0].trade_seen);
        assert!(!updates[0].bbo_changed);
        assert_eq!(updates[0].local_ts, 1);
        assert_eq!(updates[0].best_bid, 100.0);
        assert_eq!(updates[0].best_ask, 101.0);

        Ok(())
    }

    #[test]
    fn drain_market_feed_updates_records_non_top_depth() -> Result<(), Box<dyn Error>> {
        let mut backtester = build_l2_backtest(vec![vec![
            event(LOCAL_BID_DEPTH_EVENT, 0, 100.0, 1.0),
            event(LOCAL_ASK_DEPTH_EVENT, 0, 101.0, 2.0),
            event(LOCAL_BID_DEPTH_EVENT, 1, 99.0, 5.0),
        ]])?;

        backtester.elapse(0)?;
        let mut updates = Vec::new();
        backtester.drain_market_feed_updates(&mut updates);
        updates.clear();

        backtester.elapse(1)?;
        backtester.drain_market_feed_updates(&mut updates);

        assert_eq!(updates.len(), 1);
        assert!(!updates[0].trade_seen);
        assert!(!updates[0].bbo_changed);
        assert_eq!(updates[0].local_ts, 1);
        assert_eq!(updates[0].best_bid, 100.0);
        assert_eq!(updates[0].best_bid_qty, 1.0);

        Ok(())
    }

    #[test]
    fn drain_market_feed_updates_marks_bbo_change() -> Result<(), Box<dyn Error>> {
        let mut backtester = build_l2_backtest(vec![vec![
            event(LOCAL_BID_DEPTH_EVENT, 0, 100.0, 1.0),
            event(LOCAL_ASK_DEPTH_EVENT, 0, 101.0, 2.0),
            event(LOCAL_BID_DEPTH_EVENT, 1, 100.0, 3.0),
        ]])?;

        backtester.elapse(0)?;
        let mut updates = Vec::new();
        backtester.drain_market_feed_updates(&mut updates);
        updates.clear();

        backtester.elapse(1)?;
        backtester.drain_market_feed_updates(&mut updates);

        assert_eq!(updates.len(), 1);
        assert!(updates[0].bbo_changed);
        assert_eq!(updates[0].best_bid, 100.0);
        assert_eq!(updates[0].best_bid_qty, 3.0);

        Ok(())
    }
}
