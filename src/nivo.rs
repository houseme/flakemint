// Copyright 2026 houseme
// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::snowflake::{Config, WaitBudget, append_ids};
use crate::sync::{Arc, AtomicU64, Ordering, cas};
use crate::{Builder, DecomposedSnowflake, Error, SnowflakeId};
use alloc::vec::Vec;
use core::ops::{Range, RangeInclusive};

const MAX_BLOCK: u8 = 64;

struct Shared<C> {
    // Last reserved wire ID. The sign bit is clear in every valid ID.
    cursor: AtomicU64,
    config: Config,
    clock: Option<C>,
    max_lead_ms: u16,
    reject_before_epoch: bool,
}

/// Adaptive worker. Create one root per exclusive node and clone once per worker.
///
/// Successful calls on a handle reserve increasing IDs. Clones share a cursor,
/// never an outstanding block. Different workers can return IDs out of order.
/// Advancing time or dropping workers can leave gaps. Use [`crate::Snowflake`]
/// when a single ordered reservation stream is required.
///
/// A positive lead trades timestamp accuracy for bounded burst capacity.
/// Restart only on a fresh node or past the highest previously reserved time.
pub struct Nivo<C = fn() -> i64> {
    shared: Arc<Shared<C>>,
    local: Range<u64>,
    last_wall: i64,
    block: u8,
}

impl Nivo {
    /// Use the default layout with a combined 10-bit node and bounded lead.
    /// The epoch is 2022-01-01 UTC. Pass zero to forbid future timestamps.
    ///
    /// # Errors
    ///
    /// Returns [`Error::MachineIdFailed`] if the combined node exceeds 1023.
    pub fn new(node_id: u16, max_lead_ms: u16) -> Result<Self, Error> {
        Self::with_clock(node_id, max_lead_ms, crate::time::current_millis)
    }

    /// Configure the layout, node providers, clock and wait policy.
    /// The defaults match [`crate::Snowflake::builder`], including
    /// [`crate::ClockDriftStrategy::Wait`] and no logical lead.
    #[must_use]
    pub fn builder<'a>() -> Builder<'a, true> {
        Builder::base()
    }
}

impl Default for Nivo {
    fn default() -> Self {
        Self::builder()
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .finalize()
            .expect("default layout accepts node zero")
    }
}

impl<C> Clone for Nivo<C> {
    fn clone(&self) -> Self {
        Self::worker(self.shared.clone())
    }
}

impl<C> Nivo<C> {
    fn worker(shared: Arc<Shared<C>>) -> Self {
        Self {
            shared,
            local: 0..0,
            last_wall: i64::MIN,
            block: 0,
        }
    }

    pub(crate) fn from_config(
        config: Config,
        max_lead_ms: u16,
        clock: Option<C>,
        reject_before_epoch: bool,
    ) -> Self {
        Self::worker(Arc::new(Shared {
            cursor: AtomicU64::new(u64::MAX),
            config,
            clock,
            max_lead_ms,
            reject_before_epoch,
        }))
    }

    /// Inclusive query keys across all nodes sharing this epoch and layout.
    /// This does not reserve IDs or read the clock.
    ///
    /// # Errors
    ///
    /// Returns [`Error::BeforeEpoch`] or [`Error::OverTimeLimit`] outside the time field.
    pub fn id_range_at(&self, timestamp: i64) -> Result<RangeInclusive<SnowflakeId>, Error> {
        self.shared.config.id_range_at(timestamp)
    }

    /// Split an ID using this worker's configured bit widths.
    #[must_use]
    pub fn decompose(&self, id: SnowflakeId) -> DecomposedSnowflake {
        self.shared.config.layout.decompose(id)
    }

    /// Compose an ID from elapsed milliseconds, node fields and sequence.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ParseIdFailed`] when any value exceeds its field.
    #[inline]
    pub fn compose(
        &self,
        time: u64,
        data_center_id: u64,
        machine_id: u64,
        sequence: u64,
    ) -> Result<SnowflakeId, Error> {
        self.shared
            .config
            .compose(time, data_center_id, machine_id, sequence)
    }
}

impl<C: Fn() -> i64 + Send + Sync> Nivo<C> {
    /// Create a worker with a combined node and a clock returning Unix milliseconds.
    /// Like [`Nivo::new`], rollback beyond the lead budget is an error.
    /// For configurable rollback and waiting behavior use [`Nivo::builder`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::MachineIdFailed`] for node IDs outside 0..=1023.
    pub fn with_clock(node_id: u16, max_lead_ms: u16, clock: C) -> Result<Self, Error> {
        if node_id > 1023 {
            return Err(Error::MachineIdFailed(
                "Nivo node ID must fit in 10 bits".into(),
            ));
        }
        let config = Nivo::builder()
            .machine_id(&|| Ok(node_id & 31))
            .data_center_id(&|| Ok(node_id >> 5))
            .max_clock_drift_ms(i64::from(max_lead_ms))
            .config(&clock)?;
        Ok(Self::from_config(config, max_lead_ms, Some(clock), true))
    }

    /// Issue an ID, waiting on temporary exhaustion or recoverable drift.
    /// Without a timeout a stalled clock can block indefinitely.
    ///
    /// # Errors
    ///
    /// Same clock and range errors as [`Self::try_next_id`], plus
    /// `Error::WaitTimeout` if the configured wait budget expires.
    #[inline]
    pub fn next_id(&mut self) -> Result<SnowflakeId, Error> {
        Ok(SnowflakeId::new(
            self.take(None, Some(&mut WaitBudget::default()))?.start,
        ))
    }

    /// Poll for one ID. Returns `None` when the clock would need to advance.
    /// Other workers can still hold private tails.
    ///
    /// # Errors
    ///
    /// Returns [`Error::BeforeEpoch`], [`Error::OverTimeLimit`],
    /// [`Error::ClockDrift`] or [`Error::ClockDriftExceeded`] according to policy.
    #[inline]
    pub fn try_next_id(&mut self) -> Result<Option<SnowflakeId>, Error> {
        Ok(self.take(None, None)?.next().map(SnowflakeId::new))
    }

    /// Reserve up to `limit` consecutive IDs in one encoded millisecond without waiting.
    /// A local tail is returned first. Dropping the iterator forfeits unused IDs.
    /// Zero never reads the clock. An empty nonzero request means retry later.
    ///
    /// # Errors
    ///
    /// Same as [`Self::try_next_id`].
    pub fn try_reserve_ids(
        &mut self,
        limit: usize,
    ) -> Result<impl DoubleEndedIterator<Item = SnowflakeId> + use<C>, Error> {
        let ids = if limit == 0 {
            0..0
        } else {
            self.take(Some(limit), None)?
        };
        Ok(ids.map(SnowflakeId::new))
    }

    /// Generate exactly `count` increasing IDs, spanning ticks when necessary.
    ///
    /// # Errors
    ///
    /// Same errors as [`Self::next_id`]. A failed batch discards the generated prefix.
    pub fn next_ids(&mut self, count: usize) -> Result<Vec<SnowflakeId>, Error> {
        let mut ids = Vec::with_capacity(count);
        self.next_ids_into(count, &mut ids)?;
        Ok(ids)
    }

    /// Append exactly `count` IDs. A single wait budget covers the entire call.
    /// Reserve capacity with `Vec::try_reserve` first for fallible allocation.
    ///
    /// # Errors
    ///
    /// Same errors as [`Self::next_id`]. Already appended IDs remain valid.
    pub fn next_ids_into(
        &mut self,
        count: usize,
        output: &mut Vec<SnowflakeId>,
    ) -> Result<(), Error> {
        append_ids(count, output, |remaining, wait| {
            self.take(Some(remaining), Some(wait))
        })
    }

    // None selects adaptive single-ID allocation. Explicit batches never prefetch.
    #[inline(always)]
    fn take(
        &mut self,
        batch: Option<usize>,
        mut wait: Option<&mut WaitBudget>,
    ) -> Result<Range<u64>, Error> {
        let shared = &self.shared;
        let cfg = &shared.config;
        let shift = cfg.layout.time_shift;
        let mask = cfg.layout.sequence_mask;
        let lead = i64::from(shared.max_lead_ms);
        let mut observed_drift = false;
        let mut observed_full = false;
        if let Some(budget) = &wait {
            budget.check_timeout(cfg)?;
        }

        let read_clock = || {
            shared
                .clock
                .as_ref()
                .map_or_else(|| cfg.timestamp(), |clock| clock())
        };
        let first_at = |timestamp: i64| {
            let elapsed = timestamp.abs_diff(cfg.start_time);
            if elapsed > cfg.last_id >> shift {
                return Err(Error::OverTimeLimit);
            }
            Ok((elapsed << shift) | cfg.node_bits)
        };
        let ids = 'read_clock: loop {
            let local = !self.local.is_empty();
            let (mut cursor, timestamp, mut id) = if local {
                // A valid private tail survives exhaustion of the shared cursor.
                let timestamp = read_clock();
                let tick = self.local.start >> shift;
                let cached = timestamp == self.last_wall
                    && !cfg!(any(feature = "metrics", feature = "tracing"));
                if cached || timestamp <= cfg.start_time + tick as i64 {
                    if !cached
                        && !shared.can_use_tick(timestamp, tick, true, &mut observed_drift)?
                    {
                        let Some(budget) = &mut wait else {
                            return Ok(0..0);
                        };
                        budget.pause(cfg)?;
                        continue;
                    }
                    if let Some(budget) = &wait {
                        budget.check_timeout(cfg)?;
                    }
                    let first = self.local.start;
                    self.local.start += (batch.unwrap_or(1) as u64).min(self.local.end - first);
                    return Ok(self.deliver(first..self.local.start));
                }
                // CAS validates the expired block's end without a second load.
                (self.local.end - 1, timestamp, first_at(timestamp)?)
            } else {
                // The cursor publishes no other mutable data. CAS commits the range.
                let cursor = shared.cursor.load(Ordering::Relaxed);
                if cursor == cfg.last_id {
                    #[cfg(feature = "metrics")]
                    metrics::counter!("nivo_sequence_exhaustion_total").increment(1);
                    return Err(Error::OverTimeLimit);
                }
                let timestamp = read_clock();
                let initialized = cursor != u64::MAX;
                let tick = if initialized { cursor >> shift } else { 0 };
                let scheduled = cfg.start_time + tick as i64;
                let reuse = if timestamp < scheduled {
                    shared.can_use_tick(timestamp, tick, initialized, &mut observed_drift)?
                } else {
                    initialized && timestamp == scheduled
                };
                let id = if reuse && cursor & mask != mask {
                    cursor + 1
                } else if timestamp > scheduled || (!initialized && timestamp == scheduled) {
                    first_at(timestamp)?
                } else if timestamp >= cfg.start_time && scheduled < timestamp.saturating_add(lead)
                {
                    // A full tick may borrow the next one within the lead budget.
                    ((tick + 1) << shift) | cfg.node_bits
                } else {
                    if reuse && !observed_full {
                        #[cfg(feature = "metrics")]
                        metrics::counter!("nivo_sequence_exhaustion_total").increment(1);
                        #[cfg(feature = "tracing")]
                        tracing::debug!("nivo sequence exhausted");
                        observed_full = true;
                    }
                    let Some(budget) = &mut wait else {
                        return Ok(0..0);
                    };
                    budget.pause(cfg)?;
                    continue;
                };
                (cursor, timestamp, id)
            };
            if let Some(budget) = &wait {
                budget.check_timeout(cfg)?;
            }
            let block = if local {
                self.local.start = self.local.end;
                1
            } else if timestamp == self.last_wall {
                (self.block * 2).clamp(1, MAX_BLOCK)
            } else {
                1
            };
            let requested = batch.unwrap_or(block as usize) as u64;
            let end = id | mask;
            let last = loop {
                let last = id.saturating_add(requested - 1).min(end);
                let Err(actual) = cas(&shared.cursor, cursor, last) else {
                    break last;
                };
                if let Some(budget) = &wait {
                    budget.check_timeout(cfg)?;
                }
                // A failed prediction on expiry requires a new sample, even
                // if the peer is now in the same millisecond.
                if local || actual | mask != end || actual == end {
                    continue 'read_clock;
                }
                cursor = actual;
                id = actual + 1;
            };
            if batch.is_some() {
                break id..last + 1;
            }
            self.last_wall = timestamp;
            self.block = block;
            self.local = id + 1..last + 1;
            break id..id + 1;
        };
        Ok(self.deliver(ids))
    }

    #[inline]
    fn deliver(&self, ids: Range<u64>) -> Range<u64> {
        #[cfg(feature = "metrics")]
        {
            metrics::counter!("nivo_ids_generated_total").increment(ids.end - ids.start);
            let mask = self.shared.config.layout.sequence_mask;
            let ratio = if mask == 0 {
                1.0
            } else {
                ((ids.end - 1) & mask) as f64 / mask as f64
            };
            metrics::gauge!("nivo_sequence_utilization").set(ratio);
        }
        #[cfg(feature = "tracing")]
        tracing::trace!(
            time = ids.start >> self.shared.config.layout.time_shift,
            count = ids.end - ids.start,
            "nivo ids generated"
        );
        ids
    }
}

impl<C> Shared<C> {
    #[inline]
    fn can_use_tick(
        &self,
        timestamp: i64,
        last: u64,
        initialized: bool,
        observed: &mut bool,
    ) -> Result<bool, Error> {
        let cfg = &self.config;
        if timestamp >= cfg.start_time
            && cfg.start_time + last as i64 <= timestamp.saturating_add(self.max_lead_ms.into())
        {
            return Ok(true);
        }
        if timestamp < cfg.start_time && self.reject_before_epoch {
            return Err(Error::BeforeEpoch {
                timestamp,
                start_time: cfg.start_time,
            });
        }
        if !*observed {
            #[cfg(feature = "metrics")]
            metrics::counter!("nivo_clock_drift_events_total").increment(1);
            #[cfg(feature = "tracing")]
            tracing::warn!(last, timestamp, strategy = ?cfg.clock_drift_strategy, "nivo clock drift detected");
            *observed = true;
        }
        cfg.reuse_after_drift(timestamp, last, initialized)
    }
}
