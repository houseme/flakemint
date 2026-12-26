//! Nivo wire format, timing and ownership contracts.
#![cfg(not(loom))]

use flakemint::{Error, Nivo, Snowflake, SnowflakeId};
use proptest::prelude::*;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Barrier};

const EPOCH: i64 = 1_640_995_200_000;
const FINAL: i64 = EPOCH + (1 << 41) - 1;

#[test]
fn node_epoch_and_zero_limit() {
    assert!(Nivo::new(1024, 0).is_err());
    let mut idle = Nivo::with_clock(0, 0, || panic!("zero request read the clock")).unwrap();
    assert_eq!(idle.try_reserve_ids(0).unwrap().count(), 0);
    let mut early = Nivo::with_clock(0, 1, || i64::MIN).unwrap();
    assert!(matches!(
        early.try_next_id(),
        Err(Error::BeforeEpoch { .. })
    ));
    let mut late = Nivo::with_clock(0, 0, || FINAL + 1).unwrap();
    assert!(matches!(late.try_next_id(), Err(Error::OverTimeLimit)));
    let mut zero = Nivo::with_clock(0, 0, || EPOCH).unwrap();
    assert_eq!(zero.try_next_id().unwrap().unwrap(), 0u64);
}

#[test]
fn cloned_workers_never_copy_or_recycle_a_tail() {
    let mut a = Nivo::with_clock(0, 0, || EPOCH).unwrap();
    assert_eq!(a.try_next_id().unwrap().unwrap(), 0u64);
    assert_eq!(a.try_next_id().unwrap().unwrap(), 1u64); // owns [1, 3)
    let mut b = a.clone();
    assert_eq!(b.try_next_id().unwrap().unwrap(), 3u64);
    let tail = a.try_reserve_ids(usize::MAX).unwrap();
    assert_eq!(tail.collect::<Vec<_>>(), [2u64]);
    let mut abandoned = b.try_reserve_ids(5).unwrap();
    assert_eq!(abandoned.next().unwrap(), 4u64);
    assert_eq!(a.try_next_id().unwrap().unwrap(), 9u64);
    drop(a);
    assert_eq!(b.try_next_id().unwrap().unwrap(), 13u64);
}

#[test]
fn local_blocks_grow_to_64_and_reset_on_a_new_tick() {
    let now = AtomicI64::new(EPOCH);
    let mut a = Nivo::with_clock(0, 0, || now.load(Ordering::Relaxed)).unwrap();
    let mut b = a.clone();
    for seq in 0u64..64 {
        assert_eq!(a.try_next_id().unwrap().unwrap(), seq);
    }
    assert_eq!(b.try_next_id().unwrap().unwrap(), 127u64);
    assert!(
        a.try_reserve_ids(usize::MAX)
            .unwrap()
            .eq((64..127).map(SnowflakeId::new))
    );
    assert_eq!(a.try_next_id().unwrap().unwrap(), 128u64);
    assert_eq!(b.try_next_id().unwrap().unwrap(), 192u64);
    now.store(EPOCH + 1, Ordering::Relaxed);
    assert_eq!(a.try_next_id().unwrap().unwrap(), 1u64 << 22);
    assert_eq!(b.try_next_id().unwrap().unwrap(), (1u64 << 22) + 1);
}

#[test]
fn bounded_bursts_exhaust_and_resume_without_wrapping() {
    for lead in [0, 1, 3] {
        let now = AtomicI64::new(EPOCH);
        let mut worker = Nivo::with_clock(103, lead, || now.load(Ordering::Relaxed)).unwrap();
        let classic = Snowflake::default();
        for tick in 0..=u64::from(lead) {
            let ids = worker.try_reserve_ids(usize::MAX).unwrap();
            assert!(ids.eq((0..4096).map(|seq| classic.compose(tick, 3, 7, seq).unwrap())));
        }
        assert_eq!(worker.try_next_id().unwrap(), None);
        assert_eq!(worker.try_reserve_ids(1).unwrap().count(), 0);
        now.store(EPOCH + 1, Ordering::Relaxed);
        assert_eq!(
            worker.try_next_id().unwrap(),
            Some(classic.compose(u64::from(lead) + 1, 3, 7, 0).unwrap())
        );
    }
}

#[test]
fn rollback_checks_cached_and_shared_ranges_and_discards_expired_ids() {
    let now = AtomicI64::new(EPOCH + 10);
    let mut a = Nivo::with_clock(0, 2, || now.load(Ordering::Relaxed)).unwrap();
    let mut b = a.clone();
    let base = 10u64 << 22;
    for seq in 0..2 {
        assert_eq!(a.try_next_id().unwrap().unwrap(), base + seq);
    }
    now.store(EPOCH + 7, Ordering::Relaxed);
    for worker in [&mut a, &mut b] {
        assert!(matches!(
            worker.try_next_id(),
            Err(Error::ClockDriftExceeded {
                drift_ms: 3,
                max_ms: 2
            })
        ));
    }
    now.store(EPOCH + 8, Ordering::Relaxed);
    assert_eq!(a.try_next_id().unwrap().unwrap(), base + 2);
    assert_eq!(b.try_next_id().unwrap().unwrap(), base + 3);
    b.try_next_id().unwrap().unwrap();
    now.store(EPOCH + 12, Ordering::Relaxed);
    assert_eq!(b.try_next_id().unwrap().unwrap(), 12u64 << 22);
    // First refill in a new tick must claim only one sequence.
    assert_eq!(a.try_next_id().unwrap().unwrap(), (12u64 << 22) + 1);
}

#[test]
fn terminal_cursor_does_not_cancel_another_workers_tail() {
    let mut a = Nivo::with_clock(1023, 1, || FINAL).unwrap();
    let mut b = a.clone();
    a.try_next_id().unwrap().unwrap();
    a.try_next_id().unwrap().unwrap();
    let mut rest = b.try_reserve_ids(usize::MAX).unwrap();
    assert_eq!(rest.next_back().unwrap().int64(), i64::MAX);
    assert!(matches!(b.try_next_id(), Err(Error::OverTimeLimit)));
    assert_eq!(a.try_next_id().unwrap().unwrap().int64(), i64::MAX - 4093);
    assert!(matches!(a.try_next_id(), Err(Error::OverTimeLimit)));
}

proptest! {
    #[test]
    fn workers_stay_in_bounds_through_clock_jumps(
        lead in 0u16..=4,
        actions in prop::collection::vec((0usize..2, -1i64..=12, 0usize..=6), 1..80),
    ) {
        let now = AtomicI64::new(EPOCH);
        let a = Nivo::with_clock(103, lead, || now.load(Ordering::Relaxed)).unwrap();
        let mut workers = [a.clone(), a];
        let mut previous = [None; 2];
        let mut seen = std::collections::HashSet::new();
        for (index, tick, op) in actions {
            now.store(EPOCH + tick, Ordering::Relaxed);
            let worker = &mut workers[index];
            let result = match op {
                0 => worker.try_reserve_ids(usize::MAX).map(|ids| ids.take(3).collect::<Vec<_>>()),
                1 => worker.try_reserve_ids(7).map(|ids| ids.collect()),
                _ => worker.try_next_id().map(|id| id.into_iter().collect()),
            };
            match result {
                Err(Error::BeforeEpoch { .. }) => prop_assert!(tick < 0),
                Err(Error::ClockDriftExceeded { drift_ms, max_ms }) => {
                    prop_assert!(tick >= 0 && drift_ms > u64::from(lead));
                    prop_assert_eq!(max_ms, i64::from(lead));
                }
                Err(error) => return Err(TestCaseError::fail(error.to_string())),
                Ok(ids) => {
                    prop_assert!(tick >= 0);
                    for id in ids {
                        let encoded = id.int64() >> 22;
                        prop_assert!((tick..=tick + i64::from(lead)).contains(&encoded));
                        prop_assert_eq!((id.as_u64() >> 12) & 1023, 103);
                        prop_assert!(Some(id) > previous[index]);
                        prop_assert!(seen.insert(id));
                        previous[index] = Some(id);
                    }
                }
            }
        }
    }

    #[test]
    fn mixed_requests_match_default_layout(node in 0u16..1024, offset in 0i64..(1<<41), sizes in prop::collection::vec(0usize..130, 1..96)) {
        let mut worker = Nivo::with_clock(node, 0, || EPOCH + offset).unwrap();
        let classic = Snowflake::default();
        let mut sequence = 0;
        for size in sizes {
            let ids: Vec<_> = if size == 1 {
                worker.try_next_id().unwrap().into_iter().collect()
            } else {
                worker.try_reserve_ids(size).unwrap().collect()
            };
            prop_assert!(ids.len() <= size);
            prop_assert_eq!(ids.is_empty(), size == 0);
            for id in ids {
                let expected = classic.compose(offset as u64, u64::from(node >> 5), u64::from(node & 31), sequence).unwrap();
                prop_assert_eq!(id, expected);
                sequence += 1;
            }
            if sequence == 4096 { break; }
        }
    }
}

#[test]
fn advancing_before_a_worker_drains_forfeits_its_tail() {
    let now = AtomicI64::new(EPOCH);
    let mut worker = Nivo::with_clock(0, 0, || now.load(Ordering::Relaxed)).unwrap();
    let mut other = worker.clone();
    assert_eq!(worker.try_next_id().unwrap().unwrap(), 0u64);
    assert_eq!(worker.try_next_id().unwrap().unwrap(), 1u64); // 2 remains private
    assert_eq!(other.try_reserve_ids(4096).unwrap().count(), 4093);
    assert_eq!(other.try_next_id().unwrap(), None);
    now.store(EPOCH + 1, Ordering::Relaxed);
    assert_eq!(worker.try_next_id().unwrap().unwrap(), 1u64 << 22);
    assert_eq!(other.try_next_id().unwrap().unwrap(), (1u64 << 22) + 1);
}

// Only move the clock after every owner drains its private tail. The shared
// cursor reaching the last sequence alone does not mean every ID was delivered.
fn drain(ticks: usize) {
    let now = AtomicI64::new(EPOCH);
    let root = Nivo::with_clock(103, 0, || now.load(Ordering::Relaxed)).unwrap();
    let ready = Barrier::new(8);
    for tick in 0..ticks {
        now.store(EPOCH + tick as i64, Ordering::Relaxed);
        let mut ids = std::thread::scope(|scope| {
            let workers: Vec<_> = (0..8)
                .map(|i| {
                    let mut worker = root.clone();
                    let ready = &ready;
                    scope.spawn(move || {
                        let mut local = Vec::new();
                        ready.wait();
                        while let Some(id) = worker.try_next_id().unwrap() {
                            local.push(id);
                            if i % 2 == 0 {
                                local.extend(worker.try_reserve_ids(31).unwrap());
                            }
                            assert!(local.len() <= 4096);
                        }
                        assert!(local.windows(2).all(|w| w[0] < w[1]));
                        local
                    })
                })
                .collect();
            workers
                .into_iter()
                .flat_map(|w| w.join().unwrap())
                .collect::<Vec<SnowflakeId>>()
        });
        ids.sort_unstable();
        assert_eq!(ids.len(), 4096);
        for (seq, id) in ids.into_iter().enumerate() {
            assert_eq!(id, ((tick as u64) << 22) | (103 << 12) | seq as u64);
        }
    }
    println!("workers=8 ticks={ticks} verified={}", ticks * 4096);
}

#[test]
fn concurrent_mixed_reservations() {
    drain(8);
}

#[test]
#[ignore = "release stress across 1024 ticks"]
fn stress_nivo() {
    drain(1024);
}

// Every non-sign bit can be set in the last reserved ID.
#[test]
fn extreme_layouts_cover_the_last_signed_id() {
    for (time_bits, seq_bits, tick) in [(63, 0, i64::MAX), (0, 63, 0)] {
        let mut worker = Nivo::builder()
            .start_time(0)
            .clock_source(move || tick)
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .bit_len_time(time_bits)
            .bit_len_sequence(seq_bits)
            .bit_len_machine_id(0)
            .bit_len_data_center_id(0)
            .finalize()
            .unwrap();
        let bounds = worker.id_range_at(tick).unwrap();
        assert_eq!(bounds.end().int64(), i64::MAX);
        assert_eq!(worker.next_id().unwrap(), *bounds.start());
        if seq_bits == 63 {
            #[cfg(target_pointer_width = "64")]
            assert_eq!(
                worker
                    .try_reserve_ids(usize::MAX)
                    .unwrap()
                    .next_back()
                    .unwrap()
                    .int64(),
                i64::MAX
            );
            #[cfg(not(target_pointer_width = "64"))]
            continue;
        }
        assert!(matches!(worker.next_id(), Err(Error::OverTimeLimit)));
    }
}

#[test]
fn builder_checks_nodes_widths_and_drift_before_generation() {
    assert!(matches!(
        Nivo::builder().bit_len_time(255).finalize(),
        Err(Error::InvalidBitLength(..))
    ));
    assert!(matches!(
        Nivo::builder().max_clock_drift_ms(-1).finalize(),
        Err(Error::InvalidClockDrift(-1))
    ));
    assert!(matches!(
        Nivo::builder()
            .machine_id(&|| Ok(32))
            .data_center_id(&|| Ok(0))
            .finalize(),
        Err(Error::MachineIdFailed(_))
    ));
    assert!(matches!(
        Nivo::builder()
            .machine_id(&|| Ok(3))
            .data_center_id(&|| Ok(1))
            .check_machine_id(&|_| false)
            .finalize(),
        Err(Error::CheckMachineIdFailed)
    ));
    assert!(matches!(
        Nivo::builder()
            .machine_id(&|| Ok(3))
            .data_center_id(&|| Ok(1))
            .check_data_center_id(&|_| false)
            .finalize(),
        Err(Error::CheckDataCenterIdFailed)
    ));
    #[cfg(feature = "std")]
    assert!(matches!(
        Nivo::builder().start_time(1).clock_source(|| 0).finalize(),
        Err(Error::StartTimeAheadOfCurrentTime(1))
    ));
    #[cfg(not(feature = "ip-fallback"))]
    assert!(matches!(
        Nivo::builder().finalize(),
        Err(Error::MachineIdFailed(_))
    ));
    assert_eq!(Nivo::default().compose(0, 0, 0, 0).unwrap(), 0u64);
}

#[test]
fn exact_batches_consume_local_tail_then_span_ticks() {
    let now = Arc::new(AtomicI64::new(-9));
    let clock = now.clone();
    let mut worker = Nivo::builder()
        .start_time(-10)
        .clock_source(move || clock.load(Ordering::Relaxed))
        .bit_len_time(51)
        .bit_len_sequence(2)
        .machine_id(&|| Ok(31))
        .data_center_id(&|| Ok(17))
        .max_lead_ms(1)
        .finalize()
        .unwrap();
    let mut out = Vec::with_capacity(10);
    let ptr = out.as_ptr();
    out.push(worker.next_id().unwrap());
    out.push(worker.next_id().unwrap());
    worker.next_ids_into(0, &mut out).unwrap();
    worker.next_ids_into(6, &mut out).unwrap();
    assert_eq!(ptr, out.as_ptr());
    for (i, id) in out.into_iter().enumerate() {
        assert_eq!(
            id,
            worker
                .compose(1 + i as u64 / 4, 17, 31, i as u64 % 4)
                .unwrap()
        );
    }
    assert_eq!(worker.try_next_id().unwrap(), None);
    now.store(-8, Ordering::Relaxed);
    assert_eq!(
        worker.next_ids(1).unwrap(),
        [worker.compose(3, 17, 31, 0).unwrap()]
    );
}

#[test]
fn rollback_is_checked_even_on_a_private_hit() {
    use flakemint::ClockDriftStrategy;
    for policy in [
        ClockDriftStrategy::Wait,
        ClockDriftStrategy::LastTimestamp,
        ClockDriftStrategy::Error,
    ] {
        let now = Arc::new(AtomicI64::new(10));
        let read = now.clone();
        let mut worker = Nivo::builder()
            .start_time(0)
            .clock_source(move || read.load(Ordering::Relaxed))
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .clock_drift_strategy(policy)
            .max_clock_drift_ms(1)
            .finalize()
            .unwrap();
        worker.next_id().unwrap();
        worker.next_id().unwrap(); // sequence 2 is private
        now.store(9, Ordering::Relaxed);
        let result = worker.try_next_id();
        match policy {
            ClockDriftStrategy::Error => assert!(matches!(
                result,
                Err(Error::ClockDrift {
                    last_time: 10,
                    current_time: 9
                })
            )),
            ClockDriftStrategy::Wait => {
                assert_eq!(result.unwrap(), None);
                now.store(8, Ordering::Relaxed);
                assert!(matches!(
                    worker.try_next_id(),
                    Err(Error::ClockDriftExceeded {
                        drift_ms: 2,
                        max_ms: 1
                    })
                ));
            }
            ClockDriftStrategy::LastTimestamp => {
                assert_eq!(result.unwrap(), Some(worker.compose(10, 0, 0, 2).unwrap()));
                continue;
            }
        }
        now.store(10, Ordering::Relaxed);
        assert_eq!(
            worker.next_id().unwrap(),
            worker.compose(10, 0, 0, 2).unwrap()
        );
    }
}

#[test]
fn lost_cas_can_reuse_only_the_same_tick() {
    use std::sync::Mutex;
    // Reserve from a peer inside the callback, between the cursor load and CAS.
    for taken in [2, 4] {
        let peer = Arc::new(Mutex::new(None::<Nivo>));
        let pending = peer.clone();
        let now = AtomicI64::new(100);
        let mut worker = Nivo::builder()
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .bit_len_sequence(2)
            .bit_len_time(51)
            .start_time(0)
            .clock_source(move || {
                let sample = now.load(Ordering::Relaxed);
                let other = pending.lock().unwrap().take();
                if let Some(mut other) = other {
                    assert_eq!(other.try_reserve_ids(taken).unwrap().count(), taken);
                    now.store(101, Ordering::Relaxed);
                }
                sample
            })
            .finalize()
            .unwrap();
        *peer.lock().unwrap() = Some(worker.clone());
        let ids: Vec<_> = worker.try_reserve_ids(4).unwrap().collect();
        let (tick, start) = if taken == 2 { (100, 2) } else { (101, 0) };
        assert_eq!(ids.len() as u64, 4 - start);
        for (offset, id) in ids.into_iter().enumerate() {
            assert_eq!(
                id,
                worker.compose(tick, 0, 0, start + offset as u64).unwrap()
            );
        }
    }
}

// Compare the last reserved ID against an independent per-tick model. In
// particular, a full tick does not count as drift at the same wall time.
proptest! {
    #[test]
    fn batches_follow_the_clock_and_available_suffix(
        seq_bits in 0u8..=6,
        lead in 0u16..=4,
        steps in prop::collection::vec((0i64..=12, 0usize..=128), 1..80),
    ) {
        let clock = Arc::new(AtomicI64::new(-10));
        let read = clock.clone();
        let mut worker = Nivo::builder()
            .machine_id(&|| Ok(31)).data_center_id(&|| Ok(7))
            .start_time(-10).clock_source(move || read.load(Ordering::Relaxed))
            .bit_len_sequence(seq_bits).bit_len_time(53 - seq_bits)
            .max_lead_ms(lead).finalize().unwrap();
        let capacity = 1usize << seq_bits;
        let mut tick = 0;
        let mut used = 0;
        for (now, limit) in steps {
            clock.store(now - 10, Ordering::Relaxed);
            let got: Vec<_> = worker.try_reserve_ids(limit).unwrap().collect();
            if limit == 0 || tick > now + i64::from(lead) {
                prop_assert!(got.is_empty());
                continue;
            }
            if now > tick {
                tick = now;
                used = 0;
            } else if used == capacity {
                if tick == now + i64::from(lead) {
                    prop_assert!(got.is_empty());
                    continue;
                }
                tick += 1;
                used = 0;
            }
            prop_assert_eq!(got.len(), limit.min(capacity - used));
            for id in got {
                prop_assert_eq!(id, worker.compose(tick as u64, 7, 31, used as u64).unwrap());
                used += 1;
            }
        }
    }
}

#[test]
fn lead_never_wraps_at_the_signed_clock_limit() {
    let mut worker = Nivo::builder()
        .machine_id(&|| Ok(0))
        .data_center_id(&|| Ok(0))
        .bit_len_time(52)
        .bit_len_sequence(1)
        .start_time(i64::MAX - 1)
        .clock_source(|| i64::MAX - 1)
        .max_lead_ms(u16::MAX)
        .finalize()
        .unwrap();
    let ids = worker.next_ids(4).unwrap();
    assert_eq!(ids, [0u64, 1, 1 << 11, (1 << 11) + 1]);
    assert!(matches!(worker.try_next_id(), Err(Error::OverTimeLimit)));
}

#[test]
fn rollback_can_reuse_a_tick_but_never_overflow_its_sequence() {
    let now = Arc::new(AtomicI64::new(5));
    let read = now.clone();
    let mut worker = Nivo::builder()
        .machine_id(&|| Ok(1))
        .data_center_id(&|| Ok(1))
        .bit_len_time(52)
        .bit_len_sequence(1)
        .start_time(0)
        .clock_source(move || read.load(Ordering::Relaxed))
        .clock_drift_strategy(flakemint::ClockDriftStrategy::LastTimestamp)
        .max_lead_ms(1)
        .finalize()
        .unwrap();
    let first = worker.next_id().unwrap();
    now.store(i64::MIN, Ordering::Relaxed);
    assert_eq!(worker.try_next_id().unwrap().unwrap(), first.as_u64() + 1);
    assert_eq!(worker.try_next_id().unwrap(), None);
    now.store(5, Ordering::Relaxed);
    assert_eq!(
        worker.try_next_id().unwrap(),
        Some(worker.compose(6, 1, 1, 0).unwrap())
    );
}

// Force a private tail and change the clock between calls. A polling miss
// must not consume the tail and a subsequent refill must follow the peer.
#[test]
fn private_tail_survives_drift_and_precedes_a_competing_batch() {
    let now = Arc::new(AtomicI64::new(5));
    let clock = now.clone();
    let mut worker = Nivo::builder()
        .start_time(0)
        .clock_source(move || clock.load(Ordering::Relaxed))
        .data_center_id(&|| Ok(0))
        .machine_id(&|| Ok(0))
        .bit_len_sequence(4)
        .bit_len_time(49)
        .finalize()
        .unwrap();
    let mut peer = worker.clone();
    let base = 5u64 << 14;
    for i in 0..4 {
        assert_eq!(worker.next_id().unwrap(), base + i);
    }
    // The fourth call reserved [3, 7), leaving [4, 7) in the worker.
    assert_eq!(peer.next_ids(2).unwrap(), [base + 7, base + 8]);
    now.store(4, Ordering::Relaxed);
    assert_eq!(worker.try_reserve_ids(100).unwrap().count(), 0);
    now.store(5, Ordering::Relaxed);
    let mut out = vec![SnowflakeId::new(42)];
    worker.next_ids_into(5, &mut out).unwrap();
    assert_eq!(out, [42, base + 4, base + 5, base + 6, base + 9, base + 10]);
}

#[cfg(feature = "std")]
#[test]
fn expired_tail_cannot_leak_into_a_timed_out_batch() {
    let now = Arc::new(AtomicI64::new(0));
    let clock = now.clone();
    let mut worker = Nivo::builder()
        .start_time(0)
        .clock_source(move || clock.load(Ordering::Relaxed))
        .data_center_id(&|| Ok(0))
        .machine_id(&|| Ok(0))
        .bit_len_sequence(2)
        .bit_len_time(51)
        .wait_timeout(std::time::Duration::ZERO)
        .finalize()
        .unwrap();
    worker.next_id().unwrap();
    worker.next_id().unwrap(); // sequence 2 is private
    now.store(1, Ordering::Relaxed);
    let mut out = Vec::with_capacity(5);
    assert!(matches!(
        worker.next_ids_into(5, &mut out),
        Err(Error::WaitTimeout)
    ));
    assert_eq!(out, [4096u64, 4097, 4098, 4099]);
    assert_eq!(worker.try_next_id().unwrap(), None);
}

// The local tail still contains sequence 2 when time advances. A lone
// owner can reuse its sample; a peer moving the cursor forces a fresh one.
#[test]
fn expired_tail_reuses_only_an_uncontested_clock_sample() {
    use std::sync::atomic::AtomicUsize;
    for compete in [false, true] {
        let reads = AtomicUsize::new(0);
        let now = AtomicI64::new(EPOCH);
        let mut worker = Nivo::with_clock(103, 0, || {
            reads.fetch_add(1, Ordering::Relaxed);
            now.load(Ordering::Relaxed)
        })
        .unwrap();
        let mut peer = worker.clone();
        worker.next_id().unwrap();
        worker.next_id().unwrap();
        if compete {
            peer.next_id().unwrap();
        }
        now.store(EPOCH + 1, Ordering::Relaxed);
        reads.store(0, Ordering::Relaxed);
        let id = worker.next_id().unwrap();
        assert_eq!(id, worker.compose(1, 3, 7, 0).unwrap());
        // A weak CAS can fail spuriously and require another clock sample.
        if cfg!(feature = "use-strong-cas") {
            assert_eq!(reads.load(Ordering::Relaxed), if compete { 2 } else { 1 });
        }
    }
}

#[test]
fn expired_tail_at_a_full_tick_preserves_the_first_new_sequence() {
    let clock = Arc::new(AtomicI64::new(i64::MAX - 1));
    let read = clock.clone();
    let mut worker = Nivo::builder()
        .start_time(i64::MAX - 1)
        .clock_source(move || read.load(Ordering::Relaxed))
        .bit_len_time(51)
        .bit_len_sequence(2)
        .machine_id(&|| Ok(31))
        .data_center_id(&|| Ok(31))
        .finalize()
        .unwrap();
    worker.next_id().unwrap();
    worker.clone().next_id().unwrap();
    worker.next_id().unwrap(); // sequence 3 is private, the shared tick is full
    clock.store(i64::MAX, Ordering::Relaxed);
    let ids = worker.next_ids(4).unwrap();
    assert!(
        ids.into_iter()
            .eq((0..4).map(|seq| worker.compose(1, 31, 31, seq).unwrap()))
    );
    assert!(matches!(worker.next_id(), Err(Error::OverTimeLimit)));
}

#[test]
fn lost_expiry_cas_rechecks_drift_even_within_the_target_tick() {
    let now = AtomicI64::new(EPOCH);
    let rollback = std::sync::atomic::AtomicBool::new(false);
    let mut worker = Nivo::with_clock(103, 0, || {
        if rollback.swap(false, Ordering::Relaxed) {
            EPOCH + 1
        } else {
            now.load(Ordering::Relaxed)
        }
    })
    .unwrap();
    let mut peer = worker.clone();
    worker.next_id().unwrap();
    worker.next_id().unwrap(); // sequence 2 is still private
    now.store(EPOCH + 1, Ordering::Relaxed);
    assert_eq!(peer.next_id().unwrap(), peer.compose(1, 3, 7, 0).unwrap());

    // The expired tail predicts the same tick that the peer has already entered.
    // The second sample has rolled back, so the peer's suffix must stay free.
    now.store(EPOCH, Ordering::Relaxed);
    rollback.store(true, Ordering::Relaxed);
    assert!(matches!(
        worker.try_reserve_ids(3),
        Err(Error::ClockDriftExceeded {
            drift_ms: 1,
            max_ms: 0
        })
    ));
    now.store(EPOCH + 1, Ordering::Relaxed);
    assert_eq!(
        worker.next_id().unwrap(),
        worker.compose(1, 3, 7, 1).unwrap()
    );
}

#[test]
fn borrowed_clock_replaces_boxed_source_and_keeps_builder_policy() {
    let now = AtomicI64::new(10);
    let mut a = Nivo::builder()
        .start_time(10)
        .clock_source(|| panic!("superseded clock was called"))
        .data_center_id(&|| Ok(3))
        .machine_id(&|| Ok(7))
        .bit_len_time(51)
        .bit_len_sequence(2)
        .max_lead_ms(1)
        .clock_drift_strategy(flakemint::ClockDriftStrategy::LastTimestamp)
        .finalize_with_clock(|| now.load(Ordering::Relaxed))
        .unwrap();
    let mut b = a.clone();
    let ids = a.next_ids(5).unwrap();
    assert_eq!(ids[4], b.compose(1, 3, 7, 0).unwrap());
    now.store(9, Ordering::Relaxed);
    // Builder policy permits the remaining sequences even before the epoch.
    let mut rest = b.try_reserve_ids(usize::MAX).unwrap();
    assert_eq!(rest.next(), Some(a.compose(1, 3, 7, 1).unwrap()));
    assert_eq!(rest.next_back(), Some(a.compose(1, 3, 7, 3).unwrap()));
    assert_eq!(a.try_next_id().unwrap(), None);
    now.store(15, Ordering::Relaxed);
    assert_eq!(a.next_id().unwrap(), b.compose(5, 3, 7, 0).unwrap());
    assert_eq!(b.next_id().unwrap(), a.compose(5, 3, 7, 1).unwrap());
}

#[cfg(feature = "std")]
#[test]
fn typed_clock_validates_epoch_and_bounds_waits() {
    let builder = || {
        Nivo::builder()
            .start_time(10)
            .data_center_id(&|| Ok(0))
            .machine_id(&|| Ok(0))
            .wait_timeout(std::time::Duration::ZERO)
    };
    assert!(matches!(
        builder().clock_source(|| 20).finalize_with_clock(|| 9),
        Err(Error::StartTimeAheadOfCurrentTime(10))
    ));
    let mut worker = builder().finalize_with_clock(|| 10).unwrap();
    assert_eq!(worker.try_reserve_ids(usize::MAX).unwrap().count(), 4096);
    assert!(matches!(worker.next_id(), Err(Error::WaitTimeout)));
}
