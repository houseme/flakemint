#![allow(missing_docs)]
#![cfg(loom)]

use flakemint::{Error, Snowflake, SnowflakeId};
use loom::sync::Arc;
use loom::sync::atomic::{AtomicUsize, Ordering};

fn generator(clock: impl Fn() -> i64 + Send + Sync + 'static) -> Snowflake {
    Snowflake::builder()
        .start_time(0)
        .clock_source(clock)
        .machine_id(&|| Ok(1))
        .data_center_id(&|| Ok(1))
        .bit_len_time(59)
        .bit_len_sequence(2)
        .bit_len_machine_id(1)
        .bit_len_data_center_id(1)
        .finalize()
        .unwrap()
}

fn assert_unique(mut ids: Vec<SnowflakeId>, expected: usize) {
    assert_eq!(ids.len(), expected);
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), expected, "overlapping sequence reservations");
}

#[test]
fn concurrent_single_ids_share_atomic_state() {
    loom::model(|| {
        let sf = generator(|| 1);
        let cloned = sf.clone();
        let first = loom::thread::spawn(move || cloned.next_id().unwrap());
        let second = loom::thread::spawn(move || sf.next_id().unwrap());
        assert_unique(vec![first.join().unwrap(), second.join().unwrap()], 2);
    });
}

#[test]
fn two_singles_racing_for_the_final_sequence_have_one_winner() {
    loom::model(|| {
        let sf = Snowflake::builder()
            .start_time(i64::MAX)
            .clock_source(|| i64::MAX)
            .machine_id(&|| Ok(1))
            .data_center_id(&|| Ok(2))
            .bit_len_time(52)
            .bit_len_sequence(1)
            .finalize()
            .unwrap();
        let first = sf.next_id().unwrap();
        let clone = sf.clone();
        let other = loom::thread::spawn(move || clone.next_id());
        let result = sf.next_id();
        let last = match (result, other.join().unwrap()) {
            (Ok(id), Err(Error::OverTimeLimit)) | (Err(Error::OverTimeLimit), Ok(id)) => id,
            outcomes => panic!("expected one final reservation, got {outcomes:?}"),
        };
        assert_eq!(last.as_u64(), first.as_u64() + 1);
        assert!(matches!(sf.next_id(), Err(Error::OverTimeLimit)));
    });
}

#[test]
fn concurrent_batches_reserve_disjoint_ranges() {
    loom::model(|| {
        let sf = generator(|| 1);
        let cloned = sf.clone();
        let first = loom::thread::spawn(move || cloned.next_ids(2).unwrap());
        let second = loom::thread::spawn(move || sf.next_ids(2).unwrap());
        let mut ids = first.join().unwrap();
        ids.extend(second.join().unwrap());
        assert_unique(ids, 4);
    });
}

#[test]
fn mixed_single_and_batch_fill_sequence_capacity() {
    loom::model(|| {
        let sf = generator(|| 1);
        let cloned = sf.clone();
        let first = loom::thread::spawn(move || cloned.next_id().unwrap());
        let second = loom::thread::spawn(move || sf.next_ids(3).unwrap());
        let mut ids = second.join().unwrap();
        ids.push(first.join().unwrap());
        assert_unique(ids, 4);
    });
}

#[test]
fn competing_batches_preserve_the_last_partial_range() {
    loom::model(|| {
        let sf = Snowflake::builder()
            .start_time(i64::MAX)
            .clock_source(|| i64::MAX)
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .bit_len_time(51)
            .bit_len_sequence(2)
            .finalize()
            .unwrap();
        assert_eq!(sf.next_id().unwrap().as_u64(), 0);
        let reserve = |generator: Snowflake| {
            let mut ids = Vec::new();
            match generator.next_ids_into(2, &mut ids) {
                Ok(()) => assert_eq!(ids.len(), 2),
                Err(Error::OverTimeLimit) => assert_eq!(ids.len(), 1),
                Err(e) => panic!("unexpected reservation error: {e}"),
            }
            ids
        };
        let cloned = sf.clone();
        let first = loom::thread::spawn(move || reserve(cloned));
        let mut ids = reserve(sf);
        ids.extend(first.join().unwrap());
        ids.sort_unstable();
        assert_eq!(ids, [1u64, 2, 3]);
    });
}

#[test]
fn batches_cross_clock_boundaries_without_reusing_sequences() {
    loom::model(|| {
        // Advancing by reads keeps every schedule finite without a wall clock.
        // Instrument the clock too, so stale reads and competing reservations
        // are interleaved by Loom together with the generator's actual state.
        let reads = Arc::new(AtomicUsize::new(0));
        let sf = generator(move || 1 + (reads.fetch_add(1, Ordering::Relaxed) / 4) as i64);
        let cloned = sf.clone();
        let first = loom::thread::spawn(move || cloned.next_ids(3).unwrap());
        let second = loom::thread::spawn(move || sf.next_ids(3).unwrap());
        let mut ids = first.join().unwrap();
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        let second_ids = second.join().unwrap();
        assert!(second_ids.windows(2).all(|pair| pair[0] < pair[1]));
        ids.extend(second_ids);
        assert_unique(ids, 6);
    });
}

#[test]
fn concurrent_polls_race_for_the_last_sequence() {
    loom::model(|| {
        let sf = generator(|| 1);
        let mut ids = sf.next_ids(3).unwrap();
        let other = sf.clone();
        let poll = loom::thread::spawn(move || other.try_next_id().unwrap());
        ids.extend(sf.try_next_id().unwrap());
        ids.extend(poll.join().unwrap());
        assert_unique(ids, 4);
        assert_eq!(sf.try_next_id().unwrap(), None);
    });
}

#[test]
fn polling_batches_split_a_tick_without_overlap() {
    loom::model(|| {
        let sf = generator(|| 1);
        let other = sf.clone();
        let worker = loom::thread::spawn(move || other.try_reserve_ids(3).unwrap());
        let local = sf.try_reserve_ids(3).unwrap();
        let mut ids: Vec<_> = local.chain(worker.join().unwrap()).collect();
        ids.sort_unstable();
        assert!(
            ids.into_iter()
                .eq((0..4).map(|seq| sf.compose(1, 1, 1, seq).unwrap()))
        );
        assert_eq!(sf.try_next_id().unwrap(), None);
    });
}

#[test]
fn nivo_racing_for_the_last_sequence_has_one_winner() {
    loom::model(|| {
        let mut a = flakemint::Nivo::with_clock(0, 0, || 1_640_995_200_000).unwrap();
        assert_eq!(a.try_reserve_ids(4095).unwrap().count(), 4095);
        let mut b = a.clone();
        let worker = loom::thread::spawn(move || b.try_next_id().unwrap());
        let mut ids: Vec<_> = a.try_reserve_ids(4).unwrap().collect();
        ids.extend(worker.join().unwrap());
        assert_eq!(ids, [4095u64]);
    });
}

#[test]
fn nivo_clones_do_not_share_unconsumed_sequences() {
    loom::model(|| {
        let mut a = flakemint::Nivo::with_clock(0, 0, || 1_640_995_200_000).unwrap();
        assert_eq!(a.try_next_id().unwrap().unwrap(), 0u64);
        assert_eq!(a.try_next_id().unwrap().unwrap(), 1u64);
        let mut b = a.clone();
        let worker = loom::thread::spawn(move || b.try_reserve_ids(3).unwrap().collect::<Vec<_>>());
        let mut ids = vec![
            a.try_next_id().unwrap().unwrap(),
            a.try_next_id().unwrap().unwrap(),
        ];
        ids.extend(worker.join().unwrap());
        assert_eq!(ids[0], 2u64);
        assert_unique(ids, 5);
    });
}

#[test]
fn nivo_exact_batches_share_the_last_two_ticks() {
    loom::model(|| {
        let mut a = flakemint::Nivo::builder()
            .start_time(i64::MAX - 1)
            .clock_source(|| i64::MAX - 1)
            .bit_len_time(52)
            .bit_len_sequence(1)
            .machine_id(&|| Ok(3))
            .data_center_id(&|| Ok(7))
            .max_lead_ms(1)
            .finalize()
            .unwrap();
        let mut b = a.clone();
        let other = loom::thread::spawn(move || b.next_ids(2).unwrap());
        let mut ids = a.next_ids(2).unwrap();
        ids.extend(other.join().unwrap());
        ids.sort_unstable();
        assert!(
            ids.into_iter()
                .eq((0..4).map(|i| a.compose(i / 2, 7, 3, i % 2).unwrap()))
        );
        assert!(matches!(a.next_id(), Err(Error::OverTimeLimit)));
    });
}

#[test]
fn nivo_local_tail_and_racing_refill_split_the_last_tick() {
    loom::model(|| {
        let mut a = flakemint::Nivo::builder()
            .start_time(i64::MAX)
            .clock_source(|| i64::MAX)
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .bit_len_time(51)
            .bit_len_sequence(2)
            .finalize()
            .unwrap();
        a.next_id().unwrap();
        a.next_id().unwrap();
        let mut b = a.clone();
        // Sequence 2 is private. Only sequence 3 can still be shared.
        let peer = loom::thread::spawn(move || b.try_next_id());
        let mut out = Vec::new();
        let batch = a.next_ids_into(2, &mut out);
        match (batch, peer.join().unwrap()) {
            (Ok(()), Err(Error::OverTimeLimit)) => assert_eq!(out, [2u64, 3]),
            (Err(Error::OverTimeLimit), Ok(Some(other))) => {
                assert_eq!(out, [2u64]);
                assert_eq!(other, 3u64);
            }
            other => panic!("invalid terminal ownership: {other:?}"),
        }
    });
}

#[test]
fn nivo_expired_tail_races_for_the_first_new_range() {
    loom::model(|| {
        let tick = Arc::new(AtomicUsize::new(0));
        let clock = tick.clone();
        let mut owner = flakemint::Nivo::builder()
            .machine_id(&|| Ok(7))
            .data_center_id(&|| Ok(3))
            .finalize_with_clock(move || 1_640_995_200_000 + clock.load(Ordering::Relaxed) as i64)
            .unwrap();
        owner.next_id().unwrap();
        owner.next_id().unwrap();
        let mut peer = owner.clone();
        tick.store(1, Ordering::Relaxed);
        let other = loom::thread::spawn(move || peer.next_ids(2).unwrap());
        let mut ids = owner.next_ids(2).unwrap();
        ids.extend(other.join().unwrap());
        ids.sort_unstable();
        assert!(
            ids.into_iter()
                .eq((0..4).map(|seq| owner.compose(1, 3, 7, seq).unwrap()))
        );
    });
}
