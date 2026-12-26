#![allow(missing_docs)]
#![cfg(all(feature = "metrics", not(loom)))]

use flakemint::{ClockDriftStrategy, Snowflake};
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

fn counters(snapshotter: &Snapshotter) -> std::collections::BTreeMap<String, u64> {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter_map(|(key, _, _, value)| match value {
            DebugValue::Counter(value) => Some((key.key().name().to_owned(), value)),
            _ => None,
        })
        .collect()
}

#[test]
fn last_timestamp_records_single_and_batch_successes() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let clock = Arc::new(AtomicI64::new(100));
        let clock_read = clock.clone();
        let sf = Snowflake::builder()
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .start_time(0)
            .clock_source(move || clock_read.load(Ordering::SeqCst))
            .clock_drift_strategy(ClockDriftStrategy::LastTimestamp)
            .finalize()
            .unwrap();
        sf.next_id().unwrap();
        clock.store(99, Ordering::SeqCst);
        sf.next_id().unwrap();
        sf.next_ids(2).unwrap();
    });
    // A snapshot drains counters, so inspect every counter from the same snapshot.
    let values = counters(&snapshotter);
    assert_eq!(values["snowflake_ids_generated_total"], 4);
    assert_eq!(values["snowflake_clock_drift_events_total"], 2);
}

#[test]
fn last_timestamp_records_exhaustion_before_clock_recovers() {
    for batch in [false, true] {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            let stage = Arc::new(AtomicUsize::new(0));
            let read_stage = stage.clone();
            let sf = Snowflake::builder()
                .machine_id(&|| Ok(0))
                .data_center_id(&|| Ok(0))
                .start_time(0)
                .bit_len_time(52)
                .bit_len_sequence(1)
                .clock_source(move || match read_stage.load(Ordering::SeqCst) {
                    0 => 100,
                    1 => {
                        read_stage.store(2, Ordering::SeqCst);
                        99
                    }
                    _ => 101,
                })
                .clock_drift_strategy(ClockDriftStrategy::LastTimestamp)
                .finalize()
                .unwrap();
            sf.next_ids(2).unwrap();
            stage.store(1, Ordering::SeqCst);
            if batch {
                sf.next_ids(1).unwrap();
            } else {
                sf.next_id().unwrap();
            }
        });
        let values = counters(&snapshotter);
        assert_eq!(values["snowflake_ids_generated_total"], 3);
        assert_eq!(values["snowflake_sequence_exhaustion_total"], 1);
    }
}

#[test]
fn zero_sequence_width_has_finite_full_utilization() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let sf = Snowflake::builder()
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .start_time(0)
            .clock_source(|| 100)
            .bit_len_time(53)
            .bit_len_sequence(0)
            .finalize()
            .unwrap();
        sf.next_id().unwrap();
    });
    let utilization = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            if key.key().name() == "snowflake_sequence_utilization"
                && let DebugValue::Gauge(value) = value
            {
                Some(value.into_inner())
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(utilization, 1.0);
}

#[test]
fn timed_out_batches_count_only_the_successful_prefix() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let sf = Snowflake::builder()
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .bit_len_time(51)
            .bit_len_sequence(2)
            .start_time(0)
            .clock_source(|| 100)
            .wait_timeout(std::time::Duration::ZERO)
            .finalize()
            .unwrap();
        // Initialization and the same-tick single each contribute one ID.
        sf.next_id().unwrap();
        sf.next_id().unwrap();
        let mut ids = Vec::new();
        assert!(matches!(
            sf.next_ids_into(4, &mut ids),
            Err(flakemint::Error::WaitTimeout)
        ));
        assert_eq!(ids.len(), 2);
        assert_eq!(sf.try_next_id().unwrap(), None);
    });
    let values = counters(&snapshotter);
    assert_eq!(values["snowflake_ids_generated_total"], 4);
    assert_eq!(values["snowflake_sequence_exhaustion_total"], 2);
}

#[test]
fn nivo_counts_delivered_ranges_and_timeout_prefixes_without_prefetch() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let mut a = flakemint::Nivo::builder()
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .bit_len_time(51)
            .bit_len_sequence(2)
            .start_time(0)
            .clock_source(|| 100)
            .wait_timeout(std::time::Duration::ZERO)
            .finalize()
            .unwrap();
        a.next_id().unwrap();
        a.next_id().unwrap();
        let mut b = a.clone();
        let mut output = Vec::new();
        assert!(matches!(
            b.next_ids_into(3, &mut output),
            Err(flakemint::Error::WaitTimeout)
        ));
        assert_eq!(output.len(), 1);
        assert_eq!(b.try_next_id().unwrap(), None);
        // Dropping a forfeits sequence 2 without counting it as delivered.
    });
    let values = counters(&snapshotter);
    assert_eq!(values["nivo_ids_generated_total"], 3);
    assert_eq!(values["nivo_sequence_exhaustion_total"], 2);
}

#[test]
fn nivo_private_tail_counts_each_delivery_and_each_wait_episode_once() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let rollback = Arc::new(AtomicUsize::new(0));
        let reads = rollback.clone();
        let mut worker = flakemint::Nivo::builder()
            .start_time(0)
            .clock_source(move || {
                let left = reads.load(Ordering::Relaxed);
                if left == 0 {
                    return 10;
                }
                reads.store(left - 1, Ordering::Relaxed);
                9
            })
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .finalize()
            .unwrap();
        // Two singles own sequences 0..=2. A peer then takes 3 and 4.
        worker.next_id().unwrap();
        worker.next_id().unwrap();
        assert_eq!(worker.clone().next_ids(2).unwrap().len(), 2);
        rollback.store(3, Ordering::Relaxed);
        let batch = worker.next_ids(3).unwrap();
        assert_eq!(
            batch
                .iter()
                .map(|&id| worker.decompose(id).sequence)
                .collect::<Vec<_>>(),
            [2, 5, 6]
        );
    });
    let values = counters(&snapshotter);
    assert_eq!(values["nivo_ids_generated_total"], 7);
    assert_eq!(values["nivo_clock_drift_events_total"], 1);
}
