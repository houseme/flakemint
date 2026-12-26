// Copyright 2022 houseme
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

#![allow(missing_docs)]
#![cfg(feature = "tracing")]

use flakemint::Snowflake;
use tracing_subscriber::FmtSubscriber;

fn init_subscriber() -> tracing::subscriber::DefaultGuard {
    let subscriber = FmtSubscriber::builder()
        .with_target(false)
        .with_test_writer()
        .finish();
    tracing::subscriber::set_default(subscriber)
}

#[test]
fn test_tracing_next_id() {
    let _guard = init_subscriber();

    let sf = Snowflake::builder()
        .machine_id(&|| Ok(1))
        .data_center_id(&|| Ok(1))
        .finalize()
        .unwrap();

    // Should not panic with tracing initialized
    let id = sf.next_id().unwrap();
    assert!(id.as_u64() > 0);
}

#[test]
fn test_tracing_builder_finalize() {
    let _guard = init_subscriber();

    // Should not panic during initialization with tracing
    let sf = Snowflake::builder()
        .machine_id(&|| Ok(10))
        .data_center_id(&|| Ok(5))
        .finalize()
        .unwrap();

    let id = sf.next_id().unwrap();
    assert!(id.as_u64() > 0);
}

#[test]
fn test_tracing_multiple_ids() {
    let _guard = init_subscriber();

    let sf = Snowflake::builder()
        .machine_id(&|| Ok(1))
        .data_center_id(&|| Ok(1))
        .finalize()
        .unwrap();

    // Generate multiple IDs to exercise all tracing paths
    for _ in 0..10 {
        let id = sf.next_id().unwrap();
        assert!(id.as_u64() > 0);
    }
}

#[test]
fn nivo_traces_refills_local_hits_and_exhaustion() {
    use std::sync::Mutex;
    use tracing_subscriber::fmt::MakeWriter;
    static EVENTS: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    let subscriber = FmtSubscriber::builder()
        .with_writer(|| EVENTS.make_writer())
        .with_max_level(tracing::Level::TRACE)
        .without_time()
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let mut worker = flakemint::Nivo::builder()
            .start_time(0)
            .clock_source(|| 1)
            .bit_len_time(51)
            .bit_len_sequence(2)
            .machine_id(&|| Ok(0))
            .data_center_id(&|| Ok(0))
            .finalize()
            .unwrap();
        worker.next_id().unwrap();
        worker.next_id().unwrap();
        worker.next_ids(2).unwrap();
        assert_eq!(worker.try_next_id().unwrap(), None);
    });
    let log = String::from_utf8(EVENTS.lock().unwrap().clone()).unwrap();
    assert_eq!(log.matches("nivo ids generated").count(), 4);
    assert!(log.contains("nivo sequence exhausted"));
}
