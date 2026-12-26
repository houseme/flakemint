//! Deterministic offline example. In production create one Nivo::new per exclusive node.
use flakemint::Nivo;
use std::sync::atomic::{AtomicI64, Ordering};

fn main() -> Result<(), flakemint::Error> {
    let clock = AtomicI64::new(1_640_995_201_000);
    let mut a = Nivo::with_clock(103, 0, || clock.load(Ordering::Relaxed))?;
    let mut b = a.clone();
    let id = a.try_next_id()?.unwrap();
    let parts = a.decompose(id);
    assert_eq!((parts.data_center_id, parts.machine_id), (3, 7));
    println!("First ID {id}, Base36 {}", id.base36());
    let batch = b.try_reserve_ids(5000)?;
    println!("Remaining IDs in the tick {}", batch.count());
    assert!(a.try_next_id()?.is_none());
    clock.fetch_add(1, Ordering::Relaxed);
    println!("After clock advance {}", a.try_next_id()?.unwrap());
    let mut worker = Nivo::builder()
        .machine_id(&|| Ok(8))
        .data_center_id(&|| Ok(3))
        .bit_len_time(39)
        .bit_len_sequence(14)
        .clock_source(|| 1_640_995_201_000)
        .finalize()?;
    let mut ids = Vec::with_capacity(128);
    worker.next_ids_into(128, &mut ids)?;
    let range = worker.id_range_at(1_640_995_201_000)?;
    assert!(ids.iter().all(|id| range.contains(id)));
    println!(
        "Custom layout: {} IDs in the expected time range",
        ids.len()
    );
    Ok(())
}
