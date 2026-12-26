# FlakeMint

[![Build](https://github.com/houseme/flakemint/actions/workflows/build.yml/badge.svg)](https://github.com/houseme/flakemint/actions/workflows/build.yml)
[![crates.io](https://img.shields.io/crates/v/flakemint.svg)](https://crates.io/crates/flakemint)
[![docs.rs](https://docs.rs/flakemint/badge.svg)](https://docs.rs/flakemint/)
[![License](https://img.shields.io/crates/l/flakemint)](./LICENSE-APACHE)
[![Downloads](https://img.shields.io/crates/d/flakemint)](https://crates.io/crates/flakemint)

**FlakeMint — High-performance, lock-free distributed ID generation for Rust.**

[简体中文](README_CN.md) · [Benchmarks](docs/BENCHMARKS.md) · [512 MiB Spot validation](docs/SPOT.md) · [Design](docs/FLAKEMINT.md)

FlakeMint generates nonnegative 64-bit IDs in process. Snowflake and Nivo
share the same wire format for a given epoch and layout. Choose an engine
by how workers share reservations.

| Need | Start with | Ordering |
| --- | --- | --- |
| Frequent single calls on long-lived workers | Clone one `Nivo` root once per worker and keep each mutable handle | Increasing per handle. Workers can finish private blocks out of order. |
| A shared handle, short-lived tasks or frequent millisecond changes | Share a `Snowflake` root | One ordered stream of reservations. An exact batch may span several reservations. |

**Assign an exclusive node to each independent root.** Two roots on the same
node can issue duplicates over overlapping time ranges, even across versions
or engines. Clones share state. Neither engine guarantees gap-free business
numbers or thread completion order.

## Install FlakeMint 0.1.0

Add the dependency to your `Cargo.toml`.

```toml
[dependencies]
flakemint = "0.1.0"
```

[crates.io](https://crates.io/crates/flakemint) · [API reference](https://docs.rs/flakemint) · [Release notes](CHANGELOG.md)

## First ID

The default `std` build reads the system clock. Node 103 encodes data center
3 and machine 7 as `(3 << 5) | 7`. Zero disables logical lead.

```rust,no_run
use flakemint::{Error, Nivo};

fn main() -> Result<(), Error> {
    let root = Nivo::new(103, 0)?;
    let mut worker = root.clone();
    match worker.try_next_id()? {
        Some(id) => println!("{id}"),
        None => println!("retry later"),
    }
    Ok(())
}
```

`Ok(None)` means the operation would wait for the clock. Retry within
your application's deadline. Handle `Err` separately. A polling call can
still retry a contested CAS, and the injected clock itself can block.

## Three ways to get a batch

| API | Result | Failure or exhaustion |
| --- | --- | --- |
| `next_ids(n)` | New vector with exactly n IDs | Can wait. On error, the reserved prefix is discarded. |
| `next_ids_into(n, &mut ids)` | Appends exactly n IDs on success | Can wait. On error, the successful prefix stays in the vector. |
| `try_reserve_ids(limit)` | Double-ended iterator over one contiguous range in one encoded millisecond | Never waits for the clock. Can return a short or empty range. |

For repeated batches, call `clear()` to keep the allocation. Bound external
request sizes and use `try_reserve` before issuing IDs. When appending to
existing data, save the original length to find the successful suffix.

## Use a custom clock

- `Nivo::new(node, lead)` uses the default clock. `Nivo::with_clock` accepts a
  callback with the default layout.
- `Nivo::builder().finalize_with_clock(clock)` keeps the callback's concrete
  type and can borrow local state. The clock needs no separate box. It
  replaces a previously set `clock_source` and uses the builder's epoch,
  layout, lead, rollback and wait policies.
- Use `clock_source(...).finalize()` for a type-erased callback shared by
  clones. Both engines support this form. It requires a `'static` callback.

Here a worker borrows an atomic clock. Two batches consume 200 slots.
Reserving the rest takes ownership of every remaining ID, even if you only
read the last one. Advance the clock to start a new sequence.

```rust
use flakemint::{Error, Nivo};
use std::sync::atomic::{AtomicI64, Ordering};

fn main() -> Result<(), Error> {
    let now = AtomicI64::new(1_640_995_201_000);
    let mut worker = Nivo::builder()
        .data_center_id(&|| Ok(3))
        .machine_id(&|| Ok(7))
        .finalize_with_clock(|| now.load(Ordering::Relaxed))?;

    let mut ids = Vec::with_capacity(100);
    for batch in 0..2 {
        ids.clear();
        worker.next_ids_into(100, &mut ids)?;
        assert_eq!(worker.decompose(ids[0]).sequence, batch * 100);
    }

    let mut rest = worker.try_reserve_ids(5_000)?;
    assert_eq!(rest.size_hint().0, 4_096 - 200);
    assert_eq!(rest.next_back(), Some(worker.compose(1_000, 3, 7, 4_095)?));
    assert_eq!(worker.try_next_id()?, None);

    now.fetch_add(1, Ordering::Relaxed);
    assert_eq!(worker.try_next_id()?, Some(worker.compose(1_001, 3, 7, 0)?));
    Ok(())
}
```

## Performance by workload

Apple M5 Max, release defaults. Each row compares Snowflake with the Nivo
entry point shown, using paired runs. Lower times are better. A pair of
calls is timed together in the last two rows.

| Operation | Snowflake | Nivo | Nivo clock |
| --- | ---: | ---: | --- |
| One successful poll with retries, default layout | 241.34 ns | 241.15 ns | System |
| Single ID, 22 sequence bits | 23.61 ns | 20.37 ns | System |
| Append 100 IDs, 22 sequence bits | 26.76 ns | 28.37 ns | System |
| Single ID, fixed clock | 3.44 ns | 1.59 ns | Generic |
| Append 100 IDs to a reused vector, fixed clock | 14.46 ns | 10.94 ns | Generic |
| Reserve 100 and inspect the last, fixed clock | 3.28 ns | 3.18 ns | Generic |
| Two calls, counter advanced by 1 ms per pair | 6.81 ns | 9.38 ns | Generic |
| Two calls, system time plus 1 ms per pair | 47.36 ns | 50.91 ns | Generic |

The generic clock uses `finalize_with_clock`. With the fixed clock and a
reused vector of 100 IDs, it took 13.3% less time than Nivo's boxed callback
in a separate repeat. Fixed-clock tests use 53 sequence bits. They isolate
generation costs and cannot predict sustained system-clock throughput.
Default capacity remains 4,096 slots per node per millisecond. Snowflake
was faster in both forced rollover tests. Differences below 5% are treated
as ties. See [paired results and reproduction steps](docs/BENCHMARKS.md).

On a [1-vCPU, 512 MiB Debian Spot instance](docs/SPOT.md), 149 distinct
tests passed without swap. Four stress runs checked 9,668,608 IDs in total.
That run validates functionality and memory fit.

## Layout and queries

| Field | Default bits | Meaning |
| --- | ---: | --- |
| Sign | 1 | Always zero |
| Time | 41 | Milliseconds since 2022-01-01 00:00:00 UTC |
| Data center | 5 | 0–31 |
| Machine | 5 | 0–31 |
| Sequence | 12 | 0–4,095 |

Both builders accept a custom epoch and clock, four field widths, node
providers and validators, and a rollback policy. Payload widths must total
63 bits. Each node field allows at most 16 bits. Zero-width fields can only
contain zero. The default layout has 4,096 sequences per millisecond per node.

`compose` accepts **elapsed milliseconds**. `id_range_at` takes an **absolute
Unix millisecond** and returns inclusive numeric bounds across all nodes
sharing this layout and epoch. The encoded time can differ from wall time.

```rust
use flakemint::{ClockDriftStrategy, Error, Snowflake, SnowflakeId};

fn main() -> Result<(), Error> {
    let sf = Snowflake::builder()
        .data_center_id(&|| Ok(3))
        .machine_id(&|| Ok(7))
        .clock_source(|| 1_640_995_201_000)
        .clock_drift_strategy(ClockDriftStrategy::Error)
        .finalize()?;

    let id = sf.next_id()?;
    let parts = sf.decompose(id);
    assert_eq!(parts.time, 1_000);
    assert_eq!(sf.compose(1_000, 3, 7, 0)?, id);
    assert!(sf.id_range_at(1_640_995_201_000)?.contains(&id));
    assert_eq!(SnowflakeId::from_base36(&id.base36())?, id);
    Ok(())
}
```

## Operational guarantees

- **Nivo blocks.** Single-ID refills grow from 1 to 64 sequences in one
  wall-clock tick. A clone starts empty. Even a private hit reads the clock.
  When a tail expires, its sample can be reused only if the cursor still
  equals the end of that block. A peer moving the cursor forces a fresh read.
  Explicit batches do not prefetch. Polling may return just the private tail.
- **Waiting.** Both builders default to `Wait`. With `std`, set
  `wait_timeout` to bound the wait across all fragments starting at the first
  pause. Zero rejects any wait. Without a timeout a stalled clock can block
  `next_id` and exact batches indefinitely. A timeout cannot interrupt a callback.
- **Clock changes.** Nivo's `max_lead_ms` permits limited use of future
  timestamps, with zero as the builder default. Beyond that allowance,
  `Wait` checks `max_clock_drift_ms` against the full difference, `Error`
  rejects rollback and `LastTimestamp` can reuse remaining sequences.
  The compact Nivo constructors return `ClockDriftExceeded` beyond the
  lead and `BeforeEpoch` before the epoch. Lead changes burst capacity only.
- **Restart.** Use a fresh node or fence the old owner and wait past the
  highest reserved timestamp, including lead. The last stored row can omit
  private or abandoned reservations. No lease or durable cursor is stored.

## Moving from snowflake_me 2.4.0

Change the dependency and Rust imports to `flakemint`. Start with
`Snowflake` and keep your epoch, bit widths and node assignment. Check a
stored ID with `decompose` and `compose` before switching writers.
Use a fresh node for parallel rollout. Switching to `Nivo` changes the
reservation order across workers, even when the ID layout stays the same.

## Features and verification

| Feature | Behavior |
| --- | --- |
| `std` (default) | System clock and optional timeout |
| `serde` | Numeric IDs and `SnowflakeIdString` for clients with limited integer precision |
| `ip-fallback` | Best-effort node discovery. Truncated addresses can collide. |
| `metrics`, `tracing` | Per-engine counters, utilization and events |
| `use-strong-cas` | Strong CAS instead of retrying weak CAS |
| `full` | Enable integrations, retaining weak CAS unless explicitly overridden |

For `no_std`, disable defaults and provide an allocator, 64-bit atomics
and a clock using `with_clock`, `finalize_with_clock`, `clock_source` or `set_time_source`.
Enable `serde` independently if needed.

`nivo_ids_generated_total` includes ranges handed to callers and excludes
hidden prefetch. `nivo_sequence_utilization`, `nivo_sequence_exhaustion_total`
and `nivo_clock_drift_events_total` track usage and clock events. The classic
engine uses the `snowflake_` prefix.

```sh
cargo run --locked --example nivo
cargo test --locked --all-features
cargo test --locked --no-default-features
cargo bench --locked --bench bench -- 'nivo/(high_capacity|rollover|delivery|fixed_single|fixed_batch)/'
FLAKEMINT_NIVO=1 cargo test --locked --release --test stress -- --ignored --exact stress --nocapture
```

[Runnable example](examples/nivo.rs) · [Original snowflake_me 2.4.0](https://github.com/houseme/snowflake-rs/tree/2.4.0) · [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE)
