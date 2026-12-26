// Copyright 2022 houseme
//
// Licensed under the Apache License, Version 2.0 <LICENSE-APACHE or
// http://www.apache.org/licenses/LICENSE-2.0> or the MIT license
// <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. This file may not be copied, modified, or distributed
// except according to those terms.

//! **FlakeMint — High-performance, lock-free distributed ID generation for Rust.**
//!
//! [`Snowflake`] offers a configurable layout and a single reservation stream.
//! [`Nivo`] uses the same configurable layout and leases blocks to workers. Its
//! ordering guarantee is per worker. Give every independent root an exclusive
//! node, including when migrating between algorithms.
//!
//! ## Getting started
//!
//! ```toml
//! [dependencies]
//! flakemint = "0.1.0"
//! ```
//!
//! For long-lived workers, create one [`Nivo`] root and clone it once per
//! worker. Node 103 combines data center 3 and machine 7. A zero lead keeps
//! reservations within the sampled wall-clock millisecond or earlier.
//! This example injects a fixed clock so it also runs without `std`.
//! For the system clock, use `Nivo::new(103, 0)` with the default features.
//!
//! ```rust
//! use flakemint::{Error, Nivo};
//!
//! # fn main() -> Result<(), Error> {
//! let root = Nivo::with_clock(103, 0, || 1_640_995_201_000)?;
//! let mut worker = root.clone();
//! let id = worker.try_next_id()?.expect("first sequence available");
//! assert_eq!(worker.decompose(id).machine_id, 7);
//! # Ok(())
//! # }
//! ```
//!
//! [`Nivo::builder`] accepts a borrowed clock through [`Builder::finalize_with_clock`].
//! Both engines support [`Builder::clock_source`] for a boxed callback.
//! Polling returns control when the clock must advance. Blocking calls may wait
//! indefinitely on a stalled clock unless a timeout is configured.
//!
//! ## Default layout
//!
//! ```text
//! | sign 1 | time 41 | data center 5 | machine 5 | sequence 12 |
//! ```
//!
//! - **Sign** (1 bit) is always zero.
//! - **Time** (41 bits): Milliseconds since the configured start time. Default epoch is 2022-01-01.
//! - **Data Center ID** (5 bits): Identifies the data center (0–31).
//! - **Machine ID** (5 bits): Identifies the machine within the data center (0–31).
//! - **Sequence** (12 bits): Per-millisecond counter (0–4095).
//!
//! Bit lengths must sum to 63; the machine and data center sections each support
//! 0 through 16 bits. Zero-width sections require a zero identifier.
//!
//! ## Performance
//!
//! Both engines reserve IDs with compare-and-swap (CAS). Snowflake aligns its
//! shared state to 64 bytes. Nivo can serve a private tail without another CAS.
//! By default both retry weak CAS. Enable `use-strong-cas` to select strong CAS.
//! Benchmark both modes on the deployment hardware. The default sequence
//! capacity is 4096 IDs per millisecond for each node pair.
//!
//! ## Thread Safety
//!
//! [`Snowflake`] is safe to `Clone` and share across threads. Cloning is a cheap `Arc`
//! increment — all clones share the same internal state. The [`next_id`](Snowflake::next_id)
//! method is safe to call concurrently from any number of threads. State reservation
//! uses atomic operations. To handle clock waits in the caller, use
//! [`Snowflake::try_next_id`], which returns `Ok(None)` when a wait is needed.
//!
//! Use one generator (or its clones) per `(data_center_id, machine_id)` pair.
//! Independently constructed generators do not share state, including instances made
//! with `Snowflake::default()`, and can produce duplicates with matching identifiers.
//! Before restarting on the same node, stop its previous owner and wait past
//! the highest reserved timestamp, including future or undelivered blocks.
//!
//! ## Feature Flags
//!
//! | Feature | Dependencies | Default | Description |
//! |---------|-------------|---------|-------------|
//! | `std` | thiserror/std | Yes | System clock via `std::time::SystemTime` and optional wait timeouts |
//! | `ip-fallback` | std, pnet_datalink | No | Auto-derive IDs from local IP address |
//! | `serde` | serde | No | Serde serialization for `SnowflakeId` and `DecomposedSnowflake` |
//! | `tracing` | std, tracing | No | Structured logging at key points |
//! | `metrics` | std, metrics | No | Runtime counters and gauges |
//! | `use-strong-cas` | — | No | Use `compare_exchange` instead of `compare_exchange_weak` |
//! | `full` | std, serde, tracing, metrics, ip-fallback | No | Enable integrations; retain weak CAS |
//!
//! ## Sharing Snowflake
//!
//! Set both node fields explicitly. With `ip-fallback`, truncated IP addresses
//! can collide. Share the generator by cloning it. Each clone uses the same
//! atomic state.
//!
//! ```rust
//! use flakemint::{Error, Snowflake};
//!
//! # fn main() -> Result<(), Error> {
//! let generator = Snowflake::builder()
//!     .machine_id(&|| Ok(10))
//!     .data_center_id(&|| Ok(5))
//!     .clock_source(|| 1_640_995_201_000)
//!     .finalize()?;
//! let other = generator.clone();
//! let first = generator.next_id()?;
//! let second = other.next_id()?;
//! assert!(first < second);
//! # Ok(())
//! # }
//! ```
//!
//! ## Decomposing an ID
//!
//! You can decompose a Snowflake ID back into its original components.
//!
//! ```rust
//! # #[cfg(feature = "std")] {
//! use flakemint::{Snowflake, DecomposedSnowflake};
//!
//! // Use the same configuration that was used for generation.
//! let sf = Snowflake::builder()
//!     .machine_id(&|| Ok(15))
//!     .data_center_id(&|| Ok(7))
//!     .finalize()
//!     .unwrap();
//!
//! let id = sf.next_id().unwrap();
//!
//! // Decompose the ID using the generator's configuration.
//! let decomposed = sf.decompose(id);
//!
//! println!("ID: {}", decomposed.id);
//! println!("Time: {}", decomposed.time);
//! println!("Data Center ID: {}", decomposed.data_center_id);
//! println!("Machine ID: {}", decomposed.machine_id);
//! println!("Sequence: {}", decomposed.sequence);
//!
//! assert_eq!(decomposed.machine_id, 15);
//! assert_eq!(decomposed.data_center_id, 7);
//! # }
//! ```
//!
//! ## Clock Drift Protection
//!
//! If the system clock moves backward (e.g., due to NTP adjustments), the generator
//! can handle it using one of three strategies:
//!
//! ```rust
//! use flakemint::{Snowflake, ClockDriftStrategy};
//!
//! let sf = Snowflake::builder()
//!     .machine_id(&|| Ok(1))
//!     .data_center_id(&|| Ok(1))
//!     .clock_drift_strategy(ClockDriftStrategy::Wait)
//!     .max_clock_drift_ms(5000)  // fail if drift > 5 seconds
//!     .finalize()
//!     .unwrap();
//! ```
//!
//! See [`ClockDriftStrategy`] for details on each strategy.
//!
//! ## Using FlakeMint without `std`
//!
//! Disable the default features and provide an allocator and a target with
//! 64-bit atomics. The `serde` feature works without `std`. Enabling `ip-fallback`,
//! `tracing` or `metrics` enables `std`.
//!
//! ```toml
//! [dependencies]
//! flakemint = { version = "0.1.0", default-features = false }
//! ```
//!
//! Inject a per-generator clock as above, or update the global Unix time
//! in milliseconds from a timer before issuing IDs and regularly thereafter.
//!
//! ```rust
//! # #[cfg(not(feature = "std"))] {
//! use flakemint::{Nivo, set_time_source};
//!
//! set_time_source(1_640_995_201_000);
//! let mut worker = Nivo::new(103, 0)?;
//! let id = worker.next_id()?;
//! assert_eq!(worker.decompose(id).time, 1_000);
//! # }
//! # Ok::<(), flakemint::Error>(())
//! ```

#![cfg_attr(not(feature = "std"), no_std)]

extern crate alloc;
#[cfg(test)]
extern crate std;

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

mod builder;
/// Clock drift handling strategies for backward clock detection.
pub mod clock;
mod error;
/// The [`SnowflakeId`] newtype with encoding methods and trait implementations.
pub mod id;
mod nivo;
mod snowflake;
mod sync;
pub(crate) mod time;

#[cfg(all(test, not(loom)))]
mod tests;

pub use builder::Builder;
pub use clock::ClockDriftStrategy;
pub use error::Error;
pub use id::SnowflakeId;
#[cfg(feature = "serde")]
pub use id::SnowflakeIdString;
pub use nivo::Nivo;
pub use snowflake::{DecomposedSnowflake, Snowflake};
#[cfg(not(feature = "std"))]
pub use time::set_time_source;
