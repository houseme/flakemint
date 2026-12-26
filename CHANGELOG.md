# Changelog

## 0.1.0

First release of FlakeMint, based on [snowflake_me 2.4.0](https://github.com/houseme/snowflake-rs/commit/a010692411adf494970e211ae418b707fc66c428).
Distributed under MIT or Apache-2.0.

### ID generation

- `Snowflake` shares one atomic reservation stream. `Nivo` leases blocks of
  1–64 IDs to long-lived workers and supports bounded logical time via
  `max_lead_ms`. Each worker issues increasing IDs. Workers may finish out of order.
- Both engines support polling, exact batches, appending to a reusable vector
  and double-ended range reservations within one encoded millisecond.
- Configure node IDs, epoch, field widths, rollback handling and wait timeouts.
  Query time ranges, compose and decompose IDs, and encode or decode text forms.
- Use `Nivo::builder().finalize_with_clock(clock)` to borrow a clock without
  boxing it. The builder's layout and time policies still apply.

### Integrations

- Default builds use `std`. With defaults disabled, provide `alloc`, 64-bit
  atomics and a clock. Optional `serde` works in both configurations.
- Enable `ip-fallback`, `metrics` and `tracing` individually or use `full`.
  The `use-strong-cas` feature remains independent.

### Migration from snowflake_me

Replace the dependency and imports with `flakemint`. Keep the original epoch
and field widths to read existing IDs. Start with `Snowflake` if callers
depend on shared reservation order. Never run two independent roots on the
same node during overlapping time ranges. Before reusing a node, stop the
old writer and wait past its highest reserved timestamp, including any lead.

See the [usage examples](README.md), [benchmark methodology](docs/BENCHMARKS.md)
and [512 MiB Linux validation](docs/SPOT.md).
