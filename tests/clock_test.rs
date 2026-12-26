//! Identical clock and timeout contracts for both engines.
#![cfg(not(loom))]

mod classic {
    use flakemint::Snowflake as Generator;
    include!("shared/clock.rs");
}

mod nivo {
    use flakemint::Nivo as Generator;
    include!("shared/clock.rs");
}
