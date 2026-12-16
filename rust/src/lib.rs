//! Payment payout dispatcher — Rust implementation.
//!
//! Same business rules (R1..R14) and same test matrix as the Go
//! implementation in ../go. See docs/ for the design and the
//! language-comparison rationale.

pub mod domain;
pub mod engine;
pub mod locks;
pub mod matcher;
pub mod notify;
pub mod port;
pub mod provider;
pub mod store;
