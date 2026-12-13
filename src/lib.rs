//! Library target so integration tests (and future tooling) can import the
//! modules; the binary in `main.rs` uses the same crate.

pub mod events;
pub mod index;
pub mod pipeline;
pub mod server;
pub mod spawn;
pub mod store;