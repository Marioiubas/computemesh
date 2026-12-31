//! ComputeMesh: turn the computers you own into one compute cluster.
//!
//! A single **coordinator** holds a queue of tasks. **Workers** on any machine
//! connect to it, advertise their hardware (CPU slots, memory, tags such as
//! `gpu`) and receive shell commands to run. If a worker disappears, its
//! in-flight tasks are requeued on the remaining machines.
//!
//! ```text
//!   cmesh submit ──▶ coordinator ──▶ worker (laptop, 8 slots)
//!                         │      └─▶ worker (tower, 16 slots, gpu)
//!                         └────────▶ worker (mac mini, 10 slots)
//! ```
//!
//! The crate is split so the interesting logic is testable without sockets:
//! [`scheduler`] is a pure state machine, [`coordinator`] and [`worker`] add
//! the networking, and [`protocol`] defines the wire format.

pub mod artifacts;
pub mod cli_json;
pub mod client;
pub mod coordinator;
pub mod dependencies;
pub mod doctor;
pub mod env_guard;
pub mod gpu;
pub mod hardware;
pub mod hub;
pub mod isolation;
pub mod persist;
pub mod protocol;
pub mod runtime;
pub mod scheduler;
pub mod service;
pub mod storage;
pub mod tokens;
pub mod transfer;
pub mod transport;
pub mod turns;
mod usage;
mod util;
#[cfg(windows)]
mod winjob;
pub mod worker;
