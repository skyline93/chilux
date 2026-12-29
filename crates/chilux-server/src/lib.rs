//! chilux server library.
//!
//! The server binary is a thin wrapper around these modules. Exposing them as a library
//! lets compatibility tools, deterministic fuzz harnesses and integration tests parse
//! protocol input and drive the command dispatcher in-process.

pub mod clients;
pub mod config;
pub mod config_file;
pub mod dispatch;
pub mod evloop;
pub mod health;
pub mod metrics;
pub mod persist;
pub mod pipeline;
pub mod replication;
pub mod server;
pub mod shared;
pub mod slowlog;
pub mod stream;
pub mod sys;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
pub mod uring_server;
pub mod wait;
