//! snout-lepis: one Postgres database spread over many plain Postgres nodes.
//!
//! The comments name design decisions as L1…L15 and build phases as Phase 0…10; the README
//! says what each part does.

pub mod admin;
pub mod analyze;
pub mod auth;
pub mod backend;
pub mod cancel;
pub mod catalog;
pub mod chunk;
pub mod config;
pub mod cron;
pub mod ddl;
pub mod fence;
pub mod follow;
pub mod frame;
pub mod gate;
pub mod guard;
pub mod hash;
pub mod join;
pub mod left;
pub mod live;
pub mod merge;
pub mod notices;
pub mod ops;
pub mod parse;
pub mod passthrough;
pub mod pieces;
pub mod reads;
pub mod replica;
pub mod roles;
pub mod route;
pub mod router;
pub mod rows;
pub mod scatter;
pub mod scram;
pub mod server;
pub mod session;
pub mod targets;
pub mod timing;
pub mod tls;
pub mod tokens;
pub mod turns;
pub mod twopc;
pub mod wire;
