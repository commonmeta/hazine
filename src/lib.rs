//! hazine runs a DuckDB [Quack] server for a DuckLake catalog.
//!
//! It supervises the official DuckDB CLI the way DuckDB's own Quack image does
//! (`sleep infinity | duckdb -init init.sql`): the CLI runs an init file that
//! attaches the lake and calls `quack_serve`, and keeps serving for as long as
//! its stdin stays open. hazine holds that stdin open, forwards the CLI's
//! output to its log, restarts the CLI with backoff when it dies, and closes
//! stdin to stop it cleanly on SIGTERM.
//!
//! It needs the DuckDB 2.0 CLI or later with the `quack` extension installed
//! (`INSTALL quack;`).
//!
//! `hazine setup` installs and configures all of this on a Linux host with
//! systemd, for a catalog in a remote Postgres and data in S3-compatible
//! object storage.
//!
//! Quack listens on a loopback address only, and hazine refuses any other:
//! clients reach it through an SSH tunnel.
//!
//! [Quack]: https://github.com/duckdb/duckdb-quack-infra

mod cache;
pub mod comet;
pub mod containers;
mod day;
pub mod error;
mod geolite2;
pub mod geonames;
mod lake;
pub mod notebook;
pub mod openalex;
pub mod orcid;
mod parts;
pub mod publish;
pub mod pubmed;
pub mod retention;
pub mod retractionwatch;
pub mod ror;
mod s3;
pub mod setup;
pub mod supervisor;
mod tempdir;
mod tls;
pub mod token;
pub mod ui;
pub mod update;
pub mod wikidata;

pub use error::Error;
pub use supervisor::{Config, MIN_DUCKDB_MAJOR, QUACK_ADDR_ENV, TOKEN_ENV};
