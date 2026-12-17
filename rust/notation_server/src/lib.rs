#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used))]

//! Notation Server: accounts, sync storage and live sessions for the Notation app. See docs/PLAN.md.

pub mod admin;
pub mod app;
pub mod auth;
pub mod blind;
pub mod config;
pub mod db;
pub mod error;
pub mod fsstore;
pub mod healthcheck;
pub mod ids;
pub mod ratelimit;
pub mod revocation;
pub mod rooms;
pub mod routes;
pub mod settings;
pub mod storemeta;
pub mod web;
pub mod worker;

/// The edit-format version this server speaks (constant until the host worker exists).
pub const EDIT_FORMAT_VERSION: u32 = 1;
