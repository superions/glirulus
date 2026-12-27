# Changelog

All notable changes to the Glirulus crate cohort (`glirulus-core`,
`glirulus-persistence`, `glirulus-macros`, `glirulus-runtime`,
`glirulus-postgres`) are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and Glirulus follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Security & CI
- Removed the placeholder SLSA release workflow and added SHA-pinned CI and
  security audit workflows (`ci.yml`, `audit.yml`), `deny.toml`, and `SECURITY.md`.
- Enforced `#![forbid(unsafe_code)]` across all five crates and panic/unwrap/indexing
  clippy denials on `glirulus-persistence` and `glirulus-macros`.
- Declared explicit MSRV `rust-version = "1.94"` across all five crates and
  replaced `Duration::from_mins`/`Duration::from_hours` with `Duration::from_secs`.

## [2.0.0] - 2026-12-26

### Changed
- Upgraded `glirulus-postgres` to `sqlx 0.9`.

## [1.0.0] - 2026-12-20

### Added
- Initial standalone Glirulus release derived from Sayiir 1.0.0 with
  `from_pool_without_migrations`, transactional caller-boundary APIs,
  correlated event replay identity, `WaitArbitrator`, `LiveWorkflowIndex`,
  and bounded worker shutdown.
