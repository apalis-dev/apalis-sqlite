# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

- *deps(deps)*: bump thiserror from 2.0.24 to 2.0.27 ([#155](https://github.com/apalis-dev/apalis-sqlite/pull/155))
## [1.5.0](https://github.com/apalis-dev/apalis-sqlite/releases/tag/v1.5.0)

- *deps(deps)*: bump thiserror from 2.0.21 to 2.0.22 ([#151](https://github.com/apalis-dev/apalis-sqlite/pull/151))
## [1.4.0](https://github.com/apalis-dev/apalis-sqlite/releases/tag/v1.4.0)

- *deps(deps)*: bump apalis from 1.3.0 to 1.4.0 ([#148](https://github.com/apalis-dev/apalis-sqlite/pull/148))
- *deps(deps)*: bump apalis-workflow from 1.3.0 to 1.4.0 ([#145](https://github.com/apalis-dev/apalis-sqlite/pull/145))
- *deps(deps)*: bump tracing-subscriber from 0.3.23 to 0.3.24 ([#143](https://github.com/apalis-dev/apalis-sqlite/pull/143))
- *deps(deps)*: bump serde_json from 1.0.154 to 1.0.157 ([#140](https://github.com/apalis-dev/apalis-sqlite/pull/140))
- *deps(deps)*: bump serde from 1.0.229 to 1.0.230 ([#141](https://github.com/apalis-dev/apalis-sqlite/pull/141))
- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.28.0 to 1.29.0 ([#137](https://github.com/apalis-dev/apalis-sqlite/pull/137))
## [1.3.0](https://github.com/apalis-dev/apalis-sqlite/releases/tag/v1.3.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.27.0 to 1.28.0 ([#135](https://github.com/apalis-dev/apalis-sqlite/pull/135))
## [1.2.0](https://github.com/apalis-dev/apalis-sqlite/releases/tag/v1.2.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.26.2 to 1.27.0 ([#131](https://github.com/apalis-dev/apalis-sqlite/pull/131))
## [1.1.1](https://github.com/apalis-dev/apalis-sqlite/releases/tag/v1.1.1)

- fix: `vacuum_before` only deletes tasks that finished before the cutoff. It compared the INTEGER `run_at` with a TEXT `datetime()`, which is true for every row ([#129](https://github.com/apalis-dev/apalis-sqlite/pull/129))

## [1.1.0](https://github.com/apalis-dev/apalis-sqlite/releases/tag/v1.1.0)

- *ci(deps)*: bump cargo-bins/cargo-binstall from 1.24.0 to 1.26.2 ([#118](https://github.com/apalis-dev/apalis-sqlite/pull/118))
- chore: add auto-changelog scripts ([#125](https://github.com/apalis-dev/apalis-sqlite/pull/125))
- chore: add auto-release scripts ([#124](https://github.com/apalis-dev/apalis-sqlite/pull/124))
- perf: compute the queue statistics in a single pass over `Jobs` instead of 18 `UNION ALL` aggregate branches, and drop the per-queue correlated subqueries for the workers and the activity ([#120](https://github.com/apalis-dev/apalis-sqlite/pull/120))
- perf: add `idx_jobs_status_type_recent` and `idx_jobs_status_recent` so listing recent tasks no longer sorts the whole table ([#120](https://github.com/apalis-dev/apalis-sqlite/pull/120))

## [1.0.0] - 2026-10-12

- bump: to v1.0.0


## [1.0.0-rc.11] - 2026-10-07

- bump: to v1.0.0-rc.11
- ci(deps): bump cargo-bins/cargo-binstall from 1.23.0 to 1.24.0 ([#115](https://github.com/apalis-dev/apalis-sqlite/pull/115))

## [1.0.0-rc.10] - 2026-10-02

- fix: compile alongside sqlx PostgreSQL driver when pushing tasks (#112)

## [1.0.0-rc.8] - 2026-05-07

- bump: to v1.0.0-rc.8 (#78)
- feat: idempotency for tasks (#77)

## [1.0.0-rc.7] - 2026-04-07

- bump: to v1.0.0-rc.7 (#68)
- chore: expose ack api (#67)

## [1.0.0-rc.6] - 2026-03-12

- bump: to v1.0.0-rc.6 (#60)

## [1.0.0-rc.4] - 2026-02-21

- add(shared): new_with_pool_otions for a customizable pool creation (#50)

## [1.0.0-rc.3] - 2026-02-02

- bump: to v1.0.0-rc.2 (#43)

## [1.0.0-rc.2] - 2026-01-10

- bump: to v1.0.0-rc.2 (#34)

### Changed

- feat: use DateTime abstraction from apalis-sql
- bump: update apalis deps to rc.2
- bump: to v1.0.0-rc.1 (#28)

## [1.0.0-beta.4] - 2025-12-08

- chore: streamline the workflow steps (#22)

### Added

- `apalis-board` support
- Workflow support
- Event driven listener

### Changed

- Moved from monorepo

## [0.7.4] - 2025-05-14

### 🐛 Bug Fixes

- *(sqlite)* Handle empty ID list in fetch_next to yield None, that make Event::Idle never trigger (#571)
## [0.7.1] - 2025-04-23

### 🐛 Bug Fixes

- Improve sqlite queries with transactions and single statement queries (#549)
## [0.7.0] - 2025-03-24

### 🐛 Bug Fixes

- Reenqueue oprphaned before starting streaming (#507)
- Ease apalis-core default features (#538)

### 💼 Other

- Generic retry persist check (#498)
- Add associated types to the `Backend` trait (#516)
## [0.6.4] - 2024-12-03

### 🐛 Bug Fixes

- Allow polling only when worker is ready (#472)
## [0.5.5] - 2024-07-03

### ⚙️ Miscellaneous Tasks

- Fix typos (#346)
## [0.4.9] - 2024-01-03

### 🚀 Features

- Configurable worker set as dead (#220)
## [0.4.7] - 2023-11-15

### 🐛 Bug Fixes

- Allow cargo build --all-features (#204)
## [0.4.5] - 2023-10-08

### 💼 Other

- Api to get migrations
## [0.4.4] - 2023-07-31

### 💼 Other

- Sqlx to v0.7
## [0.3.0] - 2022-06-05



Previous Document: https://github.com/apalis-dev/apalis/blob/main/CHANGELOG.md
