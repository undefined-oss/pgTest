# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0](https://github.com/undefined-oss/pgTest/compare/server-v0.2.0...server-v0.3.0) - 2026-12-22

### Added

- *(db)* Freeze the template database during bootstrap ([#36](https://github.com/undefined-oss/pgTest/pull/36))

### Other

- update Cargo.toml dependencies
- *(deps)* Update dependencies to their latest versions. ([#29](https://github.com/undefined-oss/pgTest/pull/29))

## [0.2.0](https://github.com/undefined-oss/pgTest/compare/server-v0.1.0...server-v0.2.0) - 2026-10-22

### Added

- [**breaking**] Migrate the proxy to Pingora ([#26](https://github.com/undefined-oss/pgTest/pull/26))
- *(all)* Refactored and rearchitectured core worker and postgres ([#22](https://github.com/undefined-oss/pgTest/pull/22))
- *(all)* Added Newtype struct for mostly all options used for config. ([#21](https://github.com/undefined-oss/pgTest/pull/21))
- *(engine)* Database creation executed in batch instead of sequentially. ([#11](https://github.com/undefined-oss/pgTest/pull/11))
- *(core)* Reduced Manager worker channel pressure and simplified leasing waiting logic ([#25](https://github.com/undefined-oss/pgTest/pull/25))
- *(core)* Reduced messages send to the worker manager ([#24](https://github.com/undefined-oss/pgTest/pull/24))
- *(postgres)* Migrated from SQLx to Tokyo-postgres ([#10](https://github.com/undefined-oss/pgTest/pull/10))

### Other

- *(pipelines)* Removed old references, and fixed metadata references. ([#18](https://github.com/undefined-oss/pgTest/pull/18))
- *(refactor)* Removed validation if a value is zero using NonZero Struct from standard library ([#20](https://github.com/undefined-oss/pgTest/pull/20))

## [0.1.0](https://github.com/undefined-oss/pgTest/releases/tag/server-v0.1.0) - 2026-09-22

### Added

- release triggered after Release plz PR merged ([#7](https://github.com/undefined-oss/pgTest/pull/7))
- Version 0.1.0 ([#1](https://github.com/undefined-oss/pgTest/pull/1))

### Other

- release v0.1.0 ([#5](https://github.com/undefined-oss/pgTest/pull/5))
- CD Pipelines and trimming final rust binary size ([#2](https://github.com/undefined-oss/pgTest/pull/2))
