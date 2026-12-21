# Changelog

All notable changes to this project are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project uses [Semantic Versioning](https://semver.org/).

The version lives in one place: `__version__` in `mask_data.py`
(`pyproject.toml` reads it from there). Check it with `mask-data --version`.

## [Unreleased]

### Added
- `README.md` with install, usage, config and masking-type docs; used as the package readme.

## [0.1.0] - 2026-12-21

### Added
- Config-driven field masking with DuckDB for csv/txt/parquet and polars for xls/xlsx.
- Deterministic, cross-run masking cache (`--cache-file`).
- `pyproject.toml` packaging with a `mask-data` console script.
- `--version` flag, MIT license, `.gitignore`.
