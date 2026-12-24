# maskingduckdb

Config-driven field masking for CSV, TXT, Parquet and Excel files, built on DuckDB.

You describe each input file and the columns to mask in a JSON config. `mask-data`
reads the files, replaces the sensitive values and writes masked copies to an
output folder. Masking is deterministic: the same value with the same masking type
always becomes the same masked value, across files and across runs. Joins between
masked files still line up.

- **csv / txt / parquet** are read and written by DuckDB.
- **xls / xlsx** are read and written with polars (fastexcel / xlsxwriter).
- Files are processed in parallel (`--workers`).

## Requirements

- Python 3.10 or later

## Installation

```bash
python -m venv .venv
source .venv/bin/activate
pip install .
```

This installs the `mask-data` command. You can also run the script directly:

```bash
pip install duckdb polars fastexcel xlsxwriter pyarrow exrex
python mask_data.py --config config.json
```

## Quick start

1. Copy the sample config and point `file_name` at your own files:

   ```bash
   cp config.sample.json config.json
   ```

2. Run the masking:

   ```bash
   mask-data --config config.json --output-dir ./masked_output --workers 4
   ```

3. Find the masked files in `./masked_output`, named `<identifier>_masked.<ext>`.

`config.json` and `mask_cache.json` are listed in `.gitignore`, because both can
hold real data.

## Command-line options

| Option | Default | Description |
| --- | --- | --- |
| `--config` | (required) | Path to the JSON config file. |
| `--output-dir` | `./masked_output` | Folder for the masked files. |
| `--workers` | `4` | Number of files processed in parallel. |
| `--cache-file` | `mask_cache.json` | File that stores the value → mask cache between runs. |
| `--verbose` | off | Log the generated SQL queries. |
| `--version` | | Print the version and exit. |

The command exits with status 1 if any file fails. A summary of every file is
logged at the end.

## Config format

The config is a JSON array of file entries. An object with a `files` key holding
that array also works.

```json
[
  {
    "identifier": "customer",
    "file_name": "input/customer.txt",
    "file_ext": "txt",
    "compression": null,
    "read_args":  {"delim": ",", "header": true, "skip": 2},
    "write_args": {"delim": ",", "header": true, "compression": "zst"},
    "schema": {"customer_id": "int", "npwp": "bigint"},
    "columns": [
      {"column_name": "email",      "column_type": "string", "masking_type": "xxxxxx"},
      {"column_name": "first_name", "column_type": "string", "masking_type": "uuid"},
      {"column_name": "npwp",       "column_type": "int",    "masking_type": "number"},
      {"column_name": "deal_id",    "column_type": "string", "masking_type": "regex|DEAL_[A-Z]{2}_[0-9]{9}"}
    ]
  }
]
```

| Field | Description |
| --- | --- |
| `identifier` | Name of the entry. Also used for the output file name. |
| `file_name` | Path to the input file. |
| `file_ext` | `csv`, `txt`, `parquet`, `xls` or `xlsx`. Taken from `file_name` when left out. |
| `compression` | Input compression for csv/txt. `.gz` and `.zst` files are detected from the name. |
| `read_args` | Options for reading the file (see below). |
| `write_args` | Options for writing the file (see below). |
| `schema` | Column → type overrides. |
| `columns` | The columns to mask, each with a `masking_type`. |

### `read_args`

- **csv / txt**: passed as-is to DuckDB `read_csv(...)` (`delim`, `header`, `skip`, `quote`, ...).
- **xls / xlsx**: `sheet` / `sheet_name`, `sheet_id`, `header` / `has_header`. Any other key
  goes straight to `polars.read_excel`. For example, `"infer_schema_length": 0` reads every
  column as text and keeps leading zeros.
- **parquet**: passed to DuckDB `read_parquet(...)`.

### `write_args`

- **csv / txt**: DuckDB `COPY` options (`delim`, `header`, `quote`, `escape`, `compression`, ...).
  With `zst`/`zstd` or `gz`/`gzip` compression, the output file gets a `.zst` or `.gz` suffix.
- **parquet**: DuckDB `COPY` options (`compression`, `row_group_size`, ...). CSV-only options are ignored.
- **xls / xlsx**: `sheet` / `worksheet` sets the output sheet name. Legacy `.xls` input is
  written as `.xlsx`.

### `schema`

For csv/txt the types are applied through `read_csv(types=...)`. For every other
format they are applied with a `CAST` after loading.

## Masking types

| `masking_type` | Result |
| --- | --- |
| `uuid` | A UUID5 derived from the original value. |
| `number` | A random number with the same length as the original. |
| `regex\|<pattern>` | A string that matches the regex, e.g. `regex\|08[0-9]{10}`. Needs `exrex`. |
| Contains `x` or `X` (e.g. `xxxxxx`, `DEAL_ID_xxxxxxxx`) | Template: each `x`/`X` becomes a random character, every other character is kept. |
| Anything else | Used as a fixed replacement string. |

Numeric columns masked with `number` are cast back to their original type, so the
output keeps its column types.

## Consistency and the cache

Each masked value is seeded from the original value, so results are reproducible.
Masks are also stored in a cache keyed by `(masking_type, value)` and saved to
`--cache-file` at the end of each run. Keep that file to get the same masks in
later runs.

The cache maps real values to their masks. Treat it as sensitive data and do not
commit or share it.

## Versioning

The version is set in one place, `__version__` in `mask_data.py`. Changes are
recorded in [CHANGELOG.md](CHANGELOG.md).

## Support

If this tool is useful to you, you can support its development on
[Saweria](https://saweria.co/virdiggg).

## License

MIT. See [LICENSE](LICENSE).
