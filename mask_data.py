#!/usr/bin/env python3
"""
mask_data.py
============
Config-driven field masking using DuckDB. Excel files (.xls / .xlsx) are read and
written with polars; everything else (csv/txt/parquet) is read and written by DuckDB.

pip install duckdb polars fastexcel xlsxwriter pyarrow exrex

USAGE
-----
python mask_data.py --config config.json --output-dir ./masked_output --workers 4

CONFIG SHAPE
------------
A JSON array of file-configs (or {"files": [...]}):

[
  {
    "identifier": "customer",
    "file_name": "path/to/customer.txt",
    "file_ext": "txt",
    "compression": null,
    "read_args":  {"delim": ",", "header": true, "skip": 2},
    "write_args": {"delim": ",", "header": true, "compression": "zst"},
    "schema": {"customer_id": "int", "npwp": "bigint"},
    "columns": [
      {"column_name": "email",      "column_type": "string", "masking_type": "xxxxxx"},
      {"column_name": "first_name", "column_type": "string", "masking_type": "uuid"},
      {"column_name": "npwp",       "column_type": "int",    "masking_type": "number"},
      {"column_name": "deal_id",    "column_type": "string", "masking_type": "regex|[A-Z]{4}_[A-Z]{2}_[0-9]{9}"}
    ]
  }
]

read_args
  - csv/txt : passed to DuckDB read_csv(...) as-is (delim, header, skip, quote, ...).
  - xls/xlsx: "sheet"/"sheet_name", "sheet_id", "header"/"has_header"; any other key
              is passed straight to polars.read_excel (e.g. "infer_schema_length": 0
              to read every column as text and keep leading zeros).
  - parquet : passed to DuckDB read_parquet(...).
write_args
  - csv/txt : DuckDB COPY options (delim, header, quote, compression, ...).
  - parquet : DuckDB COPY options (compression, row_group_size, ...).
  - xls/xlsx: "sheet"/"worksheet" name for the output sheet.
schema
  Column -> type overrides. Applied by read_csv(types=...) for csv/txt and by a CAST
  after loading for every other format.

MASKING TYPES
-------------
- "uuid"          -> deterministic UUID5 derived from the original value.
- "number"        -> deterministic same-length random number.
- "regex|<pat>"   -> deterministic string generated to match the regex.
- anything containing 'x'/'X' (e.g. "xxxxxx", "DEAL_ID_xxxxxxxx")
                  -> template mask: every x/X becomes a random char, every other
                     character is kept literally.
- anything else   -> used as a literal fixed replacement string.

CONSISTENCY
-----------
Masking is deterministic and cached globally, keyed by (masking_type, value), and
the cache is persisted to --cache-file across runs. The same source value masked
with the same masking_type always gives the same output, in any file or run.
"""

__version__ = "0.1.0"

import argparse
import hashlib
import json
import logging
import os
import random
import re
import string
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed

import duckdb
import polars as pl

try:
    import exrex
except ImportError:  # pragma: no cover
    exrex = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("mask_data")

# --------------------------------------------------------------------------- #
# Global, thread-safe, deterministic masking cache
# --------------------------------------------------------------------------- #

_cache_lock = threading.Lock()
_regex_lock = threading.Lock()  # exrex uses the global `random` module
_mask_cache: dict[str, str] = {}

CACHE_KEY_SEP = "\x1f"  # unit separator: never appears in normal data


def _cache_key(masking_type: str, value: str) -> str:
    return f"{masking_type}{CACHE_KEY_SEP}{value}"


def load_cache(path: str) -> None:
    if path and os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            # Entries without the separator come from the old value-only key format
            # and can no longer be matched safely, so they are dropped.
            kept = {k: v for k, v in data.items() if CACHE_KEY_SEP in k}
            if len(kept) != len(data):
                log.warning(f"Ignored {len(data) - len(kept)} old-format cache entries in {path}")
            _mask_cache.update(kept)
            log.info(f"Loaded {len(kept)} cached mask entries from {path}")
        except Exception:
            log.exception(f"Could not load cache file {path}, starting fresh")


def save_cache(path: str) -> None:
    if not path:
        return
    with _cache_lock:
        try:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(_mask_cache, f, ensure_ascii=False)
            os.replace(tmp, path)
            log.info(f"Saved {len(_mask_cache)} mask entries to {path}")
        except Exception:
            log.exception(f"Could not save cache file {path}")


def _seed_from(value: str) -> int:
    return int(hashlib.sha256(value.encode("utf-8")).hexdigest(), 16) % (2**32)


def _mask_uuid(value: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_DNS, value))


def _mask_number(value: str) -> str:
    rnd = random.Random(_seed_from(value))
    digits = "".join(ch for ch in value if ch.isdigit())
    length = max(len(digits) if digits else len(value), 1)
    first = rnd.choice("123456789")
    rest = "".join(rnd.choice("0123456789") for _ in range(length - 1))
    return first + rest


def _mask_template(value: str, template: str) -> str:
    rnd = random.Random(_seed_from(value + "|" + template))
    charset = string.ascii_uppercase + string.digits
    return "".join(
        rnd.choice(charset) if ch.lower() == "x" else ch for ch in template
    )


def _mask_regex(value: str, pattern: str) -> str:
    if exrex is None:
        raise RuntimeError("exrex is required for regex-based masking: pip install exrex")
    seed = _seed_from(value + "|" + pattern)
    # exrex draws from the global `random` module, so seeding it is only
    # deterministic if no other thread touches `random` in between.
    with _regex_lock:
        saved_state = random.getstate()
        random.seed(seed)
        try:
            return exrex.getone(pattern)
        finally:
            random.setstate(saved_state)


def generate_mask(value, masking_type: str):
    """Deterministic, globally-cached masking of a single value."""
    if value is None:
        return None
    value_str = str(value)
    key = _cache_key(masking_type, value_str)

    with _cache_lock:
        cached = _mask_cache.get(key)
    if cached is not None:
        return cached

    if masking_type == "uuid":
        masked = _mask_uuid(value_str)
    elif masking_type == "number":
        masked = _mask_number(value_str)
    elif masking_type.startswith("regex|"):
        masked = _mask_regex(value_str, masking_type.split("|", 1)[1])
    elif "x" in masking_type.lower():
        masked = _mask_template(value_str, masking_type)
    else:
        masked = masking_type  # plain literal replacement

    with _cache_lock:
        masked = _mask_cache.setdefault(key, masked)
    return masked


# --------------------------------------------------------------------------- #
# SQL building from config
# --------------------------------------------------------------------------- #

SCHEMA_TYPE_MAP = {
    "int": "BIGINT",       # BIGINT, not INTEGER: IDs like NPWP/NIK overflow INT32
    "integer": "BIGINT",
    "bigint": "BIGINT",
    "number": "BIGINT",
    "string": "VARCHAR",
    "str": "VARCHAR",
    "text": "VARCHAR",
    "varchar": "VARCHAR",
    "float": "DOUBLE",
    "double": "DOUBLE",
    "decimal": "DOUBLE",
    "bool": "BOOLEAN",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "datetime": "TIMESTAMP",
    "timestamp": "TIMESTAMP",
}

NUMERIC_COLUMN_TYPES = {"int", "integer", "bigint", "number", "float", "double", "decimal"}

TEXT_EXTS = {"csv", "txt", "tsv", "dat"}
EXCEL_EXTS = {"xls", "xlsx"}

WRITE_KEY_MAP = {
    "delim": "DELIMITER",
    "delimiter": "DELIMITER",
    "sep": "DELIMITER",
    "header": "HEADER",
    "compression": "COMPRESSION",
    "quote": "QUOTE",
    "escape": "ESCAPE",
}

COMPRESSION_CANONICAL = {
    "zst": "zstd", "zstd": "zstd",
    "gz": "gzip", "gzip": "gzip",
    "snappy": "snappy", "none": "none", "uncompressed": "uncompressed",
}

COMPRESSION_EXT = {"zstd": "zst", "gzip": "gz"}


def sql_type(t) -> str:
    return SCHEMA_TYPE_MAP.get(str(t).lower(), str(t).upper())


def q_str(value) -> str:
    """SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def q_ident(name) -> str:
    """SQL identifier (column/table name)."""
    return '"' + str(name).replace('"', '""') + '"'


def _sql_value(value) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, list):
        return "[" + ", ".join(_sql_value(v) for v in value) + "]"
    return q_str(value)


def detect_compression(file_name: str, configured):
    lower = file_name.lower()
    if lower.endswith(".gz"):
        return "gzip"
    if lower.endswith(".zst"):
        return "zstd"
    if configured:
        return COMPRESSION_CANONICAL.get(str(configured).lower(), configured)
    return None


def build_read_csv_sql(cfg: dict) -> str:
    """read_csv('file', types={...}, delim=',', ...) built from the config."""
    file_name = cfg["file_name"]
    read_args = dict(cfg.get("read_args") or {})

    compression = detect_compression(file_name, cfg.get("compression"))
    if compression:
        read_args["compression"] = compression

    parts = [q_str(file_name)]
    schema = cfg.get("schema") or {}
    if schema:
        struct = ", ".join(f"{q_str(col)}: {q_str(sql_type(t))}" for col, t in schema.items())
        parts.append(f"types={{{struct}}}")

    for k, v in read_args.items():
        if v is not None:
            parts.append(f"{k}={_sql_value(v)}")
    return f"read_csv({', '.join(parts)})"


def build_read_parquet_sql(cfg: dict) -> str:
    parts = [q_str(cfg["file_name"])]
    for k, v in (cfg.get("read_args") or {}).items():
        if v is not None:
            parts.append(f"{k}={_sql_value(v)}")
    return f"read_parquet({', '.join(parts)})"


def build_copy_options(write_args: dict, fmt: str) -> str:
    opts = [f"FORMAT {fmt}"]
    for k, v in (write_args or {}).items():
        if v is None:
            continue
        opt_name = WRITE_KEY_MAP.get(k.lower(), k.upper())
        if opt_name == "FORMAT":
            continue
        if fmt == "PARQUET" and opt_name in ("DELIMITER", "HEADER", "QUOTE", "ESCAPE"):
            continue  # csv-only options, ignore for parquet
        if opt_name == "COMPRESSION" and isinstance(v, str):
            v = COMPRESSION_CANONICAL.get(v.lower(), v)
        if isinstance(v, bool):
            opts.append(f"{opt_name} {'TRUE' if v else 'FALSE'}")
        elif isinstance(v, (int, float)):
            opts.append(f"{opt_name} {v}")
        else:
            opts.append(f"{opt_name} {q_str(v)}")
    return "(" + ", ".join(opts) + ")"


def build_output_path(cfg: dict, output_dir: str) -> str:
    identifier = cfg["identifier"]
    ext = str(cfg.get("file_ext") or "csv").lstrip(".").lower()
    if ext == "xls":
        ext = "xlsx"  # legacy binary .xls can't be written; output real xlsx
    fname = f"{identifier}_masked.{ext}"
    if ext in TEXT_EXTS:  # parquet/xlsx compress internally, no extra suffix
        compression = (cfg.get("write_args") or {}).get("compression")
        canon = COMPRESSION_CANONICAL.get(str(compression).lower()) if compression else None
        suffix = COMPRESSION_EXT.get(canon)
        if suffix:
            fname += f".{suffix}"
    return os.path.join(output_dir, fname)


def build_mask_query(table: str, src_cols: list, cfg: dict, udf_names: dict) -> str:
    """SELECT <every column, masked ones wrapped in their UDF> FROM table."""
    masked = {c["column_name"]: c for c in cfg.get("columns", [])}
    select_parts = []
    for col, col_type in src_cols:
        ident = q_ident(col)
        if col not in masked:
            select_parts.append(ident)
            continue
        expr = f"{udf_names[col]}(CAST({ident} AS VARCHAR))"
        wanted = str(masked[col].get("column_type", "")).lower()
        if wanted in NUMERIC_COLUMN_TYPES:
            # cast back to the column's real numeric type so output keeps it
            target = col_type if col_type != "VARCHAR" else sql_type(wanted)
            expr = f"TRY_CAST({expr} AS {target})"
        select_parts.append(f"{expr} AS {ident}")
    return f"SELECT {', '.join(select_parts)} FROM {table}"


class _MaskUDF:
    """One-argument callable for a fixed masking_type (DuckDB checks UDF arity)."""

    def __init__(self, masking_type: str):
        self.masking_type = masking_type

    def __call__(self, value):
        return generate_mask(value, self.masking_type)


def register_mask_functions(con, columns_cfg: list) -> dict:
    """Registers one Python UDF per masked column, returns {column_name: udf_name}."""
    func_names = {}
    for i, col in enumerate(columns_cfg):
        safe = re.sub(r"[^0-9a-zA-Z_]", "_", col["column_name"])
        udf_name = f"mask_{safe}_{i}"
        con.create_function(udf_name, _MaskUDF(col["masking_type"]), ["VARCHAR"], "VARCHAR")
        func_names[col["column_name"]] = udf_name
    return func_names


# --------------------------------------------------------------------------- #
# Excel via polars
# --------------------------------------------------------------------------- #

def read_excel_polars(cfg: dict) -> pl.DataFrame:
    kwargs = dict(cfg.get("read_args") or {})
    opts = {}
    for key in ("sheet", "sheet_name"):
        if key in kwargs:
            opts["sheet_name"] = kwargs.pop(key)
    if "sheet_id" in kwargs:
        opts["sheet_id"] = kwargs.pop("sheet_id")
    for key in ("header", "has_header"):
        if key in kwargs:
            opts["has_header"] = bool(kwargs.pop(key))
    for key in ("delim", "delimiter", "sep", "skip", "compression"):  # csv-only, ignore
        kwargs.pop(key, None)
    opts.update(kwargs)
    # calamine (fastexcel) reads both legacy .xls and .xlsx
    return pl.read_excel(cfg["file_name"], engine="calamine", **opts)


def write_excel_polars(df: pl.DataFrame, path: str, cfg: dict) -> None:
    wa = cfg.get("write_args") or {}
    sheet = wa.get("sheet") or wa.get("worksheet") or "Sheet1"
    df.write_excel(path, worksheet=sheet, autofit=True)


# --------------------------------------------------------------------------- #
# Per-file processing
# --------------------------------------------------------------------------- #

def load_source(con, cfg: dict, file_ext: str, table: str) -> None:
    schema = cfg.get("schema") or {}

    if file_ext in EXCEL_EXTS:
        df = read_excel_polars(cfg)
        con.register("excel_df", df)
        con.execute(f"CREATE TABLE {table} AS SELECT * FROM excel_df")
        con.unregister("excel_df")
    elif file_ext == "parquet":
        con.execute(f"CREATE TABLE {table} AS SELECT * FROM {build_read_parquet_sql(cfg)}")
    else:
        # read_csv already applies the schema through types={...}
        con.execute(f"CREATE TABLE {table} AS SELECT * FROM {build_read_csv_sql(cfg)}")
        return

    # Excel/parquet: apply schema overrides after loading
    if schema:
        existing = {r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()}
        for col, t in schema.items():
            if col not in existing:
                log.warning(f"[{cfg.get('identifier')}] schema column {col!r} not in file, skipped")
                continue
            con.execute(
                f"ALTER TABLE {table} ALTER {q_ident(col)} TYPE {sql_type(t)} "
                f"USING TRY_CAST({q_ident(col)} AS {sql_type(t)})"
            )


def process_file(cfg: dict, output_dir: str) -> dict:
    identifier = cfg.get("identifier", "unknown")
    log.info(f"[{identifier}] starting")
    con = None
    try:
        con = duckdb.connect(database=":memory:")
        con.execute("SET threads=1")  # python UDFs run serially per file

        table = "src"
        file_ext = str(cfg.get("file_ext") or os.path.splitext(cfg["file_name"])[1]).lstrip(".").lower()

        load_source(con, cfg, file_ext, table)
        src_cols = [(r[0], r[1]) for r in con.execute(f"DESCRIBE {table}").fetchall()]

        columns_cfg = cfg.get("columns", [])
        present = {c for c, _ in src_cols}
        missing = [c["column_name"] for c in columns_cfg if c["column_name"] not in present]
        if missing:
            log.warning(f"[{identifier}] masked columns not found in file: {missing}")

        udf_names = register_mask_functions(con, columns_cfg)
        query = build_mask_query(table, src_cols, cfg, udf_names)
        log.debug(f"[{identifier}] query: {query}")

        os.makedirs(output_dir, exist_ok=True)
        output_path = build_output_path(cfg, output_dir)

        if file_ext in EXCEL_EXTS:
            if file_ext == "xls":
                log.warning(f"[{identifier}] .xls can't be written, output is .xlsx")
            write_excel_polars(con.execute(query).pl(), output_path, cfg)
        elif file_ext == "parquet":
            opts = build_copy_options(cfg.get("write_args"), "PARQUET")
            con.execute(f"COPY ({query}) TO {q_str(output_path)} {opts}")
        else:
            opts = build_copy_options(cfg.get("write_args"), "CSV")
            con.execute(f"COPY ({query}) TO {q_str(output_path)} {opts}")

        log.info(f"[{identifier}] done -> {output_path}")
        return {"identifier": identifier, "status": "success", "output": output_path}

    except Exception as e:  # noqa: BLE001
        log.exception(f"[{identifier}] failed")
        return {"identifier": identifier, "status": "failed", "error": str(e)}
    finally:
        if con is not None:
            con.close()


# --------------------------------------------------------------------------- #
# Config loading & entrypoint
# --------------------------------------------------------------------------- #

def normalize_config(raw):
    if isinstance(raw, list):
        return raw
    if isinstance(raw, dict):
        for key in ("files", "configs", "tables"):
            if key in raw and isinstance(raw[key], list):
                return raw[key]
        return [raw]
    raise ValueError("Config must be a JSON array of file-configs (or {'files': [...]})")


def main():
    parser = argparse.ArgumentParser(description="Mask fields in files based on a JSON config, using DuckDB.")
    parser.add_argument("--config", required=True, help="Path to the JSON config file")
    parser.add_argument("--output-dir", default="./masked_output", help="Directory to write masked files to")
    parser.add_argument("--workers", type=int, default=4, help="Number of files to process in parallel")
    parser.add_argument("--cache-file", default="mask_cache.json",
                        help="Path to persist the value->mask cache across runs (for cross-run consistency)")
    parser.add_argument("--verbose", action="store_true", help="Log the generated SQL queries")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    args = parser.parse_args()

    if args.verbose:
        log.setLevel(logging.DEBUG)

    load_cache(args.cache_file)

    with open(args.config, "r", encoding="utf-8") as f:
        configs = normalize_config(json.load(f))

    log.info(f"Processing {len(configs)} file(s) with {args.workers} worker(s)")

    results = []
    with ThreadPoolExecutor(max_workers=args.workers) as executor:
        futures = [executor.submit(process_file, cfg, args.output_dir) for cfg in configs]
        for fut in as_completed(futures):
            results.append(fut.result())

    save_cache(args.cache_file)

    log.info("Summary:")
    for r in results:
        log.info(f"  {r}")

    if any(r["status"] == "failed" for r in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
