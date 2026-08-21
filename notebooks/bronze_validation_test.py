# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Objetivo y alcance
# MAGIC %md
# MAGIC # Reproducible random validation and profiling for bronze tables
# MAGIC
# MAGIC This notebook generates both general and targeted validations over the tables in a bronze namespace, focused on a configurable time range.
# MAGIC
# MAGIC What it does:
# MAGIC * parameterizes the base namespace/path at the beginning so the same logic can be reused with other folders or spaces
# MAGIC * iterates through the tables available in the source namespace
# MAGIC * runs general validations by table
# MAGIC * reproducibly selects random periods and random columns for targeted validations
# MAGIC * consolidates all results into a single file output with enough metadata to compare future runs
# MAGIC
# MAGIC Notes:
# MAGIC * The process is designed for the January 2024 to July 2026 period by default, but the range is configurable.
# MAGIC * Randomness is controlled through a seed (`random_seed`), and all sampling decisions are recorded in the output itself.
# MAGIC * The final output is written as a single JSON Lines file to support traceability and comparisons across executions.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Parámetros de ejecución
from datetime import datetime, timezone
import random
import hashlib

# Reusable widgets to change base namespaces/paths and repeat comparisons across other folders
try:
    dbutils.widgets.removeAll()
except Exception:
    pass

widget_defaults = {
    "source_namespace": "insightsops_bronze.sales",
    "comparison_namespace": "",
    "comparison_label": "baseline",
    "table_name_contains": "",
    "start_date": "2024-01-01",
    "end_date": "2026-07-31",
    "random_seed": "20240821",
    "sample_tables": "0",
    "random_months_per_table": "2",
    "random_quarters_per_table": "2",
    "random_columns_per_type": "3",
    "output_table_fqn": "insightsops_sandbox.jorge_merlo.bronze_validation_conglomerate_runs",
    "output_table_mode": "append",
    "output_json_path": "/Volumes/insightsops_sandbox/jorge_merlo/market_basket_output/bronze_validation_conglomerate_{run_id}.json"
}

for key, value in widget_defaults.items():
    dbutils.widgets.text(key, value)

SOURCE_NAMESPACE = dbutils.widgets.get("source_namespace").strip()
COMPARISON_NAMESPACE = dbutils.widgets.get("comparison_namespace").strip()
COMPARISON_LABEL = dbutils.widgets.get("comparison_label").strip() or "baseline"
TABLE_NAME_CONTAINS = dbutils.widgets.get("table_name_contains").strip()
START_DATE = dbutils.widgets.get("start_date").strip()
END_DATE = dbutils.widgets.get("end_date").strip()
RANDOM_SEED = int(dbutils.widgets.get("random_seed"))
SAMPLE_TABLES = int(dbutils.widgets.get("sample_tables"))
RANDOM_MONTHS_PER_TABLE = int(dbutils.widgets.get("random_months_per_table"))
RANDOM_QUARTERS_PER_TABLE = int(dbutils.widgets.get("random_quarters_per_table"))
RANDOM_COLUMNS_PER_TYPE = int(dbutils.widgets.get("random_columns_per_type"))
OUTPUT_TABLE_FQN = dbutils.widgets.get("output_table_fqn").strip()
OUTPUT_TABLE_MODE = dbutils.widgets.get("output_table_mode").strip().lower() or "append"
OUTPUT_JSON_PATH_TEMPLATE = dbutils.widgets.get("output_json_path").strip()

rng = random.Random(RANDOM_SEED)
run_ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
run_fingerprint = hashlib.md5(
    f"{SOURCE_NAMESPACE}|{COMPARISON_NAMESPACE}|{COMPARISON_LABEL}|{START_DATE}|{END_DATE}|{RANDOM_SEED}".encode("utf-8")
).hexdigest()[:12]
RUN_ID = f"{COMPARISON_LABEL}_{run_fingerprint}_{run_ts_utc.replace(':', '').replace('-', '')}"
OUTPUT_JSON_PATH = OUTPUT_JSON_PATH_TEMPLATE.format(
    run_id=RUN_ID,
    comparison_label=COMPARISON_LABEL,
    source_namespace=SOURCE_NAMESPACE.replace('.', '_')
)

config_snapshot = {
    "run_id": RUN_ID,
    "run_ts_utc": run_ts_utc,
    "source_namespace": SOURCE_NAMESPACE,
    "comparison_namespace": COMPARISON_NAMESPACE,
    "comparison_label": COMPARISON_LABEL,
    "table_name_contains": TABLE_NAME_CONTAINS,
    "start_date": START_DATE,
    "end_date": END_DATE,
    "random_seed": RANDOM_SEED,
    "sample_tables": SAMPLE_TABLES,
    "random_months_per_table": RANDOM_MONTHS_PER_TABLE,
    "random_quarters_per_table": RANDOM_QUARTERS_PER_TABLE,
    "random_columns_per_type": RANDOM_COLUMNS_PER_TYPE,
    "output_table_fqn": OUTPUT_TABLE_FQN,
    "output_table_mode": OUTPUT_TABLE_MODE,
    "output_json_path": OUTPUT_JSON_PATH
}

print(config_snapshot)


# COMMAND ----------

# DBTITLE 1,Funciones auxiliares
import json
import math
import calendar
from decimal import Decimal
from datetime import date, timedelta, datetime
from typing import Any, Dict, List, Optional

from pyspark.sql.types import (
    ArrayType,
    BinaryType,
    BooleanType,
    ByteType,
    DateType,
    DayTimeIntervalType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    ShortType,
    StringType,
    StructType,
    TimestampType,
)

# Column type groupings used to decide which validations apply to each sampled column.
NUMERIC_TYPES = (ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType)
DATE_TYPES = (DateType, TimestampType)
STRING_TYPES = (StringType,)
BOOLEAN_TYPES = (BooleanType,)
UNSUPPORTED_COMPLEX_TYPES = (ArrayType, MapType, StructType, BinaryType, DayTimeIntervalType)


def quote_identifier(identifier: str) -> str:
    """Safely quote a dotted SQL identifier such as catalog.schema.table."""
    return ".".join(f"`{part}`" for part in identifier.split(".") if part)


def qualified_table_name(namespace: str, table_name: str) -> str:
    """Build the fully-qualified quoted table name used in generated SQL."""
    return f"{quote_identifier(namespace)}.{quote_identifier(table_name)}"


def sql_literal(value: str) -> str:
    """Escape single quotes before inserting a string into a SQL literal."""
    return value.replace("'", "''")


def parse_iso_date(value: str) -> date:
    """Convert an ISO yyyy-mm-dd string into a Python date object."""
    return date.fromisoformat(value)


def month_end(dt: date) -> date:
    """Return the last calendar day for the month of the provided date."""
    return date(dt.year, dt.month, calendar.monthrange(dt.year, dt.month)[1])


def quarter_label(dt: date) -> str:
    """Return a standard year-quarter label such as 2025-Q2."""
    quarter = ((dt.month - 1) // 3) + 1
    return f"{dt.year}-Q{quarter}"


def quarter_start_end(dt: date):
    """Return the first and last day of the quarter for the provided date."""
    quarter = ((dt.month - 1) // 3) + 1
    start_month = ((quarter - 1) * 3) + 1
    start_dt = date(dt.year, start_month, 1)
    end_month = start_month + 2
    end_dt = date(dt.year, end_month, calendar.monthrange(dt.year, end_month)[1])
    return start_dt, end_dt


def normalize_scalar(value: Any):
    """Convert Spark-returned scalar values into JSON-safe Python primitives."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    return value


def rows_from_sql(sql_text: str) -> List[Dict[str, Any]]:
    """Execute SQL and return collected rows as normalized dictionaries."""
    return [
        {key: normalize_scalar(value) for key, value in row.asDict(recursive=True).items()}
        for row in spark.sql(sql_text).collect()
    ]


def append_record(records: List[Dict[str, Any]], **kwargs):
    """Append a standardized output record so every metric shares the same metadata shape."""
    base_record = {
        "run_id": RUN_ID,
        "run_ts_utc": run_ts_utc,
        "source_namespace": SOURCE_NAMESPACE,
        "comparison_namespace": COMPARISON_NAMESPACE,
        "comparison_label": COMPARISON_LABEL,
        "start_date": START_DATE,
        "end_date": END_DATE,
        "random_seed": RANDOM_SEED,
        "record_type": None,
        "table_name": None,
        "date_column": None,
        "period_granularity": None,
        "period_key": None,
        "period_start": None,
        "period_end": None,
        "column_name": None,
        "column_data_type": None,
        "validation_scope": None,
        "validation_name": None,
        "metric_name": None,
        "metric_value_double": None,
        "metric_value_string": None,
        "metric_value_json": None,
        "sample_rank": None,
        "notes": None,
    }
    base_record.update(kwargs)
    records.append(base_record)


def pick_sample(values: List[Any], size: int, randomizer: random.Random) -> List[Any]:
    """Pick a reproducible ordered sample while preserving deterministic selection by seed."""
    ordered = list(values)
    if size <= 0 or len(ordered) <= size:
        return ordered
    indexes = sorted(randomizer.sample(range(len(ordered)), size))
    return [ordered[idx] for idx in indexes]


def classify_columns(schema) -> Dict[str, List[Dict[str, str]]]:
    """Split schema fields by validation-friendly data type families."""
    classified = {
        "date": [],
        "numeric": [],
        "string": [],
        "boolean": [],
        "other_scalar": [],
        "unsupported": [],
    }

    for field in schema.fields:
        dtype = field.dataType
        column_info = {
            "name": field.name,
            "type": dtype.simpleString(),
        }
        if isinstance(dtype, DATE_TYPES):
            classified["date"].append(column_info)
        elif isinstance(dtype, NUMERIC_TYPES):
            classified["numeric"].append(column_info)
        elif isinstance(dtype, STRING_TYPES):
            classified["string"].append(column_info)
        elif isinstance(dtype, BOOLEAN_TYPES):
            classified["boolean"].append(column_info)
        elif isinstance(dtype, UNSUPPORTED_COMPLEX_TYPES):
            classified["unsupported"].append(column_info)
        else:
            classified["other_scalar"].append(column_info)
    return classified


def format_seconds(seconds: Optional[float]) -> str:
    """Render elapsed or remaining seconds in a compact human-readable format."""
    if seconds is None or math.isinf(seconds) or math.isnan(seconds):
        return "unknown"

    whole_seconds = max(0, int(round(seconds)))
    hours, remainder = divmod(whole_seconds, 3600)
    minutes, secs = divmod(remainder, 60)

    if hours > 0:
        return f"{hours}h {minutes}m {secs}s"
    if minutes > 0:
        return f"{minutes}m {secs}s"
    return f"{secs}s"


def estimate_remaining_seconds(processed_units: int, total_units: int, elapsed_seconds: float) -> Optional[float]:
    """Estimate remaining runtime from completed work units and elapsed time."""
    if processed_units <= 0 or total_units <= 0:
        return None
    average_seconds_per_unit = elapsed_seconds / processed_units
    remaining_units = max(total_units - processed_units, 0)
    return average_seconds_per_unit * remaining_units


def log_progress(message: str, processed_units: int, total_units: int, elapsed_seconds: float):
    """Print a progress line with percentage complete, elapsed time, and ETA."""
    completion_pct = (processed_units / total_units * 100.0) if total_units else 0.0
    remaining_seconds = estimate_remaining_seconds(processed_units, total_units, elapsed_seconds)
    print(
        f"[{completion_pct:6.2f}%] {message} | "
        f"elapsed={format_seconds(elapsed_seconds)} | "
        f"remaining~{format_seconds(remaining_seconds)}"
    )


def write_single_json_file(df, output_file_path: str):
    """Write the consolidated result set as one JSON Lines file inside a Unity Catalog volume."""
    import os

    if not output_file_path.startswith("/Volumes/"):
        raise ValueError("output_json_path must point to a Unity Catalog volume, for example /Volumes/catalog/schema/volume/file.json")

    parent_path, _ = output_file_path.rsplit("/", 1)
    os.makedirs(parent_path, exist_ok=True)

    # The consolidated result set is small enough to serialize once on the driver,
    # which avoids DBUtils file-system operations that can be restricted on serverless.
    df.toPandas().to_json(output_file_path, orient="records", lines=True, force_ascii=False)
    return output_file_path


def write_results_table(df, output_table_fqn: str, output_table_mode: str = "append"):
    """Persist the consolidated result set to a Unity Catalog table for later SQL-based comparisons."""
    if output_table_mode not in {"append", "overwrite"}:
        raise ValueError("output_table_mode must be either 'append' or 'overwrite'")

    df.write.mode(output_table_mode).saveAsTable(output_table_fqn)
    return output_table_fqn


# COMMAND ----------

# DBTITLE 1,Step 1 - Discover candidate tables
from time import perf_counter

# Step 1: initialize the run metadata and discover the candidate tables.
execution_start_perf = perf_counter()
records: List[Dict[str, Any]] = []

append_record(
    records,
    record_type="run_metadata",
    validation_scope="run",
    validation_name="config_snapshot",
    metric_name="config_snapshot",
    metric_value_json=json.dumps(config_snapshot, ensure_ascii=False, sort_keys=True),
)

print(f"Starting validation run {RUN_ID}")
print(f"Source namespace: {SOURCE_NAMESPACE}")
print(f"Date range: {START_DATE} to {END_DATE}")
print("Step 1/4 - Discovering candidate tables...")

namespace_tables = rows_from_sql(f"SHOW TABLES IN {quote_identifier(SOURCE_NAMESPACE)}")
namespace_tables = [row for row in namespace_tables if not row.get("isTemporary")]

if TABLE_NAME_CONTAINS:
    namespace_tables = [row for row in namespace_tables if TABLE_NAME_CONTAINS.lower() in row["tableName"].lower()]

namespace_tables = sorted(namespace_tables, key=lambda x: x["tableName"])

if SAMPLE_TABLES > 0:
    namespace_tables = pick_sample(namespace_tables, SAMPLE_TABLES, rng)

append_record(
    records,
    record_type="run_metadata",
    validation_scope="discovery",
    validation_name="tables_selected",
    metric_name="table_count",
    metric_value_double=float(len(namespace_tables)),
    metric_value_json=json.dumps([row["tableName"] for row in namespace_tables], ensure_ascii=False),
)

if not namespace_tables:
    raise ValueError(f"No tables were found in {SOURCE_NAMESPACE} with the current filter")

print(f"Discovered {len(namespace_tables)} table(s) to validate.")
print("Step 1/4 complete. Run the next cell to build the reproducible validation plan.")

# COMMAND ----------

# DBTITLE 1,Step 2 - Build validation plan
print("Step 2/4 - Building the reproducible validation plan...")

# Pre-build the plan so progress and ETA can be estimated before heavy validation starts.
table_plans: List[Dict[str, Any]] = []
for table_rank, table_row in enumerate(namespace_tables, start=1):
    table_name = table_row["tableName"]
    full_table_name = qualified_table_name(SOURCE_NAMESPACE, table_name)
    schema = spark.table(full_table_name).schema
    classified = classify_columns(schema)

    date_candidates = sorted(classified["date"], key=lambda x: x["name"])
    numeric_candidates = sorted(classified["numeric"], key=lambda x: x["name"])
    string_candidates = sorted(classified["string"], key=lambda x: x["name"])
    boolean_candidates = sorted(classified["boolean"], key=lambda x: x["name"])
    other_scalar_candidates = sorted(classified["other_scalar"], key=lambda x: x["name"])

    selected_date_column = rng.choice(date_candidates)["name"] if date_candidates else None

    sampled_numeric_columns = pick_sample(numeric_candidates, RANDOM_COLUMNS_PER_TYPE, rng)
    if table_name.lower() == "salestransactions":
        pinned_numeric_names = ["Quantity", "NetAmount"]
        pinned_numeric_columns = [
            column_info
            for column_info in numeric_candidates
            if column_info["name"] in pinned_numeric_names
        ]
        remaining_numeric_candidates = [
            column_info
            for column_info in numeric_candidates
            if column_info["name"] not in pinned_numeric_names
        ]
        sampled_numeric_columns = pinned_numeric_columns + pick_sample(remaining_numeric_candidates, 3, rng)

    sampled_string_columns = pick_sample(string_candidates, RANDOM_COLUMNS_PER_TYPE, rng)
    sampled_boolean_columns = pick_sample(boolean_candidates, RANDOM_COLUMNS_PER_TYPE, rng)
    sampled_other_scalar_columns = pick_sample(other_scalar_candidates, RANDOM_COLUMNS_PER_TYPE, rng)
    sampled_columns = sampled_numeric_columns + sampled_string_columns + sampled_boolean_columns + sampled_other_scalar_columns

    table_plans.append(
        {
            "table_rank": table_rank,
            "table_name": table_name,
            "full_table_name": full_table_name,
            "schema": schema,
            "classified": classified,
            "selected_date_column": selected_date_column,
            "numeric_candidates": numeric_candidates,
            "string_candidates": string_candidates,
            "boolean_candidates": boolean_candidates,
            "other_scalar_candidates": other_scalar_candidates,
            "sampled_numeric_columns": sampled_numeric_columns,
            "sampled_string_columns": sampled_string_columns,
            "sampled_boolean_columns": sampled_boolean_columns,
            "sampled_other_scalar_columns": sampled_other_scalar_columns,
            "sampled_columns": sampled_columns,
        }
    )

    print(
        f"Planned table {table_rank}/{len(namespace_tables)}: {table_name} | "
        f"date_column={selected_date_column or 'none'} | sampled_columns={len(sampled_columns)}"
        f" | sampled_numeric={[col['name'] for col in sampled_numeric_columns]}"
    )

total_column_units = sum(len(plan["sampled_columns"]) for plan in table_plans)
total_work_units = max(len(table_plans) + total_column_units, 1)
processed_work_units = 0

print(
    f"Step 2/4 complete. Prepared {len(table_plans)} table plan(s) and "
    f"{total_column_units} sampled column(s)."
)
print("Run the next cell to execute the validations.")

# COMMAND ----------

# DBTITLE 1,Step 3 - Run validations
print(
    f"Step 3/4 - Running validations on {len(table_plans)} table(s) and "
    f"{total_column_units} sampled column(s)..."
)

for plan in table_plans:
    table_rank = plan["table_rank"]
    table_name = plan["table_name"]
    full_table_name = plan["full_table_name"]
    schema = plan["schema"]
    classified = plan["classified"]
    selected_date_column = plan["selected_date_column"]
    numeric_candidates = plan["numeric_candidates"]
    string_candidates = plan["string_candidates"]
    boolean_candidates = plan["boolean_candidates"]
    other_scalar_candidates = plan["other_scalar_candidates"]
    sampled_numeric_columns = plan["sampled_numeric_columns"]
    sampled_columns = plan["sampled_columns"]

    log_progress(
        message=(
            f"Table {table_rank}/{len(table_plans)} - profiling {table_name} "
            f"(sampled_columns={len(sampled_columns)})"
        ),
        processed_units=processed_work_units,
        total_units=total_work_units,
        elapsed_seconds=perf_counter() - execution_start_perf,
    )

    append_record(
        records,
        record_type="sampling_plan",
        table_name=table_name,
        date_column=selected_date_column,
        validation_scope="plan",
        validation_name="table_plan",
        metric_name="table_plan",
        metric_value_json=json.dumps(
            {
                "table_rank": table_rank,
                "selected_date_column": selected_date_column,
                "sampled_numeric_columns": plan["sampled_numeric_columns"],
                "sampled_string_columns": plan["sampled_string_columns"],
                "sampled_boolean_columns": plan["sampled_boolean_columns"],
                "sampled_other_scalar_columns": plan["sampled_other_scalar_columns"],
                "unsupported_columns": classified["unsupported"],
            },
            ensure_ascii=False,
            sort_keys=True,
        ),
        sample_rank=table_rank,
    )

    append_record(
        records,
        record_type="validation_metric",
        table_name=table_name,
        date_column=selected_date_column,
        validation_scope="general",
        validation_name="schema_overview",
        metric_name="column_count",
        metric_value_double=float(len(schema.fields)),
        metric_value_json=json.dumps(
            {
                "numeric_count": len(numeric_candidates),
                "string_count": len(string_candidates),
                "boolean_count": len(boolean_candidates),
                "date_count": len(plan["classified"]["date"]),
                "other_scalar_count": len(other_scalar_candidates),
                "unsupported_count": len(classified["unsupported"]),
            },
            ensure_ascii=False,
            sort_keys=True,
        ),
    )

    where_clause = "1=1"
    if selected_date_column:
        where_clause = (
            f"CAST({quote_identifier(selected_date_column)} AS DATE) >= DATE('{sql_literal(START_DATE)}') "
            f"AND CAST({quote_identifier(selected_date_column)} AS DATE) <= DATE('{sql_literal(END_DATE)}')"
        )

    total_rows_query = f"""
        SELECT COUNT(*) AS total_rows
        FROM {full_table_name}
        WHERE {where_clause}
    """
    distinct_rows_query = f"""
        SELECT COUNT(*) AS distinct_rows
        FROM (
            SELECT DISTINCT *
            FROM {full_table_name}
            WHERE {where_clause}
        ) distinct_scope
    """
    general_stats = rows_from_sql(total_rows_query)[0]
    distinct_stats = rows_from_sql(distinct_rows_query)[0]

    append_record(
        records,
        record_type="validation_metric",
        table_name=table_name,
        date_column=selected_date_column,
        validation_scope="general",
        validation_name="table_level",
        metric_name="total_rows",
        metric_value_double=float(general_stats["total_rows"] or 0),
    )
    append_record(
        records,
        record_type="validation_metric",
        table_name=table_name,
        date_column=selected_date_column,
        validation_scope="general",
        validation_name="table_level",
        metric_name="distinct_rows",
        metric_value_double=float(distinct_stats["distinct_rows"] or 0),
    )

    sampled_months = []
    sampled_quarters = []

    if selected_date_column:
        print(f"  Running temporal validations for {table_name} using date column {selected_date_column}...")
        month_query = f"""
            SELECT
                CAST(date_trunc('MONTH', CAST({quote_identifier(selected_date_column)} AS TIMESTAMP)) AS DATE) AS period_start,
                COUNT(*) AS row_count
            FROM {full_table_name}
            WHERE {where_clause}
            GROUP BY 1
            ORDER BY 1
        """
        month_rows = rows_from_sql(month_query)
        sampled_months = pick_sample(month_rows, RANDOM_MONTHS_PER_TABLE, rng)

        for row in month_rows:
            period_start = parse_iso_date(row["period_start"])
            append_record(
                records,
                record_type="validation_metric",
                table_name=table_name,
                date_column=selected_date_column,
                period_granularity="month",
                period_key=period_start.strftime("%Y-%m"),
                period_start=period_start.isoformat(),
                period_end=month_end(period_start).isoformat(),
                validation_scope="general",
                validation_name="row_count_by_month",
                metric_name="row_count",
                metric_value_double=float(row["row_count"] or 0),
            )

        quarter_query = f"""
            SELECT
                CAST(date_trunc('QUARTER', CAST({quote_identifier(selected_date_column)} AS TIMESTAMP)) AS DATE) AS period_start,
                COUNT(*) AS row_count
            FROM {full_table_name}
            WHERE {where_clause}
            GROUP BY 1
            ORDER BY 1
        """
        quarter_rows = rows_from_sql(quarter_query)
        sampled_quarters = pick_sample(quarter_rows, RANDOM_QUARTERS_PER_TABLE, rng)

        for row in quarter_rows:
            period_start = parse_iso_date(row["period_start"])
            q_start, q_end = quarter_start_end(period_start)
            append_record(
                records,
                record_type="validation_metric",
                table_name=table_name,
                date_column=selected_date_column,
                period_granularity="quarter",
                period_key=quarter_label(period_start),
                period_start=q_start.isoformat(),
                period_end=q_end.isoformat(),
                validation_scope="general",
                validation_name="row_count_by_quarter",
                metric_name="row_count",
                metric_value_double=float(row["row_count"] or 0),
            )

        append_record(
            records,
            record_type="sampling_plan",
            table_name=table_name,
            date_column=selected_date_column,
            validation_scope="plan",
            validation_name="sampled_periods",
            metric_name="sampled_periods",
            metric_value_json=json.dumps(
                {
                    "sampled_months": sampled_months,
                    "sampled_quarters": sampled_quarters,
                },
                ensure_ascii=False,
                sort_keys=True,
            ),
        )
    else:
        print(f"  Skipping temporal validations for {table_name} because no date/timestamp column was sampled.")
        append_record(
            records,
            record_type="sampling_plan",
            table_name=table_name,
            validation_scope="plan",
            validation_name="temporal_scope_skipped",
            metric_name="reason",
            metric_value_string="No date/timestamp column available for temporal scoping",
        )

    processed_work_units += 1

    for sample_rank, column_info in enumerate(sampled_columns, start=1):
        column_name = column_info["name"]
        column_type = column_info["type"]

        log_progress(
            message=(
                f"Table {table_rank}/{len(table_plans)} - column {sample_rank}/{len(sampled_columns)} "
                f"({table_name}.{column_name})"
            ),
            processed_units=processed_work_units,
            total_units=total_work_units,
            elapsed_seconds=perf_counter() - execution_start_perf,
        )

        base_column_query = f"""
            SELECT
                COUNT(*) AS row_count,
                COUNT({quote_identifier(column_name)}) AS non_null_count,
                SUM(CASE WHEN {quote_identifier(column_name)} IS NULL THEN 1 ELSE 0 END) AS null_count,
                COUNT(DISTINCT {quote_identifier(column_name)}) AS distinct_count
            FROM {full_table_name}
            WHERE {where_clause}
        """
        base_column_stats = rows_from_sql(base_column_query)[0]
        row_count = float(base_column_stats["row_count"] or 0)
        null_count = float(base_column_stats["null_count"] or 0)
        null_ratio = (null_count / row_count) if row_count else None

        append_record(
            records,
            record_type="validation_metric",
            table_name=table_name,
            date_column=selected_date_column,
            column_name=column_name,
            column_data_type=column_type,
            validation_scope="column_general",
            validation_name="column_profile",
            metric_name="distinct_count",
            metric_value_double=float(base_column_stats["distinct_count"] or 0),
            sample_rank=sample_rank,
        )
        append_record(
            records,
            record_type="validation_metric",
            table_name=table_name,
            date_column=selected_date_column,
            column_name=column_name,
            column_data_type=column_type,
            validation_scope="column_general",
            validation_name="column_profile",
            metric_name="null_count",
            metric_value_double=null_count,
            sample_rank=sample_rank,
        )
        append_record(
            records,
            record_type="validation_metric",
            table_name=table_name,
            date_column=selected_date_column,
            column_name=column_name,
            column_data_type=column_type,
            validation_scope="column_general",
            validation_name="column_profile",
            metric_name="null_ratio",
            metric_value_double=float(null_ratio) if null_ratio is not None else None,
            sample_rank=sample_rank,
        )

        if column_info in sampled_numeric_columns:
            numeric_query = f"""
                SELECT
                    SUM({quote_identifier(column_name)}) AS metric_sum,
                    AVG({quote_identifier(column_name)}) AS metric_avg,
                    MIN({quote_identifier(column_name)}) AS metric_min,
                    MAX({quote_identifier(column_name)}) AS metric_max
                FROM {full_table_name}
                WHERE {where_clause}
            """
            numeric_stats = rows_from_sql(numeric_query)[0]
            for metric_name in ["metric_sum", "metric_avg", "metric_min", "metric_max"]:
                append_record(
                    records,
                    record_type="validation_metric",
                    table_name=table_name,
                    date_column=selected_date_column,
                    column_name=column_name,
                    column_data_type=column_type,
                    validation_scope="column_general",
                    validation_name="numeric_profile",
                    metric_name=metric_name,
                    metric_value_double=float(numeric_stats[metric_name]) if numeric_stats[metric_name] is not None else None,
                    sample_rank=sample_rank,
                )

        for sampled_month_rank, month_row in enumerate(sampled_months, start=1):
            period_start = parse_iso_date(month_row["period_start"])
            period_end = month_end(period_start)
            month_where_clause = (
                f"CAST({quote_identifier(selected_date_column)} AS DATE) >= DATE('{period_start.isoformat()}') "
                f"AND CAST({quote_identifier(selected_date_column)} AS DATE) <= DATE('{period_end.isoformat()}')"
            )
            month_column_query = f"""
                SELECT
                    COUNT(*) AS row_count,
                    COUNT({quote_identifier(column_name)}) AS non_null_count,
                    SUM(CASE WHEN {quote_identifier(column_name)} IS NULL THEN 1 ELSE 0 END) AS null_count,
                    COUNT(DISTINCT {quote_identifier(column_name)}) AS distinct_count
                FROM {full_table_name}
                WHERE {month_where_clause}
            """
            month_column_stats = rows_from_sql(month_column_query)[0]
            month_row_count = float(month_column_stats["row_count"] or 0)
            month_null_count = float(month_column_stats["null_count"] or 0)
            month_null_ratio = (month_null_count / month_row_count) if month_row_count else None

            append_record(
                records,
                record_type="validation_metric",
                table_name=table_name,
                date_column=selected_date_column,
                period_granularity="month",
                period_key=period_start.strftime("%Y-%m"),
                period_start=period_start.isoformat(),
                period_end=period_end.isoformat(),
                column_name=column_name,
                column_data_type=column_type,
                validation_scope="column_random_month",
                validation_name="column_profile_in_random_month",
                metric_name="distinct_count",
                metric_value_double=float(month_column_stats["distinct_count"] or 0),
                sample_rank=sampled_month_rank,
            )
            append_record(
                records,
                record_type="validation_metric",
                table_name=table_name,
                date_column=selected_date_column,
                period_granularity="month",
                period_key=period_start.strftime("%Y-%m"),
                period_start=period_start.isoformat(),
                period_end=period_end.isoformat(),
                column_name=column_name,
                column_data_type=column_type,
                validation_scope="column_random_month",
                validation_name="column_profile_in_random_month",
                metric_name="null_ratio",
                metric_value_double=float(month_null_ratio) if month_null_ratio is not None else None,
                sample_rank=sampled_month_rank,
            )

            if column_info in sampled_numeric_columns:
                month_numeric_query = f"""
                    SELECT
                        SUM({quote_identifier(column_name)}) AS metric_sum,
                        AVG({quote_identifier(column_name)}) AS metric_avg
                    FROM {full_table_name}
                    WHERE {month_where_clause}
                """
                month_numeric_stats = rows_from_sql(month_numeric_query)[0]
                for metric_name in ["metric_sum", "metric_avg"]:
                    append_record(
                        records,
                        record_type="validation_metric",
                        table_name=table_name,
                        date_column=selected_date_column,
                        period_granularity="month",
                        period_key=period_start.strftime("%Y-%m"),
                        period_start=period_start.isoformat(),
                        period_end=period_end.isoformat(),
                        column_name=column_name,
                        column_data_type=column_type,
                        validation_scope="column_random_month",
                        validation_name="numeric_profile_in_random_month",
                        metric_name=metric_name,
                        metric_value_double=float(month_numeric_stats[metric_name]) if month_numeric_stats[metric_name] is not None else None,
                        sample_rank=sampled_month_rank,
                    )

        processed_work_units += 1

    print(f"Completed table {table_rank}/{len(table_plans)}: {table_name}")

print("Step 3/4 complete. Run the next cell to persist the outputs and display the summary.")

# COMMAND ----------

# DBTITLE 1,Step 4 - Persist outputs and summarize
print("Step 4/4 - Persisting outputs and displaying the summary...")

# Explicit schema required: several optional fields are None in every record,
# which prevents Spark Connect from inferring their types automatically.
from pyspark.sql.types import StructField

RESULT_SCHEMA = StructType([
    StructField("run_id",               StringType(), True),
    StructField("run_ts_utc",           StringType(), True),
    StructField("source_namespace",     StringType(), True),
    StructField("comparison_namespace", StringType(), True),
    StructField("comparison_label",     StringType(), True),
    StructField("start_date",           StringType(), True),
    StructField("end_date",             StringType(), True),
    StructField("random_seed",          LongType(),   True),
    StructField("record_type",          StringType(), True),
    StructField("table_name",           StringType(), True),
    StructField("date_column",          StringType(), True),
    StructField("period_granularity",   StringType(), True),
    StructField("period_key",           StringType(), True),
    StructField("period_start",         StringType(), True),
    StructField("period_end",           StringType(), True),
    StructField("column_name",          StringType(), True),
    StructField("column_data_type",     StringType(), True),
    StructField("validation_scope",     StringType(), True),
    StructField("validation_name",      StringType(), True),
    StructField("metric_name",          StringType(), True),
    StructField("metric_value_double",  DoubleType(), True),
    StructField("metric_value_string",  StringType(), True),
    StructField("metric_value_json",    StringType(), True),
    StructField("sample_rank",          LongType(),   True),
    StructField("notes",                StringType(), True),
])

results_df = spark.createDataFrame(records, schema=RESULT_SCHEMA)
output_table_written_to = write_results_table(results_df, OUTPUT_TABLE_FQN, OUTPUT_TABLE_MODE)
output_json_written_to = write_single_json_file(results_df, OUTPUT_JSON_PATH)
results_df.createOrReplaceTempView("bronze_validation_conglomerate")

summary_df = spark.sql("""
    SELECT
        table_name,
        MAX(date_column) AS selected_date_column,
        SUM(CASE WHEN metric_name = 'total_rows' THEN metric_value_double ELSE 0 END) AS total_rows_in_scope,
        SUM(CASE WHEN record_type = 'validation_metric' THEN 1 ELSE 0 END) AS validation_rows,
        SUM(CASE WHEN record_type = 'sampling_plan' THEN 1 ELSE 0 END) AS plan_rows
    FROM bronze_validation_conglomerate
    WHERE table_name IS NOT NULL
    GROUP BY table_name
    ORDER BY table_name
""")

print(f"Run ID: {RUN_ID}")
print(f"Output table saved to: {output_table_written_to}")
print(f"Output JSON saved to: {output_json_written_to}")
print(f"Total elapsed time: {format_seconds(perf_counter() - execution_start_perf)}")
print("The outputs include run metadata, the sampling plan, and consolidated validation metrics for comparison across executions.")

display(summary_df)
display(results_df.orderBy("table_name", "record_type", "validation_scope", "column_name", "period_start", "metric_name"))