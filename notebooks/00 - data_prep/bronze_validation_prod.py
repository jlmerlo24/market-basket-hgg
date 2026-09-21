# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Objective and scope
# MAGIC %md
# MAGIC # Compare bronze validation output against a target namespace
# MAGIC
# MAGIC This notebook consumes a baseline validation output produced by [bronze_validation_test](#notebook-3089738876976782) and compares it against a target namespace using the exact same sampled tables, columns, and periods.
# MAGIC
# MAGIC What it does:
# MAGIC * loads a baseline output from either a Unity Catalog table or a JSON Lines file
# MAGIC * reconstructs the baseline sampling plan and target comparison scope
# MAGIC * recomputes the same metrics on a target namespace
# MAGIC * produces a comparison output with matches, differences, and missing coverage
# MAGIC
# MAGIC Notes:
# MAGIC * Table mode is the simplest default because it can pick the latest `run_id` automatically.
# MAGIC * JSON mode is useful when you want to compare against a specific exported artifact.
# MAGIC * The comparison output is written both as a table and as a JSON Lines file so it can be reused later.
# MAGIC

# COMMAND ----------

# DBTITLE 1,About the execution parameters
# MAGIC %md
# MAGIC ## Execution parameters
# MAGIC This section defines the runtime inputs for the comparison. Use these widgets to choose the baseline source, select the target namespace and label, set the numeric tolerance, and configure where the comparison output should be saved.

# COMMAND ----------

# DBTITLE 1,Execution parameters
from datetime import datetime, timezone
import hashlib

try:
    dbutils.widgets.removeAll()
except Exception:
    pass

widget_defaults = {
    "baseline_input_mode": "table",
    "baseline_table_fqn": "insightsops_sandbox.jorge_merlo.bronze_validation_conglomerate_runs",
    "baseline_run_id": "",
    "baseline_json_path": "",
    "target_namespace": "insightsops_bronze.sales",
    "target_label": "prod",
    "numeric_tolerance": "0.0",
    "output_table_fqn": "insightsops_sandbox.jorge_merlo.bronze_validation_prod_comparisons",
    "output_table_mode": "overwrite",
    "output_json_path": "/Volumes/insightsops_sandbox/jorge_merlo/market_basket_output/bronze_validation_prod_{comparison_run_id}.json"
}

for key, value in widget_defaults.items():
    dbutils.widgets.text(key, value)

BASELINE_INPUT_MODE = dbutils.widgets.get("baseline_input_mode").strip().lower() or "table"
BASELINE_TABLE_FQN = dbutils.widgets.get("baseline_table_fqn").strip()
BASELINE_RUN_ID = dbutils.widgets.get("baseline_run_id").strip()
BASELINE_JSON_PATH = dbutils.widgets.get("baseline_json_path").strip()
TARGET_NAMESPACE = dbutils.widgets.get("target_namespace").strip()
TARGET_LABEL = dbutils.widgets.get("target_label").strip() or "prod"
NUMERIC_TOLERANCE = float(dbutils.widgets.get("numeric_tolerance"))
OUTPUT_TABLE_FQN = dbutils.widgets.get("output_table_fqn").strip()
OUTPUT_TABLE_MODE = "overwrite"
OUTPUT_JSON_PATH_TEMPLATE = dbutils.widgets.get("output_json_path").strip()
MATCH_ABSOLUTE_TOLERANCE = max(NUMERIC_TOLERANCE, 1e-9)
MATCH_RELATIVE_TOLERANCE = 1e-9

run_ts_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
parameter_snapshot = {
    "baseline_input_mode": BASELINE_INPUT_MODE,
    "baseline_table_fqn": BASELINE_TABLE_FQN,
    "baseline_run_id": BASELINE_RUN_ID,
    "baseline_json_path": BASELINE_JSON_PATH,
    "target_namespace": TARGET_NAMESPACE,
    "target_label": TARGET_LABEL,
    "numeric_tolerance": NUMERIC_TOLERANCE,
    "output_table_fqn": OUTPUT_TABLE_FQN,
    "output_table_mode": OUTPUT_TABLE_MODE,
    "output_json_path_template": OUTPUT_JSON_PATH_TEMPLATE,
    "match_absolute_tolerance": MATCH_ABSOLUTE_TOLERANCE,
    "match_relative_tolerance": MATCH_RELATIVE_TOLERANCE,
    "run_ts_utc": run_ts_utc,
}

print(parameter_snapshot)


# COMMAND ----------

# DBTITLE 1,About the helper functions
# MAGIC %md
# MAGIC ## Helper functions and schemas
# MAGIC This section defines the shared schemas, utility helpers, and baseline-loading logic used throughout the notebook. It standardizes how identifiers, JSON payloads, durations, and comparison records are handled before any metrics are recomputed.

# COMMAND ----------

# DBTITLE 1,Comparison helper functions
import json
import math
import os
import calendar
from decimal import Decimal
from datetime import date, datetime
from time import perf_counter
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
    StructField,
    StructType,
    TimestampType,
)

NUMERIC_TYPES = (ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType)
DATE_TYPES = (DateType, TimestampType)
STRING_TYPES = (StringType,)
BOOLEAN_TYPES = (BooleanType,)
UNSUPPORTED_COMPLEX_TYPES = (ArrayType, MapType, StructType, BinaryType, DayTimeIntervalType)

VALIDATION_OUTPUT_SCHEMA = StructType([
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

COMPARISON_SCHEMA = StructType([
    StructField("comparison_run_id",     StringType(), True),
    StructField("baseline_run_id",       StringType(), True),
    StructField("baseline_input_mode",   StringType(), True),
    StructField("baseline_source_namespace", StringType(), True),
    StructField("target_namespace",      StringType(), True),
    StructField("target_label",          StringType(), True),
    StructField("comparison_type",       StringType(), True),
    StructField("table_name",            StringType(), True),
    StructField("date_column",           StringType(), True),
    StructField("period_granularity",    StringType(), True),
    StructField("period_key",            StringType(), True),
    StructField("period_start",          StringType(), True),
    StructField("period_end",            StringType(), True),
    StructField("column_name",           StringType(), True),
    StructField("column_data_type",      StringType(), True),
    StructField("validation_scope",      StringType(), True),
    StructField("validation_name",       StringType(), True),
    StructField("metric_name",           StringType(), True),
    StructField("sample_rank",           LongType(), True),
    StructField("baseline_value_double", DoubleType(), True),
    StructField("target_value_double",   DoubleType(), True),
    StructField("delta_value_double",    DoubleType(), True),
    StructField("delta_ratio",           DoubleType(), True),
    StructField("baseline_value_string", StringType(), True),
    StructField("target_value_string",   StringType(), True),
    StructField("baseline_value_json",   StringType(), True),
    StructField("target_value_json",     StringType(), True),
    StructField("status",                StringType(), True),
    StructField("notes",                 StringType(), True),
])


def quote_identifier(identifier: str) -> str:
    return ".".join(f"`{part}`" for part in identifier.split(".") if part)


def sql_literal(value: str) -> str:
    return value.replace("'", "''")


def parse_iso_date(value: str) -> date:
    return date.fromisoformat(value)


def month_end(dt: date) -> date:
    return date(dt.year, dt.month, calendar.monthrange(dt.year, dt.month)[1])


def quarter_label(dt: date) -> str:
    quarter = ((dt.month - 1) // 3) + 1
    return f"{dt.year}-Q{quarter}"


def quarter_start_end(dt: date):
    quarter = ((dt.month - 1) // 3) + 1
    start_month = ((quarter - 1) * 3) + 1
    start_dt = date(dt.year, start_month, 1)
    end_month = start_month + 2
    end_dt = date(dt.year, end_month, calendar.monthrange(dt.year, end_month)[1])
    return start_dt, end_dt


def normalize_scalar(value: Any):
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
    return [
        {key: normalize_scalar(value) for key, value in row.asDict(recursive=True).items()}
        for row in spark.sql(sql_text).collect()
    ]


def collect_records(df) -> List[Dict[str, Any]]:
    return [{key: normalize_scalar(value) for key, value in row.asDict(recursive=True).items()} for row in df.collect()]


def format_seconds(seconds: Optional[float]) -> str:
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


def write_single_json_file(df, output_file_path: str):
    if not output_file_path.startswith("/Volumes/"):
        raise ValueError("output_json_path must point to a Unity Catalog volume, for example /Volumes/catalog/schema/volume/file.json")
    parent_path, _ = output_file_path.rsplit("/", 1)
    os.makedirs(parent_path, exist_ok=True)
    df.toPandas().to_json(output_file_path, orient="records", lines=True, force_ascii=False)
    return output_file_path


def write_results_table(df, output_table_fqn: str, output_table_mode: str = "append"):
    if output_table_mode not in {"append", "overwrite"}:
        raise ValueError("output_table_mode must be either 'append' or 'overwrite'")
    df.write.mode(output_table_mode).saveAsTable(output_table_fqn)
    return output_table_fqn


def safe_json_loads(value: Optional[str], default: Any):
    if not value:
        return default
    return json.loads(value)


def classify_columns(schema) -> Dict[str, List[Dict[str, str]]]:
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
        column_info = {"name": field.name, "type": dtype.simpleString()}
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


def append_validation_record(records: List[Dict[str, Any]], run_context: Dict[str, Any], **kwargs):
    base_record = {
        "run_id": run_context["run_id"],
        "run_ts_utc": run_context["run_ts_utc"],
        "source_namespace": run_context["source_namespace"],
        "comparison_namespace": run_context["comparison_namespace"],
        "comparison_label": run_context["comparison_label"],
        "start_date": run_context["start_date"],
        "end_date": run_context["end_date"],
        "random_seed": run_context["random_seed"],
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


def append_comparison_record(records: List[Dict[str, Any]], comparison_context: Dict[str, Any], **kwargs):
    base_record = {
        "comparison_run_id": comparison_context["comparison_run_id"],
        "baseline_run_id": comparison_context["baseline_run_id"],
        "baseline_input_mode": comparison_context["baseline_input_mode"],
        "baseline_source_namespace": comparison_context["baseline_source_namespace"],
        "target_namespace": comparison_context["target_namespace"],
        "target_label": comparison_context["target_label"],
        "comparison_type": None,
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
        "sample_rank": None,
        "baseline_value_double": None,
        "target_value_double": None,
        "delta_value_double": None,
        "delta_ratio": None,
        "baseline_value_string": None,
        "target_value_string": None,
        "baseline_value_json": None,
        "target_value_json": None,
        "status": None,
        "notes": None,
    }
    base_record.update(kwargs)
    records.append(base_record)


def load_baseline_df(input_mode: str, table_fqn: str, baseline_run_id: str, json_path: str):
    if input_mode == "table":
        if not table_fqn:
            raise ValueError("baseline_table_fqn is required when baseline_input_mode=table")
        selected_run_id = baseline_run_id
        if not selected_run_id:
            latest_rows = rows_from_sql(
                f"""
                SELECT run_id
                FROM {quote_identifier(table_fqn)}
                WHERE record_type = 'run_metadata'
                  AND validation_name = 'config_snapshot'
                ORDER BY run_ts_utc DESC
                LIMIT 1
                """
            )
            if not latest_rows:
                raise ValueError(f"No baseline runs were found in {table_fqn}")
            selected_run_id = latest_rows[0]["run_id"]
        baseline_df = spark.table(table_fqn).where(f"run_id = '{sql_literal(selected_run_id)}'")
        return baseline_df, selected_run_id

    if input_mode == "json":
        if not json_path:
            raise ValueError("baseline_json_path is required when baseline_input_mode=json")
        baseline_df = spark.read.json(json_path)
        run_ids = [row["run_id"] for row in baseline_df.select("run_id").distinct().collect() if row["run_id"]]
        if not run_ids:
            raise ValueError(f"No run_id values were found in {json_path}")
        selected_run_id = baseline_run_id or run_ids[0]
        baseline_df = baseline_df.where(f"run_id = '{sql_literal(selected_run_id)}'")
        return baseline_df, selected_run_id

    raise ValueError("baseline_input_mode must be either 'table' or 'json'")


def extract_config_snapshot(baseline_records: List[Dict[str, Any]]) -> Dict[str, Any]:
    for record in baseline_records:
        if record.get("record_type") == "run_metadata" and record.get("validation_name") == "config_snapshot":
            return safe_json_loads(record.get("metric_value_json"), {})
    raise ValueError("The baseline output does not contain a config_snapshot record")


def build_baseline_plan(baseline_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    plans_by_table: Dict[str, Dict[str, Any]] = {}

    for record in baseline_records:
        table_name = record.get("table_name")
        if not table_name:
            continue
        plans_by_table.setdefault(
            table_name,
            {
                "table_name": table_name,
                "date_column": record.get("date_column"),
                "sampled_numeric_columns": [],
                "sampled_string_columns": [],
                "sampled_boolean_columns": [],
                "sampled_other_scalar_columns": [],
                "unsupported_columns": [],
                "sampled_months": [],
                "sampled_quarters": [],
                "months_in_scope": [],
                "quarters_in_scope": [],
                "table_rank": 999999,
            },
        )
        plan = plans_by_table[table_name]

        if record.get("record_type") == "sampling_plan" and record.get("validation_name") == "table_plan":
            plan_payload = safe_json_loads(record.get("metric_value_json"), {})
            plan["table_rank"] = plan_payload.get("table_rank", plan["table_rank"])
            plan["date_column"] = plan_payload.get("selected_date_column", plan["date_column"])
            plan["sampled_numeric_columns"] = plan_payload.get("sampled_numeric_columns", [])
            plan["sampled_string_columns"] = plan_payload.get("sampled_string_columns", [])
            plan["sampled_boolean_columns"] = plan_payload.get("sampled_boolean_columns", [])
            plan["sampled_other_scalar_columns"] = plan_payload.get("sampled_other_scalar_columns", [])
            plan["unsupported_columns"] = plan_payload.get("unsupported_columns", [])

        if record.get("record_type") == "sampling_plan" and record.get("validation_name") == "sampled_periods":
            periods_payload = safe_json_loads(record.get("metric_value_json"), {})
            plan["sampled_months"] = periods_payload.get("sampled_months", [])
            plan["sampled_quarters"] = periods_payload.get("sampled_quarters", [])

        if record.get("record_type") == "validation_metric" and record.get("validation_name") == "row_count_by_month":
            plan["months_in_scope"].append(
                {
                    "period_key": record.get("period_key"),
                    "period_start": record.get("period_start"),
                    "period_end": record.get("period_end"),
                }
            )

        if record.get("record_type") == "validation_metric" and record.get("validation_name") == "row_count_by_quarter":
            plan["quarters_in_scope"].append(
                {
                    "period_key": record.get("period_key"),
                    "period_start": record.get("period_start"),
                    "period_end": record.get("period_end"),
                }
            )

    return sorted(plans_by_table.values(), key=lambda row: (row["table_rank"], row["table_name"]))


# COMMAND ----------

# DBTITLE 1,About step one
# MAGIC %md
# MAGIC ## Step 1: Load the baseline output
# MAGIC This step loads the baseline validation artifact, reconstructs the original sampling plan, and derives the comparison metadata that will be reused against the target namespace.

# COMMAND ----------

# DBTITLE 1,Step 1 - Load the baseline output
execution_start_perf = perf_counter()

baseline_df, SELECTED_BASELINE_RUN_ID = load_baseline_df(
    input_mode=BASELINE_INPUT_MODE,
    table_fqn=BASELINE_TABLE_FQN,
    baseline_run_id=BASELINE_RUN_ID,
    json_path=BASELINE_JSON_PATH,
)
baseline_records = collect_records(baseline_df)
baseline_config = extract_config_snapshot(baseline_records)
BASELINE_PLAN = build_baseline_plan(baseline_records)

baseline_source_namespace = baseline_config.get("source_namespace", "")
baseline_start_date = baseline_config.get("start_date", "")
baseline_end_date = baseline_config.get("end_date", "")
baseline_random_seed = int(baseline_config.get("random_seed", 0) or 0)
comparison_fingerprint = hashlib.md5(
    f"{SELECTED_BASELINE_RUN_ID}|{TARGET_NAMESPACE}|{TARGET_LABEL}|{baseline_start_date}|{baseline_end_date}".encode("utf-8")
).hexdigest()[:12]
COMPARISON_RUN_ID = f"{TARGET_LABEL}_{comparison_fingerprint}_{run_ts_utc.replace(':', '').replace('-', '')}"
OUTPUT_JSON_PATH = OUTPUT_JSON_PATH_TEMPLATE.format(
    comparison_run_id=COMPARISON_RUN_ID,
    baseline_run_id=SELECTED_BASELINE_RUN_ID,
    target_namespace=TARGET_NAMESPACE.replace('.', '_'),
)

COMPARISON_CONTEXT = {
    "comparison_run_id": COMPARISON_RUN_ID,
    "baseline_run_id": SELECTED_BASELINE_RUN_ID,
    "baseline_input_mode": BASELINE_INPUT_MODE,
    "baseline_source_namespace": baseline_source_namespace,
    "target_namespace": TARGET_NAMESPACE,
    "target_label": TARGET_LABEL,
}

TARGET_RUN_CONTEXT = {
    "run_id": COMPARISON_RUN_ID,
    "run_ts_utc": run_ts_utc,
    "source_namespace": TARGET_NAMESPACE,
    "comparison_namespace": baseline_source_namespace,
    "comparison_label": TARGET_LABEL,
    "start_date": baseline_start_date,
    "end_date": baseline_end_date,
    "random_seed": baseline_random_seed,
}

baseline_df.createOrReplaceTempView("baseline_validation_reference")

print(f"Loaded baseline run: {SELECTED_BASELINE_RUN_ID}")
print(f"Baseline input mode: {BASELINE_INPUT_MODE}")
print(f"Baseline source namespace: {baseline_source_namespace}")
print(f"Target namespace: {TARGET_NAMESPACE}")
print(f"Baseline date range: {baseline_start_date} to {baseline_end_date}")
print(f"Tables in baseline plan: {len(BASELINE_PLAN)}")
print(f"Comparison run id: {COMPARISON_RUN_ID}")
print("Step 1/4 complete. Run the next cell to build the target comparison plan.")

# COMMAND ----------

# DBTITLE 1,About step two
# MAGIC %md
# MAGIC ## Step 2: Build the target comparison plan
# MAGIC This step checks which baseline tables and sampled columns are available in the target namespace. It records any missing tables, missing date columns, or type changes before the metric recomputation starts.

# COMMAND ----------

# DBTITLE 1,Step 2 - Build target comparison plan
print("Step 2/4 - Building the target comparison plan from the baseline output...")

plan_check_records: List[Dict[str, Any]] = []
target_plans: List[Dict[str, Any]] = []

target_tables = rows_from_sql(f"SHOW TABLES IN {quote_identifier(TARGET_NAMESPACE)}")
target_table_names = {row["tableName"] for row in target_tables if not row.get("isTemporary")}

for baseline_plan in BASELINE_PLAN:
    table_name = baseline_plan["table_name"]
    baseline_date_column = baseline_plan.get("date_column")
    sampled_numeric_columns = baseline_plan.get("sampled_numeric_columns", [])
    sampled_string_columns = baseline_plan.get("sampled_string_columns", [])
    sampled_boolean_columns = baseline_plan.get("sampled_boolean_columns", [])
    sampled_other_scalar_columns = baseline_plan.get("sampled_other_scalar_columns", [])
    all_sampled_columns = sampled_numeric_columns + sampled_string_columns + sampled_boolean_columns + sampled_other_scalar_columns

    if table_name not in target_table_names:
        append_comparison_record(
            plan_check_records,
            COMPARISON_CONTEXT,
            comparison_type="plan_check",
            table_name=table_name,
            date_column=baseline_date_column,
            status="missing_table",
            notes=f"Table {table_name} does not exist in {TARGET_NAMESPACE}",
        )
        print(f"Skipping {table_name}: target table is missing.")
        continue

    target_schema = spark.table(f"{quote_identifier(TARGET_NAMESPACE)}.{quote_identifier(table_name)}").schema
    target_classified = classify_columns(target_schema)
    target_fields_by_name = {field.name: field.dataType for field in target_schema.fields}

    available_columns = [column_info for column_info in all_sampled_columns if column_info["name"] in target_fields_by_name]
    missing_columns = [column_info["name"] for column_info in all_sampled_columns if column_info["name"] not in target_fields_by_name]

    compatible_numeric_names = {column_info["name"] for column_info in target_classified["numeric"]}
    available_numeric_columns = [column_info for column_info in sampled_numeric_columns if column_info["name"] in compatible_numeric_names]
    available_other_columns = [column_info for column_info in available_columns if column_info["name"] not in {col["name"] for col in sampled_numeric_columns}]

    type_changes = []
    for column_info in available_columns:
        actual_type = target_fields_by_name[column_info["name"]].simpleString()
        if actual_type != column_info["type"]:
            type_changes.append(f"{column_info['name']} baseline={column_info['type']} target={actual_type}")

    date_column_exists = (baseline_date_column in target_fields_by_name) if baseline_date_column else True
    target_plans.append(
        {
            "table_rank": baseline_plan["table_rank"],
            "table_name": table_name,
            "full_table_name": f"{quote_identifier(TARGET_NAMESPACE)}.{quote_identifier(table_name)}",
            "date_column": baseline_date_column,
            "date_column_exists": date_column_exists,
            "target_column_count": len(target_schema.fields),
            "sampled_numeric_columns": available_numeric_columns,
            "sampled_columns": available_numeric_columns + available_other_columns,
            "sampled_months": baseline_plan.get("sampled_months", []),
            "months_in_scope": baseline_plan.get("months_in_scope", []),
            "quarters_in_scope": baseline_plan.get("quarters_in_scope", []),
        }
    )

    status = "ready"
    notes = []
    if missing_columns:
        status = "partial_column_coverage"
        notes.append(f"Missing sampled columns: {', '.join(sorted(missing_columns))}")
    if not date_column_exists:
        status = "missing_date_column"
        notes.append(f"Missing baseline date column: {baseline_date_column}")
    if type_changes:
        notes.append(f"Type changes: {'; '.join(type_changes)}")

    append_comparison_record(
        plan_check_records,
        COMPARISON_CONTEXT,
        comparison_type="plan_check",
        table_name=table_name,
        date_column=baseline_date_column,
        status=status,
        notes=" | ".join(notes) if notes else "Plan is ready for comparison",
    )

    print(
        f"Planned {table_name}: date_column={baseline_date_column or 'none'} | "
        f"available_columns={len(available_columns)}/{len(all_sampled_columns)} | status={status}"
    )

print(f"Step 2/4 complete. Prepared {len(target_plans)} target table plan(s).")
print("Run the next cell to recompute the target metrics using the baseline plan.")

# COMMAND ----------

# DBTITLE 1,About step three
# MAGIC %md
# MAGIC ## Step 3: Recompute target metrics
# MAGIC This step reruns the same sampled validations on the target namespace using the baseline scope. It recomputes table-level, period-level, and column-level metrics so the final comparison is based on like-for-like outputs.

# COMMAND ----------

# DBTITLE 1,Step 3 - Recompute target metrics using the baseline plan
print("Step 3/4 - Recomputing target metrics using the baseline sampling plan...")

target_records: List[Dict[str, Any]] = []

append_validation_record(
    target_records,
    TARGET_RUN_CONTEXT,
    record_type="run_metadata",
    validation_scope="run",
    validation_name="comparison_config",
    metric_name="comparison_config",
    metric_value_json=json.dumps(
        {
            **parameter_snapshot,
            "selected_baseline_run_id": SELECTED_BASELINE_RUN_ID,
            "baseline_source_namespace": baseline_source_namespace,
            "baseline_start_date": baseline_start_date,
            "baseline_end_date": baseline_end_date,
            "comparison_run_id": COMPARISON_RUN_ID,
            "output_json_path": OUTPUT_JSON_PATH,
        },
        ensure_ascii=False,
        sort_keys=True,
    ),
)

total_target_plans = len(target_plans)
scope_start_date = parse_iso_date(baseline_start_date)
scope_end_date = parse_iso_date(baseline_end_date)

for table_index, target_plan in enumerate(target_plans, start=1):
    table_name = target_plan["table_name"]
    full_table_name = target_plan["full_table_name"]
    selected_date_column = target_plan["date_column"]
    sampled_columns = target_plan["sampled_columns"]
    sampled_numeric_columns = target_plan["sampled_numeric_columns"]
    target_column_count = target_plan["target_column_count"]
    total_sampled_columns = len(sampled_columns)
    total_sampled_months = len(target_plan["sampled_months"])
    total_months_in_scope = len(target_plan["months_in_scope"])
    total_quarters_in_scope = len(target_plan["quarters_in_scope"])

    print(
        f"[{table_index}/{total_target_plans}] Target table {table_name} | "
        f"sampled_columns={total_sampled_columns} | sampled_months={total_sampled_months} | "
        f"months_in_scope={total_months_in_scope} | quarters_in_scope={total_quarters_in_scope}"
    )

    if not target_plan["date_column_exists"]:
        print(f"  Skipping metric recomputation for {table_name}: missing baseline date column {selected_date_column}.")
        continue

    where_clause = "1=1"
    if selected_date_column:
        where_clause = (
            f"CAST({quote_identifier(selected_date_column)} AS DATE) >= DATE('{sql_literal(baseline_start_date)}') "
            f"AND CAST({quote_identifier(selected_date_column)} AS DATE) <= DATE('{sql_literal(baseline_end_date)}')"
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

    append_validation_record(
        target_records,
        TARGET_RUN_CONTEXT,
        record_type="validation_metric",
        table_name=table_name,
        date_column=selected_date_column,
        validation_scope="general",
        validation_name="table_level",
        metric_name="total_rows",
        metric_value_double=float(general_stats["total_rows"] or 0),
    )
    append_validation_record(
        target_records,
        TARGET_RUN_CONTEXT,
        record_type="validation_metric",
        table_name=table_name,
        date_column=selected_date_column,
        validation_scope="general",
        validation_name="table_level",
        metric_name="distinct_rows",
        metric_value_double=float(distinct_stats["distinct_rows"] or 0),
    )
    append_validation_record(
        target_records,
        TARGET_RUN_CONTEXT,
        record_type="validation_metric",
        table_name=table_name,
        date_column=selected_date_column,
        validation_scope="general",
        validation_name="schema_overview",
        metric_name="column_count",
        metric_value_double=float(target_column_count),
    )

    for month_period in target_plan["months_in_scope"]:
        period_start = max(parse_iso_date(month_period["period_start"]), scope_start_date)
        period_end = min(parse_iso_date(month_period["period_end"]), scope_end_date)
        if period_start > period_end:
            continue
        month_where_clause = (
            f"CAST({quote_identifier(selected_date_column)} AS DATE) >= DATE('{period_start.isoformat()}') "
            f"AND CAST({quote_identifier(selected_date_column)} AS DATE) <= DATE('{period_end.isoformat()}')"
        )
        month_query = f"""
            SELECT COUNT(*) AS row_count
            FROM {full_table_name}
            WHERE {month_where_clause}
        """
        month_row = rows_from_sql(month_query)[0]
        append_validation_record(
            target_records,
            TARGET_RUN_CONTEXT,
            record_type="validation_metric",
            table_name=table_name,
            date_column=selected_date_column,
            period_granularity="month",
            period_key=month_period["period_key"],
            period_start=period_start.isoformat(),
            period_end=period_end.isoformat(),
            validation_scope="general",
            validation_name="row_count_by_month",
            metric_name="row_count",
            metric_value_double=float(month_row["row_count"] or 0),
        )

    for quarter_period in target_plan["quarters_in_scope"]:
        period_start = max(parse_iso_date(quarter_period["period_start"]), scope_start_date)
        period_end = min(parse_iso_date(quarter_period["period_end"]), scope_end_date)
        if period_start > period_end:
            continue
        quarter_where_clause = (
            f"CAST({quote_identifier(selected_date_column)} AS DATE) >= DATE('{period_start.isoformat()}') "
            f"AND CAST({quote_identifier(selected_date_column)} AS DATE) <= DATE('{period_end.isoformat()}')"
        )
        quarter_query = f"""
            SELECT COUNT(*) AS row_count
            FROM {full_table_name}
            WHERE {quarter_where_clause}
        """
        quarter_row = rows_from_sql(quarter_query)[0]
        append_validation_record(
            target_records,
            TARGET_RUN_CONTEXT,
            record_type="validation_metric",
            table_name=table_name,
            date_column=selected_date_column,
            period_granularity="quarter",
            period_key=quarter_period["period_key"],
            period_start=period_start.isoformat(),
            period_end=period_end.isoformat(),
            validation_scope="general",
            validation_name="row_count_by_quarter",
            metric_name="row_count",
            metric_value_double=float(quarter_row["row_count"] or 0),
        )

    sampled_numeric_names = {column_info["name"] for column_info in sampled_numeric_columns}
    sampled_months = target_plan["sampled_months"]

    for sample_rank, column_info in enumerate(sampled_columns, start=1):
        column_name = column_info["name"]
        column_type = column_info["type"]

        if sample_rank == 1 or sample_rank == total_sampled_columns or sample_rank % 5 == 0:
            print(
                f"    Column progress for {table_name}: {sample_rank}/{total_sampled_columns} "
                f"({column_name})"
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

        append_validation_record(
            target_records,
            TARGET_RUN_CONTEXT,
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
        append_validation_record(
            target_records,
            TARGET_RUN_CONTEXT,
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
        append_validation_record(
            target_records,
            TARGET_RUN_CONTEXT,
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

        if column_name in sampled_numeric_names:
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
                append_validation_record(
                    target_records,
                    TARGET_RUN_CONTEXT,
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
            period_start = max(parse_iso_date(month_row["period_start"]), scope_start_date)
            period_end = min(month_end(period_start), scope_end_date)
            if period_start > period_end:
                continue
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

            append_validation_record(
                target_records,
                TARGET_RUN_CONTEXT,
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
            append_validation_record(
                target_records,
                TARGET_RUN_CONTEXT,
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

            if column_name in sampled_numeric_names:
                month_numeric_query = f"""
                    SELECT
                        SUM({quote_identifier(column_name)}) AS metric_sum,
                        AVG({quote_identifier(column_name)}) AS metric_avg
                    FROM {full_table_name}
                    WHERE {month_where_clause}
                """
                month_numeric_stats = rows_from_sql(month_numeric_query)[0]
                for metric_name in ["metric_sum", "metric_avg"]:
                    append_validation_record(
                        target_records,
                        TARGET_RUN_CONTEXT,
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

print(f"Step 3/4 complete. Recomputed {len(target_records)} target output row(s) across {total_target_plans} table(s).")
print("Run the next cell to calculate the diffs and persist the comparison output.")

# COMMAND ----------

# DBTITLE 1,About step four
# MAGIC %md
# MAGIC ## Step 4: Compare outputs and summarize the result
# MAGIC This final step compares the baseline and target metrics, writes the persisted output artifacts, and prints a clear summary showing whether the two outputs match or whether discrepancies were found.

# COMMAND ----------

# DBTITLE 1,Step 4 - Compare and persist outputs
print("Step 4/4 - Comparing baseline and target outputs, then persisting the comparison results...")

baseline_metric_df = baseline_df.where("record_type = 'validation_metric'")

target_results_df = spark.createDataFrame(target_records, schema=VALIDATION_OUTPUT_SCHEMA)
target_metric_df = target_results_df.where("record_type = 'validation_metric'")
plan_check_df = spark.createDataFrame(plan_check_records, schema=COMPARISON_SCHEMA)

baseline_metric_df.createOrReplaceTempView("baseline_metric_reference")
target_metric_df.createOrReplaceTempView("target_metric_reference")

metric_comparison_df = spark.sql(f"""
    SELECT
        '{COMPARISON_RUN_ID}' AS comparison_run_id,
        '{SELECTED_BASELINE_RUN_ID}' AS baseline_run_id,
        '{BASELINE_INPUT_MODE}' AS baseline_input_mode,
        '{sql_literal(baseline_source_namespace)}' AS baseline_source_namespace,
        '{sql_literal(TARGET_NAMESPACE)}' AS target_namespace,
        '{sql_literal(TARGET_LABEL)}' AS target_label,
        'metric_comparison' AS comparison_type,
        COALESCE(b.table_name, t.table_name) AS table_name,
        COALESCE(b.date_column, t.date_column) AS date_column,
        COALESCE(b.period_granularity, t.period_granularity) AS period_granularity,
        COALESCE(b.period_key, t.period_key) AS period_key,
        COALESCE(b.period_start, t.period_start) AS period_start,
        COALESCE(b.period_end, t.period_end) AS period_end,
        COALESCE(b.column_name, t.column_name) AS column_name,
        COALESCE(b.column_data_type, t.column_data_type) AS column_data_type,
        COALESCE(b.validation_scope, t.validation_scope) AS validation_scope,
        COALESCE(b.validation_name, t.validation_name) AS validation_name,
        COALESCE(b.metric_name, t.metric_name) AS metric_name,
        COALESCE(b.sample_rank, t.sample_rank) AS sample_rank,
        b.metric_value_double AS baseline_value_double,
        t.metric_value_double AS target_value_double,
        CASE
            WHEN b.metric_value_double IS NOT NULL AND t.metric_value_double IS NOT NULL
            THEN t.metric_value_double - b.metric_value_double
            ELSE NULL
        END AS delta_value_double,
        CASE
            WHEN b.metric_value_double IS NOT NULL
             AND t.metric_value_double IS NOT NULL
             AND ABS(b.metric_value_double) > 0
            THEN (t.metric_value_double - b.metric_value_double) / ABS(b.metric_value_double)
            ELSE NULL
        END AS delta_ratio,
        b.metric_value_string AS baseline_value_string,
        t.metric_value_string AS target_value_string,
        b.metric_value_json AS baseline_value_json,
        t.metric_value_json AS target_value_json,
        CASE
            WHEN b.metric_name IS NULL THEN 'extra_in_target'
            WHEN t.metric_name IS NULL THEN 'missing_in_target'
            WHEN b.metric_value_double IS NOT NULL OR t.metric_value_double IS NOT NULL THEN
                CASE
                    WHEN ABS(COALESCE(t.metric_value_double, 0.0) - COALESCE(b.metric_value_double, 0.0)) <= {MATCH_ABSOLUTE_TOLERANCE} THEN 'match'
                    WHEN b.metric_value_double IS NOT NULL
                     AND t.metric_value_double IS NOT NULL
                     AND ABS(b.metric_value_double) > 0
                     AND ABS((t.metric_value_double - b.metric_value_double) / ABS(b.metric_value_double)) <= {MATCH_RELATIVE_TOLERANCE} THEN 'match'
                    ELSE 'different'
                END
            WHEN COALESCE(b.metric_value_string, '') = COALESCE(t.metric_value_string, '')
             AND COALESCE(b.metric_value_json, '') = COALESCE(t.metric_value_json, '') THEN 'match'
            ELSE 'different'
        END AS status,
        CASE
            WHEN b.metric_name IS NULL THEN 'Metric exists only in the target output'
            WHEN t.metric_name IS NULL THEN 'Metric exists only in the baseline output or could not be recomputed on the target'
            ELSE NULL
        END AS notes
    FROM baseline_metric_reference b
    FULL OUTER JOIN target_metric_reference t
      ON b.table_name <=> t.table_name
     AND b.date_column <=> t.date_column
     AND b.period_granularity <=> t.period_granularity
     AND b.period_key <=> t.period_key
     AND b.period_start <=> t.period_start
     AND b.period_end <=> t.period_end
     AND b.column_name <=> t.column_name
     AND b.validation_scope <=> t.validation_scope
     AND b.validation_name <=> t.validation_name
     AND b.metric_name <=> t.metric_name
     AND b.sample_rank <=> t.sample_rank
""")

plan_check_df.createOrReplaceTempView("plan_check_results")
metric_comparison_df.createOrReplaceTempView("metric_comparison_results")
all_comparison_df = spark.sql("""
    SELECT * FROM plan_check_results
    UNION ALL
    SELECT * FROM metric_comparison_results
""")
all_comparison_df.createOrReplaceTempView("all_comparison_df")

output_table_written_to = write_results_table(all_comparison_df, OUTPUT_TABLE_FQN, OUTPUT_TABLE_MODE)
output_json_written_to = write_single_json_file(all_comparison_df, OUTPUT_JSON_PATH)

status_summary_df = spark.sql("""
    SELECT
        comparison_type,
        status,
        COUNT(*) AS row_count
    FROM all_comparison_df
    GROUP BY comparison_type, status
    ORDER BY comparison_type, status
""")

summary_df = spark.sql("""
    SELECT
        table_name,
        status,
        COUNT(*) AS row_count
    FROM metric_comparison_results
    GROUP BY table_name, status
    ORDER BY table_name, status
""")

status_summary_rows = collect_records(status_summary_df)
problem_statuses = {
    "different",
    "missing_in_target",
    "extra_in_target",
    "missing_table",
    "missing_date_column",
    "partial_column_coverage",
}
problem_rows = [row for row in status_summary_rows if (row.get("status") or "") in problem_statuses and int(row.get("row_count") or 0) > 0]
has_discrepancies = len(problem_rows) > 0

total_compared_rows = sum(int(row.get("row_count") or 0) for row in status_summary_rows)
metric_difference_count = sum(
    int(row.get("row_count") or 0)
    for row in status_summary_rows
    if row.get("comparison_type") == "metric_comparison" and row.get("status") in {"different", "missing_in_target", "extra_in_target"}
)
plan_issue_count = sum(
    int(row.get("row_count") or 0)
    for row in status_summary_rows
    if row.get("comparison_type") == "plan_check" and row.get("status") in {"missing_table", "missing_date_column", "partial_column_coverage"}
)

print(f"Baseline run id: {SELECTED_BASELINE_RUN_ID}")
print(f"Comparison run id: {COMPARISON_RUN_ID}")
print(f"Output table saved to: {output_table_written_to}")
print(f"Output JSON saved to: {output_json_written_to}")
print(f"Total elapsed time: {format_seconds(perf_counter() - execution_start_perf)}")
print(f"Effective numeric absolute tolerance: {MATCH_ABSOLUTE_TOLERANCE}")
print(f"Effective numeric relative tolerance: {MATCH_RELATIVE_TOLERANCE}")
print("")
print("=" * 80)
print("COMPARISON SUMMARY")
print(f"Overall result: {'MATCH' if not has_discrepancies else 'DISCREPANCIES FOUND'}")
print(f"Total comparison rows: {total_compared_rows}")
print(f"Metric differences: {metric_difference_count}")
print(f"Plan check issues: {plan_issue_count}")
print("Status breakdown:")
for row in status_summary_rows:
    print(f"  - {row.get('comparison_type')} | {row.get('status')}: {int(row.get('row_count') or 0)}")
if has_discrepancies:
    print("Review rows where status is not 'match' or 'ready'.")
else:
    print("All compared metrics matched and all plan checks passed.")
print("=" * 80)

display(status_summary_df)
display(summary_df)
display(all_comparison_df.orderBy("comparison_type", "table_name", "validation_scope", "column_name", "period_start", "metric_name"))

# COMMAND ----------

