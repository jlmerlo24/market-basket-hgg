# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Objective and approach
# MAGIC %md
# MAGIC # Valid Sales Criteria - Rancho
# MAGIC
# MAGIC Objetivo: analizar `insightsops_sandbox.jorge_merlo.trans_basket_rancho` en conjunto con `insightsops_silver.sales.itemmaster` para definir un criterio defendible de **venta válida** a nivel línea y cuantificar el impacto de remover líneas no válidas.
# MAGIC
# MAGIC Preguntas principales:
# MAGIC * Qué estructura real tienen ambas tablas
# MAGIC * Qué tan limpio es el join por `ItemCode`
# MAGIC * Qué señales apuntan a líneas no comerciales o no comparables con venta de producto
# MAGIC * Qué criterio conviene usar para definir una venta válida
# MAGIC * Cuál sería el impacto de filtrar esas líneas en dinero, cantidad, baskets y códigos
# MAGIC
# MAGIC Caveats del análisis:
# MAGIC * `itemmaster` es un snapshot de estado actual; por eso un `ItemCode` sin match no necesariamente implica que la línea histórica sea inválida
# MAGIC * `CustomerCountFlag` es útil para métricas de conteo de tickets, pero no se debe asumir automáticamente como filtro de líneas de venta
# MAGIC * El análisis compara reglas candidatas y recomienda una versión conservadora y una estricta

# COMMAND ----------

# DBTITLE 1,Setup constants and imports
from pyspark.sql import functions as F

TRANS_TABLE = "insightsops_sandbox.jorge_merlo.trans_basket_rancho"
ITEMMASTER_TABLE = "insightsops_silver.sales.itemmaster"
RECENT_DAYS = 30

EXCLUDED_ITEM_TYPES = ["1", "3", "6", "7", "8", "11", "16", "101", "102", "103"]

NAME_EXCEPTION_PATTERN = (
    r"DEPT K(EY|ET) SALES"
    r"|WIC VOUCHER"
    r"|CAKE (BASE|SALE) DEPOSIT"
    r"|(^|[^A-Z])CRV([^A-Z]|$)"
    r"|SUGAR TAX"
    r"|(^|[^A-Z])TAX([^A-Z]|$)"
    r"|SALES TAX"
    r"|ACTIVATION FEE"
    r"|MONEY GRAM"
    r"|MONEY ORDER"
    r"|MONEY TRANSFER"
    r"|UTILITY BILL FEE"
    r"|LOTTO PAID OUT"
    r"|FOOD STAMPABLE/NON-TAXABLE"
    r"|INSTANT SAVING"
)

BAG_ITEM_CODES = [81137102014, 81137277001, 81137081002, 81512, 81515]
BAG_NAME_PATTERN = (
    r"BAGS/PALLET"
    r"|^PAPER BAG"
    r"|^PLASTIC RETAIL BAG$"
    r"|^EBT/WIC FREE BAG$"
    r"|^CARDENAS PLASTIC REUSABLE BAG$"
)

print(f"Spark version: {spark.version}")
print(f"Transactions table: {TRANS_TABLE}")
print(f"Itemmaster table:   {ITEMMASTER_TABLE}")
print(f"Recent exploration window: last {RECENT_DAYS} days")

# COMMAND ----------

# DBTITLE 1,Discover table structure and coverage
df_trans = spark.table(TRANS_TABLE)
df_item_raw = spark.table(ITEMMASTER_TABLE)

trans_schema_df = spark.createDataFrame(
    [(i + 1, c, t) for i, (c, t) in enumerate(df_trans.dtypes)],
    ["position", "column", "dtype"],
)
item_schema_df = spark.createDataFrame(
    [(i + 1, c, t) for i, (c, t) in enumerate(df_item_raw.dtypes)],
    ["position", "column", "dtype"],
)

print(f"Transaction columns: {len(df_trans.columns)}")
print(f"Itemmaster columns:  {len(df_item_raw.columns)}")

display(trans_schema_df)
display(item_schema_df)

trans_overview = (
    df_trans
    .agg(
        F.count("*").alias("row_count"),
        F.count_distinct("BasketId").alias("basket_count"),
        F.count_distinct("ItemCode").alias("distinct_item_codes"),
        F.min("business_date").alias("min_business_date"),
        F.max("business_date").alias("max_business_date"),
        F.sum("NetAmount").alias("total_net_amount"),
        F.sum("Quantity").alias("total_quantity"),
    )
    .withColumn("days_from_latest_data_to_today", F.datediff(F.current_date(), F.col("max_business_date")))
)

item_overview = df_item_raw.agg(
    F.count("*").alias("row_count"),
    F.count_distinct("ItemCode").alias("distinct_item_codes"),
    F.count_distinct(F.trim(F.coalesce(F.col("ItemType"), F.lit("")))).alias("distinct_item_types"),
    F.sum(F.when(F.col("ActiveFlag") == False, 1).otherwise(0)).alias("inactive_rows"),
    F.sum(F.when(F.col("ItemName").isNull() | (F.trim(F.col("ItemName")) == ""), 1).otherwise(0)).alias("null_or_blank_itemname_rows"),
)

display(trans_overview)
display(item_overview)

# COMMAND ----------

# DBTITLE 1,Profile recent transaction behavior
recent_trans = df_trans.filter(F.col("business_date") >= F.date_sub(F.current_date(), RECENT_DAYS))

recent_quality = recent_trans.agg(
    F.count("*").alias("row_count"),
    F.count_distinct("BasketId").alias("basket_count"),
    F.sum(F.when(F.col("TransactionType") == "Item", 1).otherwise(0)).alias("item_rows"),
    F.sum(F.when(F.col("TransactionType") != "Item", 1).otherwise(0)).alias("non_item_rows"),
    F.sum(F.when(F.col("ReturnTicket") == True, 1).otherwise(0)).alias("return_ticket_rows"),
    F.sum(F.when(F.col("Quantity") <= 0, 1).otherwise(0)).alias("qty_le_zero_rows"),
    F.sum(F.when(F.col("NetAmount") <= 0, 1).otherwise(0)).alias("net_le_zero_rows"),
    F.sum(F.when(F.col("CustomerCountFlag") == False, 1).otherwise(0)).alias("customer_count_false_rows"),
    F.sum("NetAmount").alias("total_net_amount"),
    F.sum("Quantity").alias("total_quantity"),
)

recent_txn_types = (
    recent_trans
    .groupBy("TransactionType")
    .agg(
        F.count("*").alias("row_count"),
        F.sum("NetAmount").alias("total_net_amount"),
        F.sum("Quantity").alias("total_quantity"),
    )
    .orderBy(F.desc("row_count"))
)

recent_distribution = recent_trans.select(
    F.percentile_approx("NetAmount", [0.01, 0.05, 0.5, 0.95, 0.99], 10000).alias("net_amount_percentiles"),
    F.percentile_approx("Quantity", [0.01, 0.05, 0.5, 0.95, 0.99], 10000).alias("quantity_percentiles"),
    F.percentile_approx("WeightQuantity", [0.01, 0.05, 0.5, 0.95, 0.99], 10000).alias("weight_quantity_percentiles"),
)

recent_sample = (
    recent_trans
    .select(
        "business_date", "BasketId", "ItemCode", "TransactionType", "ReturnTicket",
        "CustomerCountFlag", "Quantity", "WeightQuantity", "NetAmount", "Price", "DepartmentId"
    )
    .orderBy(F.col("business_date").desc(), F.col("BasketId").desc())
    .limit(20)
)

display(recent_quality)
display(recent_txn_types)
display(recent_distribution)
display(recent_sample)

# COMMAND ----------

# DBTITLE 1,Profile itemmaster and prepare join dimension
item_dupes = (
    df_item_raw
    .groupBy("ItemCode")
    .agg(F.count("*").alias("row_count"))
    .filter(F.col("row_count") > 1)
)

item_dupe_count = item_dupes.count()
print(f"Duplicate ItemCode values in itemmaster: {item_dupe_count:,}")
if item_dupe_count > 0:
    display(item_dupes.orderBy(F.desc("row_count")).limit(20))

# Use a unique join dimension to prevent accidental join explosion if duplicates exist.
df_item = df_item_raw.dropDuplicates(["ItemCode"])

item_profile = df_item.agg(
    F.count("*").alias("row_count_after_dedup"),
    F.sum(F.when(F.col("ActiveFlag") == True, 1).otherwise(0)).alias("active_rows"),
    F.sum(F.when(F.col("ActiveFlag") == False, 1).otherwise(0)).alias("inactive_rows"),
    F.sum(F.when(F.coalesce(F.col("DepartmentKeyFlag"), F.lit(0)) != 0, 1).otherwise(0)).alias("department_key_rows"),
    F.sum(F.when(F.coalesce(F.col("ScaleFlag"), F.lit(0)) != 0, 1).otherwise(0)).alias("scale_flag_rows"),
    F.sum(F.when(F.col("ItemName").isNull() | (F.trim(F.col("ItemName")) == ""), 1).otherwise(0)).alias("null_or_blank_itemname_rows"),
)

itemtype_profile = (
    df_item
    .withColumn("ItemType_norm", F.trim(F.coalesce(F.col("ItemType"), F.lit(""))))
    .groupBy("ItemType_norm")
    .agg(
        F.count("*").alias("item_count"),
        F.sum(F.when(F.col("ActiveFlag") == True, 1).otherwise(0)).alias("active_rows"),
        F.sum(F.when(F.col("ActiveFlag") == False, 1).otherwise(0)).alias("inactive_rows"),
    )
    .orderBy(F.desc("item_count"))
)

item_name_exception_sample = (
    df_item
    .withColumn("ItemName_norm", F.upper(F.trim(F.coalesce(F.col("ItemName"), F.lit("")))))
    .filter(F.col("ItemName_norm").rlike(NAME_EXCEPTION_PATTERN))
    .select("ItemCode", "ItemName", "ItemType", "Department", "PriceLink", "ActiveFlag")
    .orderBy("ItemType", "ItemCode")
    .limit(100)
)

bag_item_sample = (
    df_item
    .withColumn("ItemName_norm", F.upper(F.trim(F.coalesce(F.col("ItemName"), F.lit("")))))
    .withColumn("PriceLink_norm", F.upper(F.trim(F.coalesce(F.col("PriceLink"), F.lit("")))))
    .filter(
        F.col("ItemCode").isin(BAG_ITEM_CODES)
        | F.col("ItemName_norm").rlike(BAG_NAME_PATTERN)
        | (F.col("PriceLink_norm") == "CARBAG")
    )
    .select("ItemCode", "ItemName", "ItemType", "PriceLink", "ActiveFlag")
    .orderBy("ItemCode")
    .limit(100)
)

display(item_profile)
display(itemtype_profile)
display(item_name_exception_sample)
display(bag_item_sample)

# COMMAND ----------

# DBTITLE 1,Build joined analysis frame and diagnose join quality
df_item_dim = (
    df_item
    .select(
        "ItemCode",
        "ItemName",
        F.trim(F.coalesce(F.col("ItemType"), F.lit(""))).alias("ItemType_norm"),
        "Department",
        "PriceLink",
        "DepartmentKeyFlag",
        "ActiveFlag",
        "ScaleFlag",
    )
)

df_analysis = (
    df_trans
    .select(
        "BasketId", "business_date", "HGGStore", "TerminalId", "TicketNumber", "SequenceId",
        "ItemCode", "TransactionType", "ReturnTicket", "CustomerCountFlag",
        "Quantity", "WeightQuantity", "NetAmount", "Price", "DepartmentId"
    )
    .join(df_item_dim, on="ItemCode", how="left")
    .withColumn("ItemName_norm", F.upper(F.trim(F.coalesce(F.col("ItemName"), F.lit("")))))
    .withColumn("PriceLink_norm", F.upper(F.trim(F.coalesce(F.col("PriceLink"), F.lit("")))))
    .withColumn(
        "has_itemmaster",
        F.col("ItemName").isNotNull()
        | (F.col("ItemType_norm") != "")
        | F.col("Department").isNotNull()
        | F.col("ActiveFlag").isNotNull()
    )
    .withColumn("signal_non_item_transaction_type", F.col("TransactionType") != F.lit("Item"))
    .withColumn("signal_return_ticket", F.coalesce(F.col("ReturnTicket"), F.lit(False)))
    .withColumn("signal_qty_le_zero", F.coalesce(F.col("Quantity"), F.lit(0)) <= 0)
    .withColumn("signal_net_le_zero", F.coalesce(F.col("NetAmount"), F.lit(0.0)) <= 0)
    .withColumn("signal_non_merch_itemtype", F.col("ItemType_norm").isin(EXCLUDED_ITEM_TYPES))
    .withColumn("signal_name_exception", F.col("ItemName_norm").rlike(NAME_EXCEPTION_PATTERN))
    .withColumn(
        "signal_bag",
        F.col("ItemCode").isin(BAG_ITEM_CODES)
        | F.col("ItemName_norm").rlike(BAG_NAME_PATTERN)
        | (F.col("PriceLink_norm") == "CARBAG")
    )
    .withColumn("signal_department_key_flag", F.coalesce(F.col("DepartmentKeyFlag"), F.lit(0)) != 0)
    .withColumn("signal_inactive_item", F.col("ActiveFlag") == F.lit(False))
    .withColumn("signal_null_itemname", F.col("ItemName").isNull() | (F.trim(F.col("ItemName")) == ""))
)

join_overview = df_analysis.agg(
    F.count("*").alias("row_count"),
    F.count_distinct("BasketId").alias("basket_count"),
    F.sum(F.when(F.col("has_itemmaster"), 1).otherwise(0)).alias("matched_rows"),
    F.sum(F.when(~F.col("has_itemmaster"), 1).otherwise(0)).alias("unmatched_rows"),
    F.count_distinct(F.when(~F.col("has_itemmaster"), F.col("ItemCode"))).alias("unmatched_item_codes"),
    F.sum(F.when(~F.col("has_itemmaster"), F.col("NetAmount")).otherwise(F.lit(0.0))).alias("unmatched_net_amount"),
    F.sum(F.when(~F.col("has_itemmaster"), F.col("Quantity")).otherwise(F.lit(0))).alias("unmatched_quantity"),
)

itemtype_impact = (
    df_analysis
    .filter(F.col("has_itemmaster"))
    .groupBy("ItemType_norm")
    .agg(
        F.count("*").alias("row_count"),
        F.count_distinct("BasketId").alias("basket_count"),
        F.sum("NetAmount").alias("total_net_amount"),
        F.sum("Quantity").alias("total_quantity"),
    )
    .orderBy(F.desc("row_count"))
)

unmatched_top = (
    df_analysis
    .filter(~F.col("has_itemmaster"))
    .groupBy("ItemCode")
    .agg(
        F.count("*").alias("row_count"),
        F.count_distinct("BasketId").alias("basket_count"),
        F.sum("NetAmount").alias("total_net_amount"),
        F.sum("Quantity").alias("total_quantity"),
    )
    .orderBy(F.desc("row_count"), F.desc(F.abs(F.col("total_net_amount"))))
    .limit(50)
)

sample_joined_rows = (
    df_analysis
    .select(
        "business_date", "BasketId", "ItemCode", "TransactionType", "ItemName", "ItemType_norm",
        "Quantity", "NetAmount", "ReturnTicket", "CustomerCountFlag", "has_itemmaster"
    )
    .orderBy(F.col("business_date").desc(), F.col("BasketId").desc())
    .limit(20)
)

display(join_overview)
display(itemtype_impact)
display(unmatched_top)
display(sample_joined_rows)

# COMMAND ----------

# DBTITLE 1,Quantify every exclusion signal
signal_specs = [
    ("non_item_transaction_type", F.col("signal_non_item_transaction_type")),
    ("return_ticket", F.col("signal_return_ticket")),
    ("qty_le_zero", F.col("signal_qty_le_zero")),
    ("net_le_zero", F.col("signal_net_le_zero")),
    ("non_merch_itemtype", F.col("signal_non_merch_itemtype")),
    ("name_exception", F.col("signal_name_exception")),
    ("bag", F.col("signal_bag")),
    ("department_key_flag", F.col("signal_department_key_flag")),
    ("inactive_item", F.col("signal_inactive_item")),
    ("null_itemname", F.col("signal_null_itemname")),
    ("unmatched_itemmaster", ~F.col("has_itemmaster")),
    ("customer_count_false", F.coalesce(F.col("CustomerCountFlag"), F.lit(False)) == F.lit(False)),
]

signal_agg_exprs = []
for signal_name, signal_condition in signal_specs:
    signal_agg_exprs.extend([
        F.sum(F.when(signal_condition, 1).otherwise(0)).alias(f"{signal_name}__line_count"),
        F.count_distinct(F.when(signal_condition, F.col("BasketId"))).alias(f"{signal_name}__basket_count"),
        F.count_distinct(F.when(signal_condition, F.col("ItemCode"))).alias(f"{signal_name}__item_code_count"),
        F.sum(F.when(signal_condition, F.col("NetAmount")).otherwise(F.lit(0.0))).alias(f"{signal_name}__net_amount"),
        F.sum(F.when(signal_condition, F.col("Quantity")).otherwise(F.lit(0))).alias(f"{signal_name}__quantity"),
    ])

signal_metrics = df_analysis.agg(*signal_agg_exprs).collect()[0].asDict()

signal_rows = []
for signal_name, _ in signal_specs:
    signal_rows.append((
        signal_name,
        int(signal_metrics[f"{signal_name}__line_count"] or 0),
        int(signal_metrics[f"{signal_name}__basket_count"] or 0),
        int(signal_metrics[f"{signal_name}__item_code_count"] or 0),
        float(signal_metrics[f"{signal_name}__net_amount"] or 0.0),
        float(signal_metrics[f"{signal_name}__quantity"] or 0),
    ))

signal_summary_df = spark.createDataFrame(
    signal_rows,
    ["signal", "line_count", "basket_count", "item_code_count", "net_amount", "quantity"],
).withColumn("abs_net_amount", F.abs(F.col("net_amount")))

display(signal_summary_df.orderBy(F.desc("line_count"), F.desc("abs_net_amount")))

# COMMAND ----------

# DBTITLE 1,Compare candidate valid-sale rules
signal_non_merchandise = (
    F.col("signal_non_merch_itemtype")
    | F.col("signal_name_exception")
    | F.col("signal_bag")
)

rule_specs = [
    (
        "A_merchandise_match_only",
        (F.col("TransactionType") == "Item")
        & F.col("has_itemmaster")
        & (~signal_non_merchandise)
    ),
    (
        "B_add_positive_qty_and_amount",
        (F.col("TransactionType") == "Item")
        & F.col("has_itemmaster")
        & (~signal_non_merchandise)
        & (F.col("Quantity") > 0)
        & (F.col("NetAmount") > 0)
    ),
    (
        "C_add_return_exclusion_strict_match",
        (F.col("TransactionType") == "Item")
        & F.col("has_itemmaster")
        & (~signal_non_merchandise)
        & (F.col("Quantity") > 0)
        & (F.col("NetAmount") > 0)
        & (~F.col("signal_return_ticket"))
    ),
    (
        "D_conservative_keep_unmatched",
        (F.col("TransactionType") == "Item")
        & (~F.col("signal_return_ticket"))
        & (F.col("Quantity") > 0)
        & (F.col("NetAmount") > 0)
        & ((~F.col("has_itemmaster")) | (~signal_non_merchandise))
    ),
]

rule_agg_exprs = [
    F.count("*").alias("total_lines"),
    F.count_distinct("BasketId").alias("total_baskets"),
    F.count_distinct("ItemCode").alias("total_item_codes"),
    F.sum("NetAmount").alias("total_net_amount"),
    F.sum("Quantity").alias("total_quantity"),
]

for rule_name, rule_condition in rule_specs:
    rule_agg_exprs.extend([
        F.sum(F.when(rule_condition, 1).otherwise(0)).alias(f"{rule_name}__retained_lines"),
        F.count_distinct(F.when(rule_condition, F.col("BasketId"))).alias(f"{rule_name}__retained_baskets"),
        F.count_distinct(F.when(rule_condition, F.col("ItemCode"))).alias(f"{rule_name}__retained_item_codes"),
        F.sum(F.when(rule_condition, F.col("NetAmount")).otherwise(F.lit(0.0))).alias(f"{rule_name}__retained_net_amount"),
        F.sum(F.when(rule_condition, F.col("Quantity")).otherwise(F.lit(0))).alias(f"{rule_name}__retained_quantity"),
    ])

rule_metrics = df_analysis.agg(*rule_agg_exprs).collect()[0].asDict()

total_lines = int(rule_metrics["total_lines"])
total_baskets = int(rule_metrics["total_baskets"])
total_item_codes = int(rule_metrics["total_item_codes"])
total_net_amount = float(rule_metrics["total_net_amount"] or 0.0)
total_quantity = float(rule_metrics["total_quantity"] or 0)

rule_rows = []
for rule_name, _ in rule_specs:
    retained_lines = int(rule_metrics[f"{rule_name}__retained_lines"] or 0)
    retained_baskets = int(rule_metrics[f"{rule_name}__retained_baskets"] or 0)
    retained_item_codes = int(rule_metrics[f"{rule_name}__retained_item_codes"] or 0)
    retained_net_amount = float(rule_metrics[f"{rule_name}__retained_net_amount"] or 0.0)
    retained_quantity = float(rule_metrics[f"{rule_name}__retained_quantity"] or 0)

    rule_rows.append((
        rule_name,
        retained_lines,
        total_lines - retained_lines,
        retained_baskets,
        total_baskets - retained_baskets,
        retained_item_codes,
        total_item_codes - retained_item_codes,
        retained_net_amount,
        total_net_amount - retained_net_amount,
        retained_quantity,
        total_quantity - retained_quantity,
    ))

rule_summary_df = spark.createDataFrame(
    rule_rows,
    [
        "rule_name",
        "retained_lines",
        "removed_lines",
        "retained_baskets",
        "baskets_without_retained_lines",
        "retained_item_codes",
        "item_codes_not_retained",
        "retained_net_amount",
        "removed_net_amount",
        "retained_quantity",
        "removed_quantity",
    ],
)

display(rule_summary_df)

print("Recommended interpretation:")
print("* Use rule C when the business wants a strict, merchandise-only sales definition fully grounded in itemmaster.")
print("* Use rule D when the business wants a conservative definition that still excludes obvious invalid/non-merch lines but avoids auto-dropping historical codes missing from the current itemmaster snapshot.")
print("* Do not use ActiveFlag as a historical line filter.")
print("* Use CustomerCountFlag only for ticket-count style KPIs, not as a line-sales validity filter.")

# COMMAND ----------

# DBTITLE 1,Explain what gets removed and basket-level impact
recommended_valid_line = (
    (F.col("TransactionType") == "Item")
    & (~F.col("signal_return_ticket"))
    & (F.col("Quantity") > 0)
    & (F.col("NetAmount") > 0)
    & ((~F.col("has_itemmaster")) | (~(F.col("signal_non_merch_itemtype") | F.col("signal_name_exception") | F.col("signal_bag"))))
)

primary_exclusion_reason = (
    F.when(F.col("TransactionType") != "Item", F.lit("non_item_transaction_type"))
    .when(F.col("signal_return_ticket"), F.lit("return_ticket"))
    .when(F.col("signal_bag"), F.lit("bag"))
    .when(F.col("signal_non_merch_itemtype"), F.lit("non_merch_itemtype"))
    .when(F.col("signal_name_exception"), F.lit("name_exception"))
    .when(F.col("Quantity") <= 0, F.lit("non_positive_quantity"))
    .when(F.col("NetAmount") <= 0, F.lit("non_positive_net_amount"))
    .otherwise(F.lit("retained_under_recommended_rule"))
)

df_reasoned = df_analysis.withColumn("primary_exclusion_reason", primary_exclusion_reason)

impact_by_reason = (
    df_reasoned
    .groupBy("primary_exclusion_reason")
    .agg(
        F.count("*").alias("line_count"),
        F.count_distinct("BasketId").alias("basket_count"),
        F.count_distinct("ItemCode").alias("item_code_count"),
        F.sum("NetAmount").alias("total_net_amount"),
        F.sum("Quantity").alias("total_quantity"),
    )
    .orderBy(F.desc("line_count"), F.desc(F.abs(F.col("total_net_amount"))))
)

removed_items_top = (
    df_reasoned
    .filter(~recommended_valid_line)
    .groupBy("ItemCode", "ItemName", "primary_exclusion_reason")
    .agg(
        F.count("*").alias("line_count"),
        F.count_distinct("BasketId").alias("basket_count"),
        F.sum("NetAmount").alias("total_net_amount"),
        F.sum("Quantity").alias("total_quantity"),
    )
    .orderBy(F.desc("line_count"), F.desc(F.abs(F.col("total_net_amount"))))
    .limit(100)
)

basket_level = (
    df_analysis
    .groupBy("BasketId")
    .agg(
        F.max(F.when(recommended_valid_line, 1).otherwise(0)).alias("has_valid_line"),
        F.max(F.when(~recommended_valid_line, 1).otherwise(0)).alias("has_removed_line"),
        F.sum("NetAmount").alias("basket_net_amount_total"),
        F.sum(F.when(recommended_valid_line, F.col("NetAmount")).otherwise(F.lit(0.0))).alias("basket_net_amount_retained"),
        F.sum(F.when(~recommended_valid_line, F.col("NetAmount")).otherwise(F.lit(0.0))).alias("basket_net_amount_removed"),
        F.max(F.when(F.coalesce(F.col("CustomerCountFlag"), F.lit(False)), 1).otherwise(0)).alias("any_customer_count_true"),
    )
)

basket_summary = basket_level.agg(
    F.count("*").alias("total_baskets"),
    F.sum(F.when(F.col("has_valid_line") == 1, 1).otherwise(0)).alias("baskets_with_any_valid_line"),
    F.sum(F.when((F.col("has_valid_line") == 1) & (F.col("has_removed_line") == 1), 1).otherwise(0)).alias("mixed_baskets"),
    F.sum(F.when(F.col("has_valid_line") == 0, 1).otherwise(0)).alias("fully_removed_baskets"),
    F.sum("basket_net_amount_total").alias("total_basket_net_amount"),
    F.sum("basket_net_amount_retained").alias("retained_basket_net_amount"),
    F.sum("basket_net_amount_removed").alias("removed_basket_net_amount"),
    F.sum(F.when(F.col("any_customer_count_true") == 1, 1).otherwise(0)).alias("baskets_with_customer_count_flag_true"),
)

display(impact_by_reason)
display(removed_items_top)
display(basket_summary)