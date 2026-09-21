# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Configuración summary
from pyspark.sql import functions as F

TRANS_TABLE = "insightsops_sandbox.jorge_merlo.trans_basket_tonys"


# COMMAND ----------

# DBTITLE 1,Construir y mostrar summary reconciliado
df_tonys_summary = spark.sql(f"""
WITH line_all AS (
  SELECT
    business_date AS Date,
    YEAR(business_date) AS Year,
    date_format(business_date, 'yyyy-MM') AS YearMonth,
    CAST(HGGStore AS STRING) AS Store,
    ticket_key,
    SequenceId,
    ItemCode,
    ItemName,
    DepartmentId,
    TransactionType,
    COALESCE(IsLotteryProduct, FALSE) AS IsLotteryProduct,
    IsConsumerProduct,
    Quantity,
    NetAmount,
    ExtendedCost,
    estimated_margin
  FROM {TRANS_TABLE}
),
line_non_lottery AS (
  SELECT *
  FROM line_all
  WHERE IsLotteryProduct IS FALSE
),
ticket_product_count AS (
  SELECT
    ticket_key,
    COUNT(DISTINCT CASE WHEN IsConsumerProduct IS TRUE THEN ItemCode END) AS distinct_consumer_items
  FROM line_non_lottery
  GROUP BY ticket_key
),
ticket_financials AS (
  SELECT
    ticket_key,
    MIN(Date) AS Date,
    MIN(Year) AS Year,
    MIN(YearMonth) AS YearMonth,
    MIN(Store) AS Store,
    SUM(NetAmount) AS ticket_net_amount,
    SUM(CASE WHEN IsConsumerProduct IS TRUE THEN NetAmount ELSE 0 END) AS ticket_consumer_net_amount,
    SUM(CASE WHEN COALESCE(IsConsumerProduct, FALSE) IS FALSE THEN NetAmount ELSE 0 END) AS ticket_non_consumer_net_amount,
    SUM(ExtendedCost) AS ticket_extended_cost,
    SUM(estimated_margin) AS ticket_estimated_margin,
    SUM(CASE WHEN IsConsumerProduct IS TRUE THEN estimated_margin ELSE 0 END) AS ticket_consumer_estimated_margin,
    SUM(CASE WHEN COALESCE(IsConsumerProduct, FALSE) IS FALSE THEN estimated_margin ELSE 0 END) AS ticket_non_consumer_estimated_margin,
    SUM(Quantity) AS ticket_quantity_total,
    SUM(CASE WHEN IsConsumerProduct IS TRUE THEN Quantity ELSE 0 END) AS ticket_consumer_quantity,
    SUM(CASE WHEN COALESCE(IsConsumerProduct, FALSE) IS FALSE THEN Quantity ELSE 0 END) AS ticket_non_consumer_quantity,
    COUNT(*) AS ticket_transaction_count,
    SUM(CASE WHEN IsConsumerProduct IS TRUE THEN 1 ELSE 0 END) AS consumer_transaction_lines,
    SUM(CASE WHEN COALESCE(IsConsumerProduct, FALSE) IS FALSE THEN 1 ELSE 0 END) AS non_consumer_transaction_lines
  FROM line_non_lottery
  GROUP BY ticket_key
),
ticket_mission AS (
  SELECT
    f.ticket_key,
    f.Date,
    f.Year,
    f.YearMonth,
    f.Store,
    p.distinct_consumer_items,
    CASE
      WHEN p.distinct_consumer_items = 0 THEN 'UNCLASSIFIED_NO_CONSUMER_PRODUCT'
      WHEN p.distinct_consumer_items BETWEEN 1 AND 4 THEN 'Small / Convenience'
      WHEN p.distinct_consumer_items BETWEEN 5 AND 11 THEN 'Medium Basket'
      WHEN p.distinct_consumer_items BETWEEN 12 AND 21 THEN 'Large Basket'
      ELSE 'Stock-up / Full Basket'
    END AS Mission,
    f.ticket_net_amount,
    f.ticket_consumer_net_amount,
    f.ticket_non_consumer_net_amount,
    f.ticket_extended_cost,
    f.ticket_estimated_margin,
    f.ticket_consumer_estimated_margin,
    f.ticket_non_consumer_estimated_margin,
    f.ticket_quantity_total,
    f.ticket_consumer_quantity,
    f.ticket_non_consumer_quantity,
    f.ticket_transaction_count,
    f.consumer_transaction_lines,
    f.non_consumer_transaction_lines
  FROM ticket_financials f
  INNER JOIN ticket_product_count p
    ON f.ticket_key = p.ticket_key
),
classified_summary AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'CLASSIFIED_MISSION' AS bucket,
    COUNT(*) AS tickets,
    SUM(ticket_net_amount) AS net_sales_total,
    SUM(ticket_consumer_net_amount) AS net_sales_consumer,
    SUM(ticket_non_consumer_net_amount) AS net_sales_non_consumer,
    SUM(ticket_extended_cost) AS extended_cost_total,
    SUM(ticket_estimated_margin) AS estimated_margin_total,
    SUM(ticket_consumer_estimated_margin) AS estimated_margin_consumer,
    SUM(ticket_non_consumer_estimated_margin) AS estimated_margin_non_consumer,
    SUM(ticket_quantity_total) AS quantity_total,
    SUM(ticket_consumer_quantity) AS consumer_quantity,
    SUM(ticket_non_consumer_quantity) AS non_consumer_quantity,
    SUM(ticket_transaction_count) AS transaction_lines_total,
    SUM(consumer_transaction_lines) AS consumer_transaction_lines,
    SUM(non_consumer_transaction_lines) AS non_consumer_transaction_lines,
    ROUND(AVG(ticket_net_amount), 6) AS avg_ticket,
    ROUND(AVG(ticket_transaction_count), 6) AS avg_transaction_count,
    ROUND(AVG(distinct_consumer_items), 6) AS avg_distinct_consumer_items
  FROM ticket_mission
  WHERE Mission IN (
    'Small / Convenience',
    'Medium Basket',
    'Large Basket',
    'Stock-up / Full Basket'
  )
  GROUP BY Year, YearMonth, Store, Mission
),
unclassified_summary AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'UNCLASSIFIED_NO_CONSUMER_PRODUCT' AS bucket,
    COUNT(*) AS tickets,
    SUM(ticket_net_amount) AS net_sales_total,
    SUM(ticket_consumer_net_amount) AS net_sales_consumer,
    SUM(ticket_non_consumer_net_amount) AS net_sales_non_consumer,
    SUM(ticket_extended_cost) AS extended_cost_total,
    SUM(ticket_estimated_margin) AS estimated_margin_total,
    SUM(ticket_consumer_estimated_margin) AS estimated_margin_consumer,
    SUM(ticket_non_consumer_estimated_margin) AS estimated_margin_non_consumer,
    SUM(ticket_quantity_total) AS quantity_total,
    SUM(ticket_consumer_quantity) AS consumer_quantity,
    SUM(ticket_non_consumer_quantity) AS non_consumer_quantity,
    SUM(ticket_transaction_count) AS transaction_lines_total,
    SUM(consumer_transaction_lines) AS consumer_transaction_lines,
    SUM(non_consumer_transaction_lines) AS non_consumer_transaction_lines,
    ROUND(AVG(ticket_net_amount), 6) AS avg_ticket,
    ROUND(AVG(ticket_transaction_count), 6) AS avg_transaction_count,
    ROUND(AVG(distinct_consumer_items), 6) AS avg_distinct_consumer_items
  FROM ticket_mission
  WHERE Mission = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT'
  GROUP BY Year, YearMonth, Store, Mission
),
lottery_summary AS (
  SELECT
    Year,
    YearMonth,
    Store,
    'NOT_APPLICABLE' AS Mission,
    'LOTTERY' AS bucket,
    COUNT(DISTINCT ticket_key) AS tickets,
    SUM(NetAmount) AS net_sales_total,
    CAST(0 AS DOUBLE) AS net_sales_consumer,
    SUM(NetAmount) AS net_sales_non_consumer,
    SUM(ExtendedCost) AS extended_cost_total,
    SUM(estimated_margin) AS estimated_margin_total,
    CAST(0 AS DOUBLE) AS estimated_margin_consumer,
    SUM(estimated_margin) AS estimated_margin_non_consumer,
    SUM(Quantity) AS quantity_total,
    CAST(0 AS BIGINT) AS consumer_quantity,
    SUM(Quantity) AS non_consumer_quantity,
    COUNT(*) AS transaction_lines_total,
    CAST(0 AS BIGINT) AS consumer_transaction_lines,
    COUNT(*) AS non_consumer_transaction_lines,
    ROUND(SUM(NetAmount) / NULLIF(COUNT(DISTINCT ticket_key), 0), 6) AS avg_ticket,
    ROUND(COUNT(*) / NULLIF(COUNT(DISTINCT ticket_key), 0), 6) AS avg_transaction_count,
    CAST(NULL AS DOUBLE) AS avg_distinct_consumer_items
  FROM line_all
  WHERE IsLotteryProduct IS TRUE
  GROUP BY Year, YearMonth, Store
),
detail_summary AS (
  SELECT * FROM classified_summary
  UNION ALL
  SELECT * FROM unclassified_summary
  UNION ALL
  SELECT * FROM lottery_summary
),
all_store_summary AS (
  SELECT
    Year,
    YearMonth,
    'ALL' AS Store,
    Mission,
    bucket,
    SUM(tickets) AS tickets,
    SUM(net_sales_total) AS net_sales_total,
    SUM(net_sales_consumer) AS net_sales_consumer,
    SUM(net_sales_non_consumer) AS net_sales_non_consumer,
    SUM(extended_cost_total) AS extended_cost_total,
    SUM(estimated_margin_total) AS estimated_margin_total,
    SUM(estimated_margin_consumer) AS estimated_margin_consumer,
    SUM(estimated_margin_non_consumer) AS estimated_margin_non_consumer,
    SUM(quantity_total) AS quantity_total,
    SUM(consumer_quantity) AS consumer_quantity,
    SUM(non_consumer_quantity) AS non_consumer_quantity,
    SUM(transaction_lines_total) AS transaction_lines_total,
    SUM(consumer_transaction_lines) AS consumer_transaction_lines,
    SUM(non_consumer_transaction_lines) AS non_consumer_transaction_lines,
    ROUND(SUM(avg_ticket * tickets) / NULLIF(SUM(tickets), 0), 6) AS avg_ticket,
    ROUND(SUM(avg_transaction_count * tickets) / NULLIF(SUM(tickets), 0), 6) AS avg_transaction_count,
    CASE
      WHEN SUM(CASE WHEN avg_distinct_consumer_items IS NOT NULL THEN tickets ELSE 0 END) = 0 THEN CAST(NULL AS DOUBLE)
      ELSE ROUND(
        SUM(COALESCE(avg_distinct_consumer_items, 0) * tickets)
        / SUM(CASE WHEN avg_distinct_consumer_items IS NOT NULL THEN tickets ELSE 0 END),
        6
      )
    END AS avg_distinct_consumer_items
  FROM detail_summary
  GROUP BY Year, YearMonth, Mission, bucket
)
SELECT *
FROM detail_summary
UNION ALL
SELECT *
FROM all_store_summary
""")

df_tonys_summary.createOrReplaceTempView("df_tonys_summary")

display(
    df_tonys_summary.orderBy(
        "YearMonth",
        "Store",
        F.when(F.col("bucket") == "CLASSIFIED_MISSION", 1)
         .when(F.col("bucket") == "UNCLASSIFIED_NO_CONSUMER_PRODUCT", 2)
         .when(F.col("bucket") == "LOTTERY", 3)
         .otherwise(99),
        F.when(F.col("Mission") == "Small / Convenience", 1)
         .when(F.col("Mission") == "Medium Basket", 2)
         .when(F.col("Mission") == "Large Basket", 3)
         .when(F.col("Mission") == "Stock-up / Full Basket", 4)
         .when(F.col("Mission") == "UNCLASSIFIED_NO_CONSUMER_PRODUCT", 5)
         .otherwise(99)
    ).limit(50)
)


# COMMAND ----------

# DBTITLE 1,Validar totales por año contra trans basket
validation_by_year_df = spark.sql(f"""
WITH transbasket_year AS (
  SELECT
    YEAR(business_date) AS Year,
    ROUND(SUM(NetAmount), 2) AS trans_net_sales,
    ROUND(SUM(ExtendedCost), 2) AS trans_extended_cost,
    ROUND(SUM(estimated_margin), 2) AS trans_estimated_margin,
    SUM(Quantity) AS trans_quantity,
    COUNT(DISTINCT ticket_key) AS trans_tickets,
    COUNT(*) AS trans_transaction_lines
  FROM {TRANS_TABLE}
  GROUP BY YEAR(business_date)
), summary_year AS (
  SELECT
    Year,
    ROUND(SUM(net_sales_total), 2) AS summary_net_sales,
    ROUND(SUM(extended_cost_total), 2) AS summary_extended_cost,
    ROUND(SUM(estimated_margin_total), 2) AS summary_estimated_margin,
    SUM(quantity_total) AS summary_quantity,
    SUM(tickets) AS summary_tickets,
    SUM(transaction_lines_total) AS summary_transaction_lines
  FROM df_tonys_summary
  GROUP BY Year
)
SELECT
  t.Year,
  t.trans_net_sales,
  s.summary_net_sales,
  ROUND(t.trans_net_sales - s.summary_net_sales, 2) AS net_sales_gap,
  t.trans_extended_cost,
  s.summary_extended_cost,
  ROUND(t.trans_extended_cost - s.summary_extended_cost, 2) AS extended_cost_gap,
  t.trans_estimated_margin,
  s.summary_estimated_margin,
  ROUND(t.trans_estimated_margin - s.summary_estimated_margin, 2) AS estimated_margin_gap,
  t.trans_quantity,
  s.summary_quantity,
  t.trans_quantity - s.summary_quantity AS quantity_gap,
  t.trans_tickets,
  s.summary_tickets,
  t.trans_tickets - s.summary_tickets AS ticket_gap,
  t.trans_transaction_lines,
  s.summary_transaction_lines,
  t.trans_transaction_lines - s.summary_transaction_lines AS transaction_line_gap
FROM transbasket_year t
INNER JOIN summary_year s
  ON t.Year = s.Year
ORDER BY t.Year
""")

display(validation_by_year_df)


# COMMAND ----------

# DBTITLE 1,Exportar a Unity Catalog — PowerBI
# MAGIC %md
# MAGIC ## Exportar a Unity Catalog — PowerBI
# MAGIC
# MAGIC Escribe `df_tonys_summary` en la tabla Delta `insightsops_sandbox.jorge_merlo.el_rancho_mission_summary_powerbi_jan_jul_2024_2026`.

# COMMAND ----------

# DBTITLE 1,Escribir tabla PowerBI
OUTPUT_TABLE = "insightsops_sandbox.jorge_merlo.tonys_mission_summary_powerbi_2024_2026"

(
    df_tonys_summary
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(OUTPUT_TABLE)
)

print(f"✓ Tabla escrita: {OUTPUT_TABLE}")
print(f"  Filas: {df_tonys_summary.count():,}")


# COMMAND ----------

# DBTITLE 1,Enfoque category mission con ajustes
# MAGIC %md
# MAGIC ### Implementación — `category_mission_summary` con categorías artificiales
# MAGIC
# MAGIC Se siguen principalmente cuatro reglas:
# MAGIC
# MAGIC * el extracto analítico conserva `Store` al nivel tienda, agrega un roll-up explícito con `Store = 'ALL'` y además incorpora `Mission = 'ALL'` como roll-up sobre las misiones clasificadas
# MAGIC * la jerarquía comercial real (`CATEGORY` / `SUBCATEGORY`) sigue basada solo en `IsConsumerProduct = true`; cuando no se resuelve la jerarquía, las líneas consumer quedan en placeholders técnicos `UNMAPPED_CATEGORY` / `UNMAPPED_SUBCATEGORY`
# MAGIC * las líneas `IsConsumerProduct = false` de tickets clasificados se capturan en una categoría técnica artificial `NON_CONSUMER_ADJUSTMENT`, sin forzarlas dentro de la jerarquía comercial real
# MAGIC * los tickets sin consumer items se capturan además en otra categoría técnica artificial `UNCLASSIFIED_NO_CONSUMER_PRODUCT`
# MAGIC
# MAGIC `LOTTERY` permanece fuera de esta jerarquía y sigue viviendo solo en el summary reconciliado.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Configuración category mission
TRANS_TABLE = "insightsops_sandbox.jorge_merlo.trans_basket_tonys"
ITEMMASTER_TABLE = "insightsops_silver.sales.itemmaster"
SUBCATEGORY_TABLE = "insightsops_silver.sales.subcategory"
CATEGORY_TABLE = "insightsops_silver.sales.category"

ARTIFICIAL_CATEGORY_CODE = "NON_CONSUMER_ADJUSTMENT"
ARTIFICIAL_CATEGORY_NAME = "NON_CONSUMER_ADJUSTMENT"
UNCLASSIFIED_CATEGORY_CODE = "UNCLASSIFIED_NO_CONSUMER_PRODUCT"
UNCLASSIFIED_CATEGORY_NAME = "UNCLASSIFIED_NO_CONSUMER_PRODUCT"
UNMAPPED_CATEGORY_CODE = "UNMAPPED_CATEGORY"
UNMAPPED_CATEGORY_NAME = "UNMAPPED_CATEGORY"
UNMAPPED_SUBCATEGORY_CODE = "UNMAPPED_SUBCATEGORY"
UNMAPPED_SUBCATEGORY_NAME = "UNMAPPED_SUBCATEGORY"

print("Configuración category_mission_summary lista")
print(f" - TRANS_TABLE: {TRANS_TABLE}")
print(f" - ITEMMASTER_TABLE: {ITEMMASTER_TABLE}")
print(f" - SUBCATEGORY_TABLE: {SUBCATEGORY_TABLE}")
print(f" - CATEGORY_TABLE: {CATEGORY_TABLE}")
print(f" - Categoría artificial ajustes: {ARTIFICIAL_CATEGORY_CODE}")
print(f" - Categoría artificial unclassified: {UNCLASSIFIED_CATEGORY_CODE}")

# COMMAND ----------

# DBTITLE 1,Construir bases jerarquía y ajustes
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW df_line_non_lottery_category_base AS
SELECT
  business_date AS Date,
  YEAR(business_date) AS Year,
  date_format(business_date, 'yyyy-MM') AS YearMonth,
  CAST(HGGStore AS STRING) AS Store,
  ticket_key,
  SequenceId,
  ItemCode,
  ItemName,
  DepartmentId,
  TransactionType,
  COALESCE(IsLotteryProduct, FALSE) AS IsLotteryProduct,
  IsConsumerProduct,
  Quantity,
  NetAmount,
  ExtendedCost,
  estimated_margin
FROM {TRANS_TABLE}
WHERE COALESCE(IsLotteryProduct, FALSE) IS FALSE
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW df_ticket_consumer_profile_category_base AS
SELECT
  ticket_key,
  MIN(Date) AS Date,
  MIN(Year) AS Year,
  MIN(YearMonth) AS YearMonth,
  MIN(Store) AS Store,
  COUNT(DISTINCT CASE WHEN IsConsumerProduct IS TRUE THEN ItemCode END) AS distinct_consumer_items
FROM df_line_non_lottery_category_base
GROUP BY ticket_key
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW df_ticket_mission_category_base AS
SELECT
  ticket_key,
  Date,
  Year,
  YearMonth,
  Store,
  distinct_consumer_items,
  CASE
    WHEN distinct_consumer_items BETWEEN 1 AND 4 THEN 'Small / Convenience'
    WHEN distinct_consumer_items BETWEEN 5 AND 11 THEN 'Medium Basket'
    WHEN distinct_consumer_items BETWEEN 12 AND 21 THEN 'Large Basket'
    ELSE 'Stock-up / Full Basket'
  END AS Mission
FROM df_ticket_consumer_profile_category_base
WHERE distinct_consumer_items > 0
""")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW df_line_consumer_enriched_summary AS
WITH im_deduped AS (
  SELECT *
  FROM (
    SELECT
      ItemCode,
      subcategory_code_clean AS SubCategoryKey,
      ROW_NUMBER() OVER (PARTITION BY ItemCode ORDER BY _snapshot_date DESC) AS rn
    FROM {ITEMMASTER_TABLE}
  )
  WHERE rn = 1
)
SELECT
  l.ticket_key,
  t.Year,
  t.YearMonth,
  t.Store,
  t.Mission,
  l.ItemCode,
  COALESCE(TRIM(sc.SubcategoryCode), '{UNMAPPED_SUBCATEGORY_CODE}') AS SubcategoryCode,
  COALESCE(NULLIF(TRIM(sc.SubCategoryName), ''), '{UNMAPPED_SUBCATEGORY_NAME}') AS SubCategoryName,
  COALESCE(TRIM(cat.CategoryCode), '{UNMAPPED_CATEGORY_CODE}') AS CategoryCode,
  COALESCE(NULLIF(TRIM(cat.CategoryName), ''), '{UNMAPPED_CATEGORY_NAME}') AS CategoryName,
  l.NetAmount,
  l.ExtendedCost,
  l.estimated_margin,
  l.Quantity
FROM df_line_non_lottery_category_base l
INNER JOIN df_ticket_mission_category_base t
  ON l.ticket_key = t.ticket_key
LEFT JOIN im_deduped im
  ON l.ItemCode = im.ItemCode
LEFT JOIN {SUBCATEGORY_TABLE} sc
  ON im.SubCategoryKey = TRIM(sc.SubcategoryCode)
LEFT JOIN {CATEGORY_TABLE} cat
  ON sc.CategoryCode = TRIM(cat.CategoryCode)
WHERE l.IsConsumerProduct IS TRUE
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW df_non_consumer_adjustment_lines AS
SELECT
  t.ticket_key,
  t.Year,
  t.YearMonth,
  t.Store,
  t.Mission,
  l.SequenceId,
  l.TransactionType,
  l.DepartmentId,
  l.ItemCode,
  l.ItemName,
  l.Quantity,
  l.NetAmount,
  l.ExtendedCost,
  l.estimated_margin,
  CASE
    WHEN l.TransactionType = 'Item' AND l.ItemCode IS NOT NULL
      THEN CONCAT('ITEM|', CAST(l.ItemCode AS STRING))
    ELSE CONCAT(
      COALESCE(l.TransactionType, 'UNKNOWN'),
      '|DEPT|',
      COALESCE(CAST(l.DepartmentId AS STRING), 'NULL')
    )
  END AS ArtificialSubCategoryCode,
  CASE
    WHEN l.TransactionType = 'Item' AND COALESCE(TRIM(l.ItemName), '') <> ''
      THEN TRIM(l.ItemName)
    WHEN l.TransactionType = 'Item' AND l.ItemCode IS NOT NULL
      THEN CONCAT('ITEM ', CAST(l.ItemCode AS STRING))
    ELSE CONCAT(
      COALESCE(l.TransactionType, 'UNKNOWN'),
      ' | Dept ',
      COALESCE(CAST(l.DepartmentId AS STRING), 'NULL')
    )
  END AS ArtificialSubCategoryName
FROM df_line_non_lottery_category_base l
INNER JOIN df_ticket_mission_category_base t
  ON l.ticket_key = t.ticket_key
WHERE COALESCE(l.IsConsumerProduct, FALSE) IS FALSE
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW df_unclassified_non_consumer_lines AS
SELECT
  p.ticket_key,
  p.Year,
  p.YearMonth,
  p.Store,
  'UNCLASSIFIED_NO_CONSUMER_PRODUCT' AS Mission,
  l.SequenceId,
  l.TransactionType,
  l.DepartmentId,
  l.ItemCode,
  l.ItemName,
  l.Quantity,
  l.NetAmount,
  l.ExtendedCost,
  l.estimated_margin,
  CASE
    WHEN l.TransactionType = 'Item' AND l.ItemCode IS NOT NULL
      THEN CONCAT('ITEM|', CAST(l.ItemCode AS STRING))
    ELSE CONCAT(
      COALESCE(l.TransactionType, 'UNKNOWN'),
      '|DEPT|',
      COALESCE(CAST(l.DepartmentId AS STRING), 'NULL')
    )
  END AS ArtificialSubCategoryCode,
  CASE
    WHEN l.TransactionType = 'Item' AND COALESCE(TRIM(l.ItemName), '') <> ''
      THEN TRIM(l.ItemName)
    WHEN l.TransactionType = 'Item' AND l.ItemCode IS NOT NULL
      THEN CONCAT('ITEM ', CAST(l.ItemCode AS STRING))
    ELSE CONCAT(
      COALESCE(l.TransactionType, 'UNKNOWN'),
      ' | Dept ',
      COALESCE(CAST(l.DepartmentId AS STRING), 'NULL')
    )
  END AS ArtificialSubCategoryName
FROM df_line_non_lottery_category_base l
INNER JOIN df_ticket_consumer_profile_category_base p
  ON l.ticket_key = p.ticket_key
WHERE p.distinct_consumer_items = 0
  AND COALESCE(l.IsConsumerProduct, FALSE) IS FALSE
""")

print("Vistas base creadas para category_mission_summary")

category_input_audit_df = spark.sql("""
SELECT
  'NON_CONSUMER_ADJUSTMENT' AS artificial_category,
  Mission,
  COUNT(DISTINCT ticket_key) AS tickets,
  COUNT(*) AS lines,
  ROUND(SUM(NetAmount), 2) AS net_sales
FROM df_non_consumer_adjustment_lines
GROUP BY Mission
UNION ALL
SELECT
  'UNCLASSIFIED_NO_CONSUMER_PRODUCT' AS artificial_category,
  Mission,
  COUNT(DISTINCT ticket_key) AS tickets,
  COUNT(*) AS lines,
  ROUND(SUM(NetAmount), 2) AS net_sales
FROM df_unclassified_non_consumer_lines
GROUP BY Mission
ORDER BY artificial_category, Mission
""")

display(category_input_audit_df)


# COMMAND ----------

# DBTITLE 1,Construir y mostrar category mission summary
df_tonys_category_mission_summary = spark.sql(f"""
WITH real_base AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    ticket_key,
    CategoryCode,
    CategoryName,
    SubcategoryCode AS SubCategoryCode,
    SubCategoryName,
    NetAmount,
    ExtendedCost,
    estimated_margin,
    Quantity
  FROM df_line_consumer_enriched_summary
  WHERE CategoryCode IS NOT NULL
),
real_category_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'CATEGORY' AS aggregation_level,
    CategoryCode,
    CategoryName,
    NULL AS SubCategoryCode,
    'ALL' AS SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*) AS transaction_lines,
    SUM(NetAmount) AS net_sales,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(Quantity) AS consumer_quantity
  FROM real_base
  GROUP BY Year, YearMonth, Store, Mission, CategoryCode, CategoryName
),
real_subcategory_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'SUBCATEGORY' AS aggregation_level,
    CategoryCode,
    CategoryName,
    SubCategoryCode,
    SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*) AS transaction_lines,
    SUM(NetAmount) AS net_sales,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(Quantity) AS consumer_quantity
  FROM real_base
  GROUP BY Year, YearMonth, Store, Mission, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
),
adjustment_base AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    ticket_key,
    ArtificialSubCategoryCode AS SubCategoryCode,
    ArtificialSubCategoryName AS SubCategoryName,
    NetAmount,
    ExtendedCost,
    estimated_margin
  FROM df_non_consumer_adjustment_lines
),
adjustment_category_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'CATEGORY' AS aggregation_level,
    '{ARTIFICIAL_CATEGORY_CODE}' AS CategoryCode,
    '{ARTIFICIAL_CATEGORY_NAME}' AS CategoryName,
    NULL AS SubCategoryCode,
    'ALL' AS SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*) AS transaction_lines,
    SUM(NetAmount) AS net_sales,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    CAST(0 AS BIGINT) AS consumer_quantity
  FROM adjustment_base
  GROUP BY Year, YearMonth, Store, Mission
),
adjustment_subcategory_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'SUBCATEGORY' AS aggregation_level,
    '{ARTIFICIAL_CATEGORY_CODE}' AS CategoryCode,
    '{ARTIFICIAL_CATEGORY_NAME}' AS CategoryName,
    SubCategoryCode,
    SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*) AS transaction_lines,
    SUM(NetAmount) AS net_sales,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    CAST(0 AS BIGINT) AS consumer_quantity
  FROM adjustment_base
  GROUP BY Year, YearMonth, Store, Mission, SubCategoryCode, SubCategoryName
),
unclassified_base AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    ticket_key,
    ArtificialSubCategoryCode AS SubCategoryCode,
    ArtificialSubCategoryName AS SubCategoryName,
    NetAmount,
    ExtendedCost,
    estimated_margin
  FROM df_unclassified_non_consumer_lines
),
unclassified_category_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'CATEGORY' AS aggregation_level,
    '{UNCLASSIFIED_CATEGORY_CODE}' AS CategoryCode,
    '{UNCLASSIFIED_CATEGORY_NAME}' AS CategoryName,
    NULL AS SubCategoryCode,
    'ALL' AS SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*) AS transaction_lines,
    SUM(NetAmount) AS net_sales,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    CAST(0 AS BIGINT) AS consumer_quantity
  FROM unclassified_base
  GROUP BY Year, YearMonth, Store, Mission
),
unclassified_subcategory_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'SUBCATEGORY' AS aggregation_level,
    '{UNCLASSIFIED_CATEGORY_CODE}' AS CategoryCode,
    '{UNCLASSIFIED_CATEGORY_NAME}' AS CategoryName,
    SubCategoryCode,
    SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*) AS transaction_lines,
    SUM(NetAmount) AS net_sales,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    CAST(0 AS BIGINT) AS consumer_quantity
  FROM unclassified_base
  GROUP BY Year, YearMonth, Store, Mission, SubCategoryCode, SubCategoryName
),
detail_category_mission_summary AS (
  SELECT * FROM real_category_level
  UNION ALL
  SELECT * FROM real_subcategory_level
  UNION ALL
  SELECT * FROM adjustment_category_level
  UNION ALL
  SELECT * FROM adjustment_subcategory_level
  UNION ALL
  SELECT * FROM unclassified_category_level
  UNION ALL
  SELECT * FROM unclassified_subcategory_level
),
all_mission_category_mission_summary AS (
  SELECT
    Year,
    YearMonth,
    Store,
    'ALL' AS Mission,
    aggregation_level,
    CategoryCode,
    CategoryName,
    SubCategoryCode,
    SubCategoryName,
    SUM(tickets_containing) AS tickets_containing,
    SUM(transaction_lines) AS transaction_lines,
    SUM(net_sales) AS net_sales,
    SUM(extended_cost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(consumer_quantity) AS consumer_quantity
  FROM detail_category_mission_summary
  WHERE Mission IN (
    'Small / Convenience',
    'Medium Basket',
    'Large Basket',
    'Stock-up / Full Basket'
  )
  GROUP BY Year, YearMonth, Store, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
),
base_with_mission_rollups AS (
  SELECT * FROM detail_category_mission_summary
  UNION ALL
  SELECT * FROM all_mission_category_mission_summary
),
all_store_category_mission_summary AS (
  SELECT
    Year,
    YearMonth,
    'ALL' AS Store,
    Mission,
    aggregation_level,
    CategoryCode,
    CategoryName,
    SubCategoryCode,
    SubCategoryName,
    SUM(tickets_containing) AS tickets_containing,
    SUM(transaction_lines) AS transaction_lines,
    SUM(net_sales) AS net_sales,
    SUM(extended_cost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(consumer_quantity) AS consumer_quantity
  FROM base_with_mission_rollups
  GROUP BY Year, YearMonth, Mission, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
)
SELECT * FROM base_with_mission_rollups
UNION ALL
SELECT * FROM all_store_category_mission_summary
""")

df_tonys_category_mission_summary.createOrReplaceTempView("df_tonys_category_mission_summary")

sample_category_mission_df = spark.sql(f"""
SELECT *
FROM df_tonys_category_mission_summary
ORDER BY
  YearMonth,
  Store,
  CASE
    WHEN Mission = 'Small / Convenience' THEN 1
    WHEN Mission = 'Medium Basket' THEN 2
    WHEN Mission = 'Large Basket' THEN 3
    WHEN Mission = 'Stock-up / Full Basket' THEN 4
    WHEN Mission = 'ALL' THEN 5
    WHEN Mission = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT' THEN 6
    ELSE 99
  END,
  CASE
    WHEN CategoryCode = '{UNMAPPED_CATEGORY_CODE}' THEN 2
    WHEN CategoryCode = '{ARTIFICIAL_CATEGORY_CODE}' THEN 3
    WHEN CategoryCode = '{UNCLASSIFIED_CATEGORY_CODE}' THEN 4
    ELSE 1
  END,
  CASE WHEN aggregation_level = 'CATEGORY' THEN 1 ELSE 2 END,
  CategoryName,
  SubCategoryName
LIMIT 80
""")

print("Sample de df_tonys_category_mission_summary")
display(sample_category_mission_df)


# COMMAND ----------

# DBTITLE 1,Escribir category mission summary PowerBI
OUTPUT_TABLE = "insightsops_sandbox.jorge_merlo.tonys_category_mission_summary_powerbi_2024_2026"

(
    df_tonys_category_mission_summary
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(OUTPUT_TABLE)
)

print(f"✓ Tabla escrita: {OUTPUT_TABLE}")
print(f"  Filas: {df_tonys_category_mission_summary.count():,}")


# COMMAND ----------

# DBTITLE 1,Validar category mission contra non-lottery
category_reconciliation_df = spark.sql(f"""
WITH category_totals AS (
  SELECT
    Year,
    YearMonth,
    Store,
    ROUND(SUM(CASE WHEN aggregation_level = 'CATEGORY' AND CategoryCode NOT IN ('{ARTIFICIAL_CATEGORY_CODE}', '{UNCLASSIFIED_CATEGORY_CODE}', '{UNMAPPED_CATEGORY_CODE}') THEN net_sales ELSE 0 END), 2) AS real_hierarchy_net_sales,
    ROUND(SUM(CASE WHEN aggregation_level = 'CATEGORY' AND CategoryCode = '{UNMAPPED_CATEGORY_CODE}' THEN net_sales ELSE 0 END), 2) AS unmapped_consumer_hierarchy_net_sales,
    ROUND(SUM(CASE WHEN aggregation_level = 'CATEGORY' AND CategoryCode = '{ARTIFICIAL_CATEGORY_CODE}' THEN net_sales ELSE 0 END), 2) AS non_consumer_adjustment_net_sales,
    ROUND(SUM(CASE WHEN aggregation_level = 'CATEGORY' AND CategoryCode = '{UNCLASSIFIED_CATEGORY_CODE}' THEN net_sales ELSE 0 END), 2) AS unclassified_no_consumer_product_net_sales,
    ROUND(SUM(CASE WHEN aggregation_level = 'CATEGORY' THEN net_sales ELSE 0 END), 2) AS category_plus_artificial_net_sales
  FROM df_tonys_category_mission_summary
  WHERE Mission <> 'ALL'
  GROUP BY Year, YearMonth, Store
),
summary_non_lottery AS (
  SELECT
    Year,
    YearMonth,
    Store,
    ROUND(SUM(CASE WHEN bucket = 'CLASSIFIED_MISSION' THEN net_sales_total ELSE 0 END), 2) AS classified_net_sales,
    ROUND(SUM(CASE WHEN bucket = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT' THEN net_sales_total ELSE 0 END), 2) AS unclassified_net_sales,
    ROUND(SUM(CASE WHEN bucket <> 'LOTTERY' THEN net_sales_total ELSE 0 END), 2) AS non_lottery_net_sales
  FROM df_tonys_summary
  GROUP BY Year, YearMonth, Store
),
consumer_missing_hierarchy AS (
  SELECT
    Year,
    YearMonth,
    Store,
    ROUND(SUM(CASE WHEN CategoryCode = '{UNMAPPED_CATEGORY_CODE}' THEN NetAmount ELSE 0 END), 2) AS missing_consumer_hierarchy_net_sales
  FROM df_line_consumer_enriched_summary
  GROUP BY Year, YearMonth, Store
)
SELECT
  c.Year,
  c.YearMonth,
  c.Store,
  c.real_hierarchy_net_sales,
  c.unmapped_consumer_hierarchy_net_sales,
  c.non_consumer_adjustment_net_sales,
  c.unclassified_no_consumer_product_net_sales,
  c.category_plus_artificial_net_sales,
  s.classified_net_sales,
  s.unclassified_net_sales,
  s.non_lottery_net_sales,
  ROUND(s.non_lottery_net_sales - c.category_plus_artificial_net_sales, 2) AS residual_gap_vs_non_lottery,
  COALESCE(m.missing_consumer_hierarchy_net_sales, 0) AS missing_consumer_hierarchy_net_sales
FROM category_totals c
INNER JOIN summary_non_lottery s
  ON c.Year = s.Year
 AND c.YearMonth = s.YearMonth
 AND c.Store = s.Store
LEFT JOIN consumer_missing_hierarchy m
  ON c.Year = m.Year
 AND c.YearMonth = m.YearMonth
 AND c.Store = m.Store
ORDER BY c.YearMonth, c.Store
""")

print("Validación mensual por tienda: category_mission_summary + placeholders unmapped + categorías artificiales vs mission_summary sin LOTTERY")
display(category_reconciliation_df)
