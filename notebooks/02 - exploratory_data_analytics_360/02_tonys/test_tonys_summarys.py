# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Objetivo y alcance
# MAGIC %md
# MAGIC # Tony's summary base extraction
# MAGIC
# MAGIC Objetivo: construir `insightsops_sandbox.jorge_merlo.temp_tonys_summary` a partir de `insightsops_silver.sales.salestransactions`, manteniendo la estructura base de transacciones y agregando columnas de enriquecimiento comercial.
# MAGIC
# MAGIC Reglas implementadas:
# MAGIC
# MAGIC * Scope de tiendas Tony's vía `insightsops_silver.sales.store` con `Brands = 'Tonys Fresh Market'`
# MAGIC * Ventana temporal enero-julio de 2025 y enero-julio de 2026
# MAGIC * Enriquecimiento con `ItemName`, `CategoryCode`, `CategoryName`, `SubcategoryCode` y `SubCategoryName`
# MAGIC * Interpretación de negocio para el punto 4: se conservan todas las líneas de los `ticket_key` que tengan al menos una línea en las categorías objetivo `810090000`, `100110000`, `100050000`, `150020000`
# MAGIC * Escritura final en `insightsops_sandbox.jorge_merlo.temp_tonys_summary`
# MAGIC

# COMMAND ----------

# DBTITLE 1,Configuración
from pyspark.sql import functions as F

SALES_TRANSACTIONS_TABLE = "insightsops_silver.sales.salestransactions"
STORE_TABLE = "insightsops_silver.sales.store"
ITEMMASTER_TABLE = "insightsops_silver.sales.itemmaster"
SUBCATEGORY_TABLE = "insightsops_silver.sales.subcategory"
CATEGORY_TABLE = "insightsops_silver.sales.category"
OUTPUT_TABLE = "insightsops_sandbox.jorge_merlo.temp_tonys_summary"

TARGET_BRAND = "Tonys Fresh Market"
TARGET_CATEGORY_CODES = ["810090000", "100110000", "100050000", "150020000"]

JAN_JUL_2025_START = "2025-01-01"
JAN_JUL_2025_END = "2025-08-01"
JAN_JUL_2026_START = "2026-01-01"
JAN_JUL_2026_END = "2026-08-01"

print("Configuración lista")
print(f" - SALES_TRANSACTIONS_TABLE: {SALES_TRANSACTIONS_TABLE}")
print(f" - STORE_TABLE: {STORE_TABLE}")
print(f" - ITEMMASTER_TABLE: {ITEMMASTER_TABLE}")
print(f" - SUBCATEGORY_TABLE: {SUBCATEGORY_TABLE}")
print(f" - CATEGORY_TABLE: {CATEGORY_TABLE}")
print(f" - OUTPUT_TABLE: {OUTPUT_TABLE}")
print(f" - TARGET_BRAND: {TARGET_BRAND}")
print(f" - TARGET_CATEGORY_CODES: {TARGET_CATEGORY_CODES}")

# COMMAND ----------

# DBTITLE 1,Construcción del extracto Tony's
category_codes_sql = ", ".join([f"'{code}'" for code in TARGET_CATEGORY_CODES])

df_tonys_summary = spark.sql(f"""
WITH tonys_store_scope AS (
  SELECT DISTINCT HGGStore
  FROM {STORE_TABLE}
  WHERE Brands = '{TARGET_BRAND}'
),
im_deduped AS (
  SELECT ItemCode, ItemName, subcategory_code_clean, rn
  FROM (
    SELECT
      ItemCode,
      ItemName,
      subcategory_code_clean,
      ROW_NUMBER() OVER (PARTITION BY ItemCode ORDER BY _snapshot_date DESC) AS rn
    FROM {ITEMMASTER_TABLE}
  )
  WHERE rn = 1
),
tx_base AS (
  SELECT st.*
  FROM {SALES_TRANSACTIONS_TABLE} st
  INNER JOIN tonys_store_scope ts
    ON st.HGGStore = ts.HGGStore
  WHERE (
      st.business_date >= DATE'{JAN_JUL_2025_START}'
      AND st.business_date < DATE'{JAN_JUL_2025_END}'
    )
    OR (
      st.business_date >= DATE'{JAN_JUL_2026_START}'
      AND st.business_date < DATE'{JAN_JUL_2026_END}'
    )
),
tx_enriched AS (
  SELECT
    tx_base.*,
    im.ItemName,
    TRIM(sc.SubcategoryCode) AS SubcategoryCode,
    NULLIF(TRIM(sc.SubCategoryName), '') AS SubCategoryName,
    TRIM(cat.CategoryCode) AS CategoryCode,
    NULLIF(TRIM(cat.CategoryName), '') AS CategoryName
  FROM tx_base
  LEFT JOIN im_deduped im
    ON tx_base.ItemCode = im.ItemCode
  LEFT JOIN {SUBCATEGORY_TABLE} sc
    ON im.subcategory_code_clean = TRIM(sc.SubcategoryCode)
  LEFT JOIN {CATEGORY_TABLE} cat
    ON TRIM(sc.CategoryCode) = TRIM(cat.CategoryCode)
),
qualifying_tickets AS (
  SELECT DISTINCT ticket_key
  FROM tx_enriched
  WHERE ticket_key IS NOT NULL
    AND CategoryCode IN ({category_codes_sql})
)
SELECT e.*
FROM tx_enriched e
INNER JOIN qualifying_tickets q
  ON e.ticket_key = q.ticket_key
""")

print(f"Filas construidas: {df_tonys_summary.count():,}")
print(f"Tickets calificados: {df_tonys_summary.select('ticket_key').distinct().count():,}")
df_tonys_summary.orderBy("business_date", "HGGStore", "ticket_key", "SequenceId").show(5, truncate=False)

# COMMAND ----------

# DBTITLE 1,Escritura de tabla destino
(
    df_tonys_summary
    .write
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(OUTPUT_TABLE)
)

print(f"✓ Tabla escrita: {OUTPUT_TABLE}")
print(f"  Filas: {df_tonys_summary.count():,}")

spark.sql(f"""
SELECT
  YEAR(business_date) AS year,
  COUNT(*) AS rows,
  COUNT(DISTINCT ticket_key) AS tickets
FROM {OUTPUT_TABLE}
GROUP BY YEAR(business_date)
ORDER BY year
""").show(truncate=False)