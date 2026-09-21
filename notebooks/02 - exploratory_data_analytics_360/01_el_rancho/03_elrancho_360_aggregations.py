# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Etapa 1 introducción
# MAGIC %md
# MAGIC # Etapa 1 — Validación base del modelo analítico El Rancho
# MAGIC
# MAGIC ## Objetivo
# MAGIC
# MAGIC Este notebook construye y ejecuta **únicamente la Etapa 1** de validación para el modelo analítico de El Rancho. El propósito es confirmar que la base transaccional, la cobertura temporal y los campos críticos son suficientemente confiables antes de construir cualquier lógica analítica posterior.
# MAGIC
# MAGIC ## Fuentes autorizadas (solo lectura)
# MAGIC
# MAGIC Se usarán exclusivamente estas tablas y **sin escrituras a Catalog**:
# MAGIC
# MAGIC * `insightsops_sandbox.jorge_merlo.trans_basket_rancho`
# MAGIC * `insightsops_silver.sales.itemmaster`
# MAGIC * `insightsops_silver.sales.subcategory`
# MAGIC * `insightsops_silver.sales.category`
# MAGIC
# MAGIC ## Período de análisis
# MAGIC
# MAGIC El foco esperado del proyecto es **2024–2026**. En esta etapa primero se validará el rango real disponible mediante `business_date`, incluyendo fechas mínima y máxima y los años presentes en la fuente.
# MAGIC
# MAGIC ## Marco analítico del proyecto
# MAGIC
# MAGIC El modelo final contempla **cuatro Shopping Missions**. Más adelante el análisis pondrá especial atención en las misiones **Large** y **Stock-up**, pero en esta etapa todavía **no** se construyen misiones ni agregados por misión.
# MAGIC
# MAGIC ## Jerarquía comercial y alcance de esta etapa
# MAGIC
# MAGIC La jerarquía de producto se evaluará más adelante en el orden **Category → Subcategory** usando sus tablas de referencia. En esta Etapa 1 solo se inspeccionan los schemas de esas tablas y se valida la base transaccional sin hacer joins de jerarquía.
# MAGIC
# MAGIC ## Separación analítica: basket vs financial
# MAGIC
# MAGIC Desde el inicio se distinguirán dos perspectivas:
# MAGIC
# MAGIC * **Basket / comportamiento**: tickets, líneas y volumen comercial.
# MAGIC * **Financial**: `NetAmount`, `estimated_margin` y sus signos/comportamiento.
# MAGIC
# MAGIC Esta separación es importante porque una línea puede ser válida para conciliación financiera y no necesariamente para inferencia de misión de compra.
# MAGIC
# MAGIC ## Regla operativa
# MAGIC
# MAGIC Todo el trabajo de esta etapa es **read-only**, queda confinado a este notebook y no modifica otros notebooks ni objetos persistentes.
# MAGIC
# MAGIC ## Objetivo específico de Etapa 1
# MAGIC
# MAGIC 1. Configurar el entorno de análisis.
# MAGIC 2. Inspeccionar schemas de las 4 tablas sin joins.
# MAGIC 3. Validar cobertura temporal real.
# MAGIC 4. Revisar campos críticos y nulos.
# MAGIC 5. Auditar el impacto de `IsConsumerProduct`.
# MAGIC 6. Revisar distribución de signos en métricas clave.
# MAGIC 7. Crear `df_line_base` con solo las columnas necesarias y derivaciones mínimas.
# MAGIC 8. Verificar que `df_line_base` conserva la misma población sin filtros accidentales.
# MAGIC 9. Cerrar en un checkpoint documentado antes de cualquier construcción de Mission.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Configuración e imports
from pyspark.sql import functions as F

TRANS_TABLE = "insightsops_sandbox.jorge_merlo.trans_basket_rancho"
ITEMMASTER_TABLE = "insightsops_silver.sales.itemmaster"
SUBCATEGORY_TABLE = "insightsops_silver.sales.subcategory"
CATEGORY_TABLE = "insightsops_silver.sales.category"

ALLOWED_TABLES = [
    TRANS_TABLE,
    ITEMMASTER_TABLE,
    SUBCATEGORY_TABLE,
    CATEGORY_TABLE,
]

print("Etapa activa: 1")
print("Modo de trabajo: solo lectura")
print("Construcciones explícitamente diferidas: Mission, joins Category/Subcategory y agregados finales")
print("Tablas autorizadas:")
for table_name in ALLOWED_TABLES:
    print(f" - {table_name}")

# COMMAND ----------

# DBTITLE 1,Schemas markdown
# MAGIC %md
# MAGIC ## Inspección de schemas de las 4 tablas
# MAGIC
# MAGIC Esta sección valida la estructura disponible de cada tabla autorizada **sin realizar joins**. El objetivo es confirmar nombres de columnas, tipos y presencia de los campos que se usarán en las validaciones posteriores.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Schemas código
for table_name in ALLOWED_TABLES:
    print(f"\n=== Schema: {table_name} ===")
    display(spark.sql(f"DESCRIBE TABLE {table_name}"))

# COMMAND ----------

# DBTITLE 1,Periodo markdown
# MAGIC %md
# MAGIC ## Validación del período disponible
# MAGIC
# MAGIC Aquí se valida el rango real de `business_date` en la tabla transaccional y los años disponibles. Esta comprobación determina si el período permite comparaciones consistentes entre 2024 y 2026 antes de construir cualquier lógica analítica posterior.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Periodo código
period_df = spark.sql(f"""
SELECT
  MIN(business_date) AS min_business_date,
  MAX(business_date) AS max_business_date,
  COUNT(*) AS row_count,
  COUNT(DISTINCT business_date) AS distinct_dates,
  SUM(CASE WHEN business_date IS NULL THEN 1 ELSE 0 END) AS null_business_date_rows
FROM {TRANS_TABLE}
""")

years_df = spark.sql(f"""
SELECT
  YEAR(business_date) AS Year,
  COUNT(*) AS row_count,
  COUNT(DISTINCT business_date) AS distinct_dates,
  COUNT(DISTINCT ticket_key) AS distinct_tickets
FROM {TRANS_TABLE}
WHERE business_date IS NOT NULL
GROUP BY YEAR(business_date)
ORDER BY Year
""")

stores_df = spark.sql(f"""
SELECT
  HGGStore AS Store,
  COUNT(*) AS row_count,
  COUNT(DISTINCT ticket_key) AS distinct_tickets,
  MIN(business_date) AS min_business_date,
  MAX(business_date) AS max_business_date
FROM {TRANS_TABLE}
GROUP BY HGGStore
ORDER BY Store
""")

print("Rango general disponible:")
display(period_df)

print("Años disponibles:")
display(years_df)

print("Cobertura por tienda:")
display(stores_df)

# COMMAND ----------

# DBTITLE 1,Nulls markdown
# MAGIC %md
# MAGIC ## Validación de campos críticos y nulos
# MAGIC
# MAGIC Esta revisión cuantifica nulls y cobertura de los campos críticos para la base de líneas: fecha, ticket, tienda, producto, clasificaciones operativas y métricas financieras/comerciales. El objetivo es detectar anomalías que comprometan integridad antes de crear `df_line_base`.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Nulls código
critical_nulls_df = spark.sql(f"""
WITH base AS (
  SELECT COUNT(*) AS total_rows
  FROM {TRANS_TABLE}
), checks AS (
  SELECT 'business_date' AS field_name, SUM(CASE WHEN business_date IS NULL THEN 1 ELSE 0 END) AS null_rows FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'ticket_key', SUM(CASE WHEN ticket_key IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'HGGStore', SUM(CASE WHEN HGGStore IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'ItemCode', SUM(CASE WHEN ItemCode IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'ItemName', SUM(CASE WHEN ItemName IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'DepartmentId', SUM(CASE WHEN DepartmentId IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'TransactionType', SUM(CASE WHEN TransactionType IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'IsConsumerProduct', SUM(CASE WHEN IsConsumerProduct IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'NetAmount', SUM(CASE WHEN NetAmount IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'Quantity', SUM(CASE WHEN Quantity IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
  UNION ALL
  SELECT 'estimated_margin', SUM(CASE WHEN estimated_margin IS NULL THEN 1 ELSE 0 END) FROM {TRANS_TABLE}
)
SELECT
  c.field_name,
  b.total_rows,
  c.null_rows,
  ROUND(100.0 * c.null_rows / b.total_rows, 6) AS null_pct
FROM checks c
CROSS JOIN base b
ORDER BY c.null_rows DESC, c.field_name
""")

display(critical_nulls_df)

# COMMAND ----------

# DBTITLE 1,Consumer product markdown
# MAGIC %md
# MAGIC ## Auditoría de `IsConsumerProduct`
# MAGIC
# MAGIC Esta auditoría separa la población entre `IsConsumerProduct = True`, `False` y `NULL`, cuantificando su impacto en filas, tickets, `NetAmount`, `estimated_margin` y `Quantity`. La meta es decidir si la población no-consumer-product tiene un impacto financiero material y si `Quantity` puede usarse como volumen comercial para el núcleo transaccional.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Consumer product código
consumer_audit_df = spark.sql(f"""
WITH totals AS (
  SELECT
    COUNT(*) AS total_rows,
    SUM(NetAmount) AS total_net_amount,
    SUM(estimated_margin) AS total_estimated_margin,
    SUM(Quantity) AS total_quantity,
    COUNT(DISTINCT ticket_key) AS total_distinct_tickets
  FROM {TRANS_TABLE}
)
SELECT
  CASE
    WHEN IsConsumerProduct IS TRUE THEN 'True'
    WHEN IsConsumerProduct IS FALSE THEN 'False'
    ELSE 'NULL'
  END AS IsConsumerProduct,
  COUNT(*) AS row_count,
  COUNT(DISTINCT ticket_key) AS distinct_tickets,
  SUM(NetAmount) AS net_amount,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity,
  ROUND(100.0 * COUNT(*) / t.total_rows, 6) AS row_share_pct,
  ROUND(100.0 * COUNT(DISTINCT ticket_key) / t.total_distinct_tickets, 6) AS ticket_share_pct,
  ROUND(100.0 * SUM(NetAmount) / t.total_net_amount, 6) AS net_amount_share_pct,
  ROUND(100.0 * SUM(estimated_margin) / t.total_estimated_margin, 6) AS estimated_margin_share_pct,
  ROUND(100.0 * SUM(Quantity) / t.total_quantity, 6) AS quantity_share_pct
FROM {TRANS_TABLE}
CROSS JOIN totals t
GROUP BY
  CASE
    WHEN IsConsumerProduct IS TRUE THEN 'True'
    WHEN IsConsumerProduct IS FALSE THEN 'False'
    ELSE 'NULL'
  END,
  t.total_rows,
  t.total_distinct_tickets,
  t.total_net_amount,
  t.total_estimated_margin,
  t.total_quantity
ORDER BY CASE IsConsumerProduct WHEN 'True' THEN 1 WHEN 'False' THEN 2 ELSE 3 END
""")

display(consumer_audit_df)

# COMMAND ----------

# DBTITLE 1,False drilldown markdown
# MAGIC %md
# MAGIC ## Profundización en `IsConsumerProduct = False`
# MAGIC
# MAGIC Si la población `False` tiene impacto material, aquí se documentan sus principales explicadores operativos y financieros. La exploración se hace de forma agregada y con límites explícitos sobre `TransactionType`, `ItemName`, `ItemCode` y `DepartmentId`.
# MAGIC

# COMMAND ----------

# DBTITLE 1,False drilldown código
false_overall_df = spark.sql(f"""
SELECT
  COUNT(*) AS row_count,
  COUNT(DISTINCT ticket_key) AS distinct_tickets,
  SUM(NetAmount) AS net_amount,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity
FROM {TRANS_TABLE}
WHERE IsConsumerProduct IS FALSE
""")

false_transactiontype_df = spark.sql(f"""
SELECT
  COALESCE(TransactionType, '__NULL__') AS TransactionType,
  COUNT(*) AS row_count,
  COUNT(DISTINCT ticket_key) AS distinct_tickets,
  SUM(NetAmount) AS net_amount,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity
FROM {TRANS_TABLE}
WHERE IsConsumerProduct IS FALSE
GROUP BY COALESCE(TransactionType, '__NULL__')
ORDER BY ABS(SUM(NetAmount)) DESC, row_count DESC
LIMIT 20
""")

false_itemname_df = spark.sql(f"""
SELECT
  COALESCE(ItemName, '__NULL__') AS ItemName,
  COUNT(*) AS row_count,
  SUM(NetAmount) AS net_amount,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity
FROM {TRANS_TABLE}
WHERE IsConsumerProduct IS FALSE
GROUP BY COALESCE(ItemName, '__NULL__')
ORDER BY ABS(SUM(NetAmount)) DESC, row_count DESC
LIMIT 20
""")

false_itemcode_df = spark.sql(f"""
SELECT
  ItemCode,
  COUNT(*) AS row_count,
  SUM(NetAmount) AS net_amount,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity
FROM {TRANS_TABLE}
WHERE IsConsumerProduct IS FALSE
GROUP BY ItemCode
ORDER BY ABS(SUM(NetAmount)) DESC, row_count DESC
LIMIT 20
""")

false_department_df = spark.sql(f"""
SELECT
  DepartmentId,
  COUNT(*) AS row_count,
  SUM(NetAmount) AS net_amount,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity
FROM {TRANS_TABLE}
WHERE IsConsumerProduct IS FALSE
GROUP BY DepartmentId
ORDER BY ABS(SUM(NetAmount)) DESC, row_count DESC
LIMIT 20
""")

print("Impacto agregado de IsConsumerProduct = False")
display(false_overall_df)

print("Top TransactionType (límite 20)")
display(false_transactiontype_df)

print("Top ItemName (límite 20)")
display(false_itemname_df)

print("Top ItemCode (límite 20)")
display(false_itemcode_df)

print("Top DepartmentId (límite 20)")
display(false_department_df)

# COMMAND ----------

# DBTITLE 1,Signos markdown
# MAGIC %md
# MAGIC ## Distribución de signos en métricas clave
# MAGIC
# MAGIC Esta sección revisa la distribución de signos de `NetAmount`, `Quantity` y `estimated_margin` para cuantificar devoluciones, ajustes, anulaciones o comportamientos no estándar. El objetivo es determinar si estas métricas pueden usarse directamente o si requieren filtros adicionales más adelante.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Signos código
netamount_sign_df = spark.sql(f"""
SELECT
  CASE
    WHEN NetAmount IS NULL THEN 'NULL'
    WHEN NetAmount < 0 THEN 'NEGATIVE'
    WHEN NetAmount = 0 THEN 'ZERO'
    ELSE 'POSITIVE'
  END AS sign_bucket,
  COUNT(*) AS row_count,
  SUM(NetAmount) AS metric_sum,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 6) AS row_share_pct,
  ROUND(100.0 * ABS(SUM(NetAmount)) / SUM(ABS(SUM(NetAmount))) OVER (), 6) AS abs_metric_share_pct
FROM {TRANS_TABLE}
GROUP BY 1
ORDER BY sign_bucket
""")

quantity_sign_df = spark.sql(f"""
SELECT
  CASE
    WHEN Quantity IS NULL THEN 'NULL'
    WHEN Quantity < 0 THEN 'NEGATIVE'
    WHEN Quantity = 0 THEN 'ZERO'
    ELSE 'POSITIVE'
  END AS sign_bucket,
  COUNT(*) AS row_count,
  SUM(Quantity) AS metric_sum,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 6) AS row_share_pct,
  ROUND(100.0 * ABS(SUM(Quantity)) / SUM(ABS(SUM(Quantity))) OVER (), 6) AS abs_metric_share_pct
FROM {TRANS_TABLE}
GROUP BY 1
ORDER BY sign_bucket
""")

margin_sign_df = spark.sql(f"""
SELECT
  CASE
    WHEN estimated_margin IS NULL THEN 'NULL'
    WHEN estimated_margin < 0 THEN 'NEGATIVE'
    WHEN estimated_margin = 0 THEN 'ZERO'
    ELSE 'POSITIVE'
  END AS sign_bucket,
  COUNT(*) AS row_count,
  SUM(estimated_margin) AS metric_sum,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 6) AS row_share_pct,
  ROUND(100.0 * ABS(SUM(estimated_margin)) / SUM(ABS(SUM(estimated_margin))) OVER (), 6) AS abs_metric_share_pct
FROM {TRANS_TABLE}
GROUP BY 1
ORDER BY sign_bucket
""")

print("Distribución de signos: NetAmount")
display(netamount_sign_df)

print("Distribución de signos: Quantity")
display(quantity_sign_df)

print("Distribución de signos: estimated_margin")
display(margin_sign_df)

# COMMAND ----------

# DBTITLE 1,Base markdown
# MAGIC %md
# MAGIC ## Creación de `df_line_base`
# MAGIC
# MAGIC En esta etapa se crea una base mínima de líneas, sin filtros adicionales y sin joins de jerarquía. Solo se seleccionan las columnas necesarias para el trabajo posterior y se derivan `Date`, `Year`, `YearMonth` y `Store` a partir de la estructura disponible en la fuente.
# MAGIC
# MAGIC Además de las métricas financieras y de volumen ya validadas, se conservan `ExtendedCost` y `SequenceId` para soportar agregaciones posteriores a nivel ticket sin tener que volver a escanear la tabla fuente completa.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Base código
df_line_base = spark.sql(f"""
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
  IsConsumerProduct,
  Quantity,
  NetAmount,
  ExtendedCost,
  estimated_margin
FROM {TRANS_TABLE}
""")

print("Schema de df_line_base")
df_line_base.printSchema()

print("Muestra de df_line_base")
display(df_line_base.limit(20))

# COMMAND ----------

# DBTITLE 1,Base validación markdown
# MAGIC %md
# MAGIC ## Validación de `df_line_base`
# MAGIC
# MAGIC Esta comprobación asegura que `df_line_base` conserva la misma población de la tabla fuente y que no se introdujeron filtros accidentales. También revisa la cobertura de columnas derivadas y los nulls críticos remanentes dentro de la base creada.
# MAGIC
# MAGIC Como `df_line_base` ahora sirve también de soporte para costo extendido y conteos operativos de ticket, la validación incluye cobertura de `ExtendedCost` y `SequenceId`.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Base validación código
df_line_base.createOrReplaceTempView("df_line_base_stage1")

population_check_df = spark.sql(f"""
WITH source_metrics AS (
  SELECT
    COUNT(*) AS row_count,
    COUNT(DISTINCT ticket_key) AS distinct_tickets,
    SUM(NetAmount) AS net_amount,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(Quantity) AS quantity
  FROM {TRANS_TABLE}
), base_metrics AS (
  SELECT
    COUNT(*) AS row_count,
    COUNT(DISTINCT ticket_key) AS distinct_tickets,
    SUM(NetAmount) AS net_amount,
    SUM(ExtendedCost) AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(Quantity) AS quantity
  FROM df_line_base_stage1
)
SELECT 'source' AS population, * FROM source_metrics
UNION ALL
SELECT 'df_line_base' AS population, * FROM base_metrics
""")

base_nulls_df = spark.sql("""
SELECT
  SUM(CASE WHEN Date IS NULL THEN 1 ELSE 0 END) AS null_date_rows,
  SUM(CASE WHEN Year IS NULL THEN 1 ELSE 0 END) AS null_year_rows,
  SUM(CASE WHEN YearMonth IS NULL THEN 1 ELSE 0 END) AS null_yearmonth_rows,
  SUM(CASE WHEN Store IS NULL THEN 1 ELSE 0 END) AS null_store_rows,
  SUM(CASE WHEN ticket_key IS NULL THEN 1 ELSE 0 END) AS null_ticket_key_rows,
  SUM(CASE WHEN SequenceId IS NULL THEN 1 ELSE 0 END) AS null_sequenceid_rows,
  SUM(CASE WHEN ItemCode IS NULL THEN 1 ELSE 0 END) AS null_itemcode_rows,
  SUM(CASE WHEN IsConsumerProduct IS NULL THEN 1 ELSE 0 END) AS null_isconsumerproduct_rows,
  SUM(CASE WHEN NetAmount IS NULL THEN 1 ELSE 0 END) AS null_netamount_rows,
  SUM(CASE WHEN ExtendedCost IS NULL THEN 1 ELSE 0 END) AS null_extendedcost_rows,
  SUM(CASE WHEN Quantity IS NULL THEN 1 ELSE 0 END) AS null_quantity_rows,
  SUM(CASE WHEN estimated_margin IS NULL THEN 1 ELSE 0 END) AS null_estimated_margin_rows
FROM df_line_base_stage1
""")

base_years_df = spark.sql("""
SELECT
  Year,
  COUNT(*) AS row_count,
  COUNT(DISTINCT ticket_key) AS distinct_tickets,
  SUM(NetAmount) AS net_amount,
  SUM(ExtendedCost) AS extended_cost,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity
FROM df_line_base_stage1
GROUP BY Year
ORDER BY Year
""")

print("Comparación de población: fuente vs df_line_base")
display(population_check_df)

print("Nulls críticos dentro de df_line_base")
display(base_nulls_df)

print("Cobertura anual dentro de df_line_base")
display(base_years_df)

# COMMAND ----------

# DBTITLE 1,Checkpoint Etapa 1
# MAGIC %md
# MAGIC ## Checkpoint — Etapa 1
# MAGIC
# MAGIC ### Summary
# MAGIC
# MAGIC * **Available date range:** 2024-01-01 to 2026-08-19
# MAGIC * **Years available:** 2024 (366 dates), 2025 (365 dates), 2026 (231 dates)
# MAGIC * **Stores:** 29 stores (`1608, 1609, 1610, 1612, 1614, 1615, 1616, 1619, 1622, 1623, 1625, 1626, 1627, 1628, 1629, 1630, 1631, 1632, 1633, 1634, 1635, 1636, 1637, 1638, 1639, 1640, 1641, 1642, 1643`)
# MAGIC * **IsConsumerProduct=True financial impact:** 484,452,349 rows, 46,161,329 tickets, `NetAmount = 2,027,256,657.62`, `estimated_margin = 705,389,349.96`, `Quantity = 690,180,745`; shares: 98.8945% of rows, 99.9424% of tickets, 100.3978% of `NetAmount`, 101.2355% of `estimated_margin`, 99.5193% of `Quantity`
# MAGIC * **IsConsumerProduct=False financial impact:** 5,415,664 rows, 3,712,119 tickets, `NetAmount = -8,032,934.58`, `estimated_margin = -8,608,903.30`, `Quantity = 3,333,460`; shares: 1.1055% of rows, 8.0370% of tickets, -0.3978% of `NetAmount`, -1.2355% of `estimated_margin`, 0.4807% of `Quantity`
# MAGIC * **Negative NetAmount impact:** 8,773,392 rows (1.7910%), `NetAmount = -61,863,484.38`, 2.8868% of absolute `NetAmount`
# MAGIC * **Negative Quantity impact:** 3,861,917 rows (0.7884%), `Quantity = -7,516,099`, 1.0608% of absolute `Quantity`
# MAGIC * **Margin null/negative behavior:** `estimated_margin` nulls = 0; negative margin rows = 27,643,633 (5.6431%), `estimated_margin = -67,510,668.57`, 8.1162% of absolute margin magnitude
# MAGIC * **Critical nulls:** only `ItemName` shows nulls materially visible at 2,472,871 rows (0.5048%); all other validated critical fields are 0 nulls (`business_date`, `ticket_key`, `HGGStore`, `ItemCode`, `DepartmentId`, `TransactionType`, `IsConsumerProduct`, `NetAmount`, `Quantity`, `estimated_margin`)
# MAGIC * **df_line_base created:** yes; 489,868,013 rows with exact population parity versus source, same distinct tickets (46,187,930), same `NetAmount`, same `estimated_margin`, same `Quantity`, and 0 nulls in derived fields (`Date`, `Year`, `YearMonth`, `Store`)
# MAGIC
# MAGIC ### Explicit conclusions
# MAGIC
# MAGIC * **¿IsConsumerProduct=False tiene impacto financiero material?** No como bloqueador financiero del modelo: su efecto neto es pequeño y negativo frente al total (
# MAGIC   `NetAmount = -8.03M`, -0.40% del total; `estimated_margin = -8.61M`, -1.24% del total), aunque sí representa una fracción operativa relevante de tickets (8.04%).
# MAGIC * **¿Qué tipo de líneas explican IsConsumerProduct=False?** Principalmente `Store coupon`, `Department key`, líneas con `ItemCode = 0`, y códigos sintéticos tipo `999999xxxxx`; en monto destacan cupones de tienda y claves departamentales, no mercancía regular de canasta.
# MAGIC * **¿NetAmount puede usarse sin filtros adicionales?** Sí para lectura financiera base y conciliación del neto, porque los negativos son acotados y `IsConsumerProduct=False` no distorsiona materialmente el total. Para análisis conductual de Mission no conviene usarlo sin considerar devoluciones/cupones/department-key según el caso de uso.
# MAGIC * **¿estimated_margin tiene cobertura suficiente?** Sí en cobertura técnica: 0 nulls y paridad total en `df_line_base`. Debe interpretarse como margen analítico, no contable, y admite una fracción negativa visible pero no anómala por sí misma.
# MAGIC * **¿Quantity de Consumer Products puede usarse como volumen comercial?** Sí, con buena cobertura estructural; `IsConsumerProduct=True` concentra 99.52% de la cantidad total. Aun así, posteriores análisis de misión deberían tratar por separado devoluciones y ajustes con cantidad negativa.
# MAGIC * **¿El período permite comparaciones consistentes 2024–2026?** Parcialmente: 2024 y 2025 están completos, pero 2026 solo llega a 2026-08-19. Son válidas comparaciones consistentes en ventanas alineadas (por ejemplo YTD o meses equivalentes), no comparaciones full-year directas 2024 vs 2025 vs 2026.
# MAGIC * **¿Existe algún problema que deba resolverse antes de construir Mission?** No aparece un bloqueo de integridad severo. Sí deben quedar documentadas tres precauciones antes de Mission: (1) excluir o tratar aparte `IsConsumerProduct=False`, (2) definir cómo manejar devoluciones/ajustes negativos para el análisis conductual, y (3) recordar que 2026 es un período parcial.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Etapa 2 introducción
# MAGIC %md
# MAGIC # Etapa 2 — Construcción y validación de Ticket Mission
# MAGIC
# MAGIC ## Objetivo de esta etapa
# MAGIC
# MAGIC A partir del checkpoint validado en la Etapa 1, esta sección construye la capa de ticket necesaria para clasificar Shopping Mission sin perder la separación entre basket y financial.
# MAGIC
# MAGIC ## Regla obligatoria de Mission
# MAGIC
# MAGIC La clasificación se define **exclusivamente** con el número de **productos distintos válidos** por `ticket_key`, usando:
# MAGIC
# MAGIC * `IsConsumerProduct = True`
# MAGIC * `COUNT(DISTINCT ItemCode)`
# MAGIC
# MAGIC Ninguna otra métrica participa en la definición de Mission.
# MAGIC
# MAGIC ## Misiones a conservar
# MAGIC
# MAGIC El pipeline debe preservar las cuatro misiones comerciales:
# MAGIC
# MAGIC * `Small / Convenience`
# MAGIC * `Medium Basket`
# MAGIC * `Large Basket`
# MAGIC * `Stock-up / Full Basket`
# MAGIC
# MAGIC Además, si un ticket no tiene consumer products válidos, se mantendrá explícitamente como:
# MAGIC
# MAGIC * `UNCLASSIFIED_NO_CONSUMER_PRODUCT`
# MAGIC
# MAGIC ## Grain esperado
# MAGIC
# MAGIC * `df_ticket_product_count`: 1 fila por `ticket_key`
# MAGIC * `df_ticket_mission`: 1 fila por `ticket_key`
# MAGIC
# MAGIC ## Nuevas métricas ticket-level en esta iteración
# MAGIC
# MAGIC Además de la clasificación de Mission, esta etapa expondrá:
# MAGIC
# MAGIC * `ticket_extended_cost`
# MAGIC * `ticket_transaction_count`
# MAGIC
# MAGIC El conteo transaccional quedará parametrizado para que, por defecto, represente número de líneas y pueda cambiarse más adelante a `SequenceId` sin rehacer la estructura del notebook.
# MAGIC
# MAGIC ## Alcance de esta etapa
# MAGIC
# MAGIC Aquí solo se construye y valida la clasificación a nivel ticket. No se harán todavía joins de jerarquía, ni agregados Category/Subcategory, ni tablas Gold.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Preparar base Etapa 2
TICKET_TRANSACTION_COUNT_MODE = "line_count"
VALID_TRANSACTION_COUNT_MODES = {"line_count", "distinct_sequenceid"}

if TICKET_TRANSACTION_COUNT_MODE not in VALID_TRANSACTION_COUNT_MODES:
    raise ValueError(
        f"TICKET_TRANSACTION_COUNT_MODE inválido: {TICKET_TRANSACTION_COUNT_MODE}. "
        f"Usa uno de {sorted(VALID_TRANSACTION_COUNT_MODES)}"
    )

ticket_transaction_count_expr = (
    "COUNT(*)"
    if TICKET_TRANSACTION_COUNT_MODE == "line_count"
    else "COUNT(DISTINCT SequenceId)"
)

df_line_base.createOrReplaceTempView("df_line_base_stage2")

print("df_line_base quedó disponible como vista temporal: df_line_base_stage2")
print("La Etapa 2 trabajará exclusivamente a partir de esta base validada en Etapa 1.")
print(f"Modo de ticket_transaction_count: {TICKET_TRANSACTION_COUNT_MODE}")
print(f"Expresión SQL activa: {ticket_transaction_count_expr}")

# COMMAND ----------

# DBTITLE 1,Construcción df_ticket_product_count markdown
# MAGIC %md
# MAGIC ## Construcción de `df_ticket_product_count`
# MAGIC
# MAGIC En este paso se calcula `distinct_consumer_items` por ticket usando únicamente productos válidos para basket. La lógica se mantiene a nivel ticket completo para que los tickets sin consumer products también queden representados con valor cero y puedan clasificarse explícitamente más adelante.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Construcción df_ticket_product_count código
df_ticket_product_count = spark.sql("""
SELECT
  ticket_key,
  COUNT(DISTINCT CASE WHEN IsConsumerProduct IS TRUE THEN ItemCode END) AS distinct_consumer_items
FROM df_line_base_stage2
GROUP BY ticket_key
""")

df_ticket_product_count.createOrReplaceTempView("df_ticket_product_count_stage2")

print("Schema de df_ticket_product_count")
df_ticket_product_count.printSchema()

print("Muestra de df_ticket_product_count")
display(df_ticket_product_count.orderBy("ticket_key").limit(20))

# COMMAND ----------

# DBTITLE 1,Validación df_ticket_product_count markdown
# MAGIC %md
# MAGIC ## Validación de `df_ticket_product_count`
# MAGIC
# MAGIC Esta validación confirma que la tabla tiene exactamente una fila por ticket, cuantifica tickets con cero consumer products y revisa la distribución básica del ancho de basket antes de asignar las etiquetas de Mission.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Validación df_ticket_product_count código
ticket_product_count_validation_df = spark.sql("""
WITH base AS (
  SELECT
    COUNT(*) AS row_count,
    COUNT(DISTINCT ticket_key) AS distinct_tickets,
    SUM(CASE WHEN distinct_consumer_items = 0 THEN 1 ELSE 0 END) AS zero_consumer_ticket_rows,
    MIN(distinct_consumer_items) AS min_distinct_consumer_items,
    MAX(distinct_consumer_items) AS max_distinct_consumer_items,
    AVG(distinct_consumer_items) AS avg_distinct_consumer_items
  FROM df_ticket_product_count_stage2
)
SELECT
  row_count,
  distinct_tickets,
  zero_consumer_ticket_rows,
  ROUND(100.0 * zero_consumer_ticket_rows / row_count, 6) AS zero_consumer_ticket_pct,
  min_distinct_consumer_items,
  max_distinct_consumer_items,
  ROUND(avg_distinct_consumer_items, 4) AS avg_distinct_consumer_items
FROM base
""")

basket_width_distribution_df = spark.sql("""
SELECT
  CASE
    WHEN distinct_consumer_items = 0 THEN '0'
    WHEN distinct_consumer_items BETWEEN 1 AND 4 THEN '1-4'
    WHEN distinct_consumer_items BETWEEN 5 AND 11 THEN '5-11'
    WHEN distinct_consumer_items BETWEEN 12 AND 21 THEN '12-21'
    ELSE '22+'
  END AS basket_bucket,
  COUNT(*) AS tickets,
  ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 6) AS ticket_share_pct
FROM df_ticket_product_count_stage2
GROUP BY 1
ORDER BY CASE basket_bucket WHEN '0' THEN 1 WHEN '1-4' THEN 2 WHEN '5-11' THEN 3 WHEN '12-21' THEN 4 ELSE 5 END
""")

print("Validación de unicidad y cobertura")
display(ticket_product_count_validation_df)

print("Distribución básica de ancho de basket")
display(basket_width_distribution_df)

# COMMAND ----------

# DBTITLE 1,Construcción df_ticket_mission markdown
# MAGIC %md
# MAGIC ## Construcción de `df_ticket_mission`
# MAGIC
# MAGIC Ahora se integra la clasificación de basket con la capa financiera del ticket. La misión se determina solo por `distinct_consumer_items`, mientras que `ticket_net_amount`, `ticket_extended_cost`, `ticket_estimated_margin`, `ticket_consumer_quantity` y `ticket_transaction_count` se calculan independientemente para preservar la separación entre basket y financial.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Construcción df_ticket_mission código
df_ticket_mission = spark.sql(f"""
WITH ticket_financials AS (
  SELECT
    ticket_key,
    MIN(Date) AS Date,
    MIN(Year) AS Year,
    MIN(YearMonth) AS YearMonth,
    MIN(Store) AS Store,
    SUM(NetAmount) AS ticket_net_amount,
    SUM(ExtendedCost) AS ticket_extended_cost,
    SUM(estimated_margin) AS ticket_estimated_margin,
    SUM(CASE WHEN IsConsumerProduct IS TRUE THEN Quantity ELSE 0 END) AS ticket_consumer_quantity,
    {ticket_transaction_count_expr} AS ticket_transaction_count
  FROM df_line_base_stage2
  GROUP BY ticket_key
)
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
  f.ticket_extended_cost,
  f.ticket_estimated_margin,
  f.ticket_consumer_quantity,
  f.ticket_transaction_count
FROM ticket_financials f
INNER JOIN df_ticket_product_count_stage2 p
  ON f.ticket_key = p.ticket_key
""")

df_ticket_mission.createOrReplaceTempView("df_ticket_mission_stage2")

print("Schema de df_ticket_mission")
df_ticket_mission.printSchema()

print("Muestra de df_ticket_mission")
display(df_ticket_mission.orderBy("Date", "Store", "ticket_key").limit(20))

# COMMAND ----------

# DBTITLE 1,Validación tickets sin consumer products markdown
# MAGIC %md
# MAGIC ## Validación de tickets sin consumer products
# MAGIC
# MAGIC Esta sección cuantifica explícitamente los tickets clasificados como `UNCLASSIFIED_NO_CONSUMER_PRODUCT`, incluyendo su impacto en tickets, ventas, margen y quantity. El objetivo es evitar que estos tickets se diluyan dentro de una misión comercial que no les corresponde.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Validación tickets sin consumer products código
unclassified_overall_df = spark.sql("""
WITH totals AS (
  SELECT
    COUNT(*) AS total_tickets,
    SUM(ticket_net_amount) AS total_net_amount,
    SUM(ticket_estimated_margin) AS total_estimated_margin
  FROM df_ticket_mission_stage2
)
SELECT
  COUNT(*) AS tickets,
  SUM(ticket_net_amount) AS net_sales,
  SUM(ticket_extended_cost) AS extended_cost,
  SUM(ticket_estimated_margin) AS estimated_margin,
  SUM(ticket_consumer_quantity) AS consumer_quantity,
  SUM(ticket_transaction_count) AS total_transaction_count,
  AVG(ticket_transaction_count) AS avg_transaction_count,
  ROUND(100.0 * COUNT(*) / t.total_tickets, 6) AS ticket_share_pct,
  ROUND(100.0 * SUM(ticket_net_amount) / t.total_net_amount, 6) AS sales_share_pct,
  ROUND(100.0 * SUM(ticket_estimated_margin) / t.total_estimated_margin, 6) AS margin_share_pct
FROM df_ticket_mission_stage2
CROSS JOIN totals t
WHERE Mission = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT'
GROUP BY t.total_tickets, t.total_net_amount, t.total_estimated_margin
""")

unclassified_by_year_df = spark.sql("""
SELECT
  Year,
  COUNT(*) AS tickets,
  SUM(ticket_net_amount) AS net_sales,
  SUM(ticket_extended_cost) AS extended_cost,
  SUM(ticket_estimated_margin) AS estimated_margin,
  SUM(ticket_consumer_quantity) AS consumer_quantity,
  SUM(ticket_transaction_count) AS total_transaction_count,
  AVG(ticket_transaction_count) AS avg_transaction_count,
  AVG(ticket_net_amount) AS avg_ticket
FROM df_ticket_mission_stage2
WHERE Mission = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT'
GROUP BY Year
ORDER BY Year
""")

unclassified_transaction_mix_df = spark.sql("""
SELECT
  COALESCE(TransactionType, '__NULL__') AS TransactionType,
  COUNT(*) AS row_count,
  COUNT(DISTINCT l.ticket_key) AS tickets,
  SUM(NetAmount) AS net_sales,
  SUM(ExtendedCost) AS extended_cost,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS quantity
FROM df_line_base_stage2 l
INNER JOIN df_ticket_mission_stage2 t
  ON l.ticket_key = t.ticket_key
WHERE t.Mission = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT'
GROUP BY COALESCE(TransactionType, '__NULL__')
ORDER BY ABS(SUM(NetAmount)) DESC, row_count DESC
LIMIT 20
""")

print("Impacto global de tickets sin consumer products")
display(unclassified_overall_df)

print("Impacto anual de tickets sin consumer products")
display(unclassified_by_year_df)

print("Principales TransactionType dentro de tickets sin consumer products")
display(unclassified_transaction_mix_df)

# COMMAND ----------

# DBTITLE 1,Validación Year Mission markdown
# MAGIC %md
# MAGIC ## Validación `Year × Mission`
# MAGIC
# MAGIC Con `df_ticket_mission` construido, esta validación revisa la distribución anual de tickets y resultados financieros por misión. El propósito es confirmar que las cuatro misiones comerciales quedan retenidas y que la nueva clase `UNCLASSIFIED_NO_CONSUMER_PRODUCT` se mantiene acotada y separada.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Validación Year Mission código
mission_year_summary_df = spark.sql("""
WITH year_totals AS (
  SELECT
    Year,
    COUNT(*) AS total_tickets,
    SUM(ticket_net_amount) AS total_net_sales,
    SUM(ticket_estimated_margin) AS total_estimated_margin
  FROM df_ticket_mission_stage2
  GROUP BY Year
)
SELECT
  m.Year,
  m.Mission,
  COUNT(*) AS tickets,
  ROUND(100.0 * COUNT(*) / y.total_tickets, 6) AS ticket_share_pct,
  SUM(m.ticket_net_amount) AS net_sales,
  SUM(m.ticket_extended_cost) AS extended_cost,
  ROUND(100.0 * SUM(m.ticket_net_amount) / y.total_net_sales, 6) AS sales_share_pct,
  AVG(m.ticket_net_amount) AS avg_ticket,
  SUM(m.ticket_estimated_margin) AS estimated_margin,
  ROUND(100.0 * SUM(m.ticket_estimated_margin) / SUM(m.ticket_net_amount), 6) AS margin_pct,
  SUM(m.ticket_consumer_quantity) AS consumer_quantity,
  ROUND(AVG(m.ticket_transaction_count), 6) AS avg_transaction_count,
  ROUND(1.0 * SUM(m.ticket_consumer_quantity) / COUNT(*), 6) AS quantity_per_ticket,
  ROUND(AVG(m.distinct_consumer_items), 6) AS avg_distinct_consumer_items
FROM df_ticket_mission_stage2 m
INNER JOIN year_totals y
  ON m.Year = y.Year
GROUP BY m.Year, m.Mission, y.total_tickets, y.total_net_sales, y.total_estimated_margin
ORDER BY
  m.Year,
  CASE m.Mission
    WHEN 'UNCLASSIFIED_NO_CONSUMER_PRODUCT' THEN 1
    WHEN 'Small / Convenience' THEN 2
    WHEN 'Medium Basket' THEN 3
    WHEN 'Large Basket' THEN 4
    WHEN 'Stock-up / Full Basket' THEN 5
    ELSE 99
  END
""")

display(mission_year_summary_df)

# COMMAND ----------

# DBTITLE 1,Validación comparable period markdown
# MAGIC %md
# MAGIC ## Validación de período comparable
# MAGIC
# MAGIC Como 2026 es parcial, esta vista alinea los tres años al mismo corte calendario disponible en 2026. Esto permite revisar si la mezcla de Mission cambia cuando todos los años se comparan en una misma ventana temporal consistente.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Validación comparable period código
comparable_mission_summary_df = spark.sql("""
WITH max_2026 AS (
  SELECT MAX(Date) AS max_date_2026
  FROM df_ticket_mission_stage2
  WHERE Year = 2026
), comparable_base AS (
  SELECT *
  FROM df_ticket_mission_stage2
  CROSS JOIN max_2026
  WHERE make_date(Year, month(Date), day(Date)) <= make_date(Year, month(max_date_2026), day(max_date_2026))
), year_totals AS (
  SELECT
    Year,
    COUNT(*) AS total_tickets,
    SUM(ticket_net_amount) AS total_net_sales
  FROM comparable_base
  GROUP BY Year
)
SELECT
  c.Year,
  c.Mission,
  COUNT(*) AS tickets,
  ROUND(100.0 * COUNT(*) / y.total_tickets, 6) AS ticket_share_pct,
  SUM(c.ticket_net_amount) AS net_sales,
  SUM(c.ticket_extended_cost) AS extended_cost,
  ROUND(100.0 * SUM(c.ticket_net_amount) / y.total_net_sales, 6) AS sales_share_pct,
  AVG(c.ticket_net_amount) AS avg_ticket,
  ROUND(AVG(c.ticket_transaction_count), 6) AS avg_transaction_count,
  ROUND(AVG(c.distinct_consumer_items), 6) AS avg_distinct_consumer_items
FROM comparable_base c
INNER JOIN year_totals y
  ON c.Year = y.Year
GROUP BY c.Year, c.Mission, y.total_tickets, y.total_net_sales
ORDER BY
  c.Year,
  CASE c.Mission
    WHEN 'UNCLASSIFIED_NO_CONSUMER_PRODUCT' THEN 1
    WHEN 'Small / Convenience' THEN 2
    WHEN 'Medium Basket' THEN 3
    WHEN 'Large Basket' THEN 4
    WHEN 'Stock-up / Full Basket' THEN 5
    ELSE 99
  END
""")

display(comparable_mission_summary_df)

# COMMAND ----------

# DBTITLE 1,Checkpoint Etapa 2 markdown
# MAGIC %md
# MAGIC ## Checkpoint — Etapa 2
# MAGIC
# MAGIC ### Summary
# MAGIC
# MAGIC * **`df_ticket_product_count` created:** sí, con `46,187,930` filas y la misma cantidad de `ticket_key` distintos.
# MAGIC * **Tickets con `distinct_consumer_items = 0`:** `26,601` tickets (`0.057593%` del total).
# MAGIC * **Rango observado de `distinct_consumer_items`:** mínimo `0`, máximo `247`, promedio `8.4461`.
# MAGIC * **Distribución base de basket width:**
# MAGIC   * `1–4` → `23,499,188` tickets (`50.877335%`)
# MAGIC   * `5–11` → `12,136,266` tickets (`26.275839%`)
# MAGIC   * `12–21` → `6,070,938` tickets (`13.143992%`)
# MAGIC   * `22+` → `4,454,937` tickets (`9.645241%`)
# MAGIC * **`df_ticket_mission` created:** sí, con `46,187,930` filas y grain consistente de `1 fila = 1 ticket`.
# MAGIC * **Misiones retenidas:** `Small / Convenience`, `Medium Basket`, `Large Basket`, `Stock-up / Full Basket`, más el bucket controlado `UNCLASSIFIED_NO_CONSUMER_PRODUCT`.
# MAGIC * **Impacto del bucket no clasificado:** `26,601` tickets, `Net Sales = 150,554.04`, `Estimated Margin = 115,481.98`, `consumer_quantity = 0`.
# MAGIC * **Mix final de tickets por Mission:**
# MAGIC   * `UNCLASSIFIED_NO_CONSUMER_PRODUCT` → `0.057593%`
# MAGIC   * `Small / Convenience` → `50.877335%`
# MAGIC   * `Medium Basket` → `26.275839%`
# MAGIC   * `Large Basket` → `13.143992%`
# MAGIC   * `Stock-up / Full Basket` → `9.645241%`
# MAGIC
# MAGIC ### Explicit conclusions
# MAGIC
# MAGIC * **¿La lógica de Mission quedó construida con la regla correcta?** Sí. La clasificación usa exclusivamente `COUNT(DISTINCT ItemCode)` condicionado por `IsConsumerProduct = True`.
# MAGIC * **¿Se conservaron las cuatro misiones en el pipeline?** Sí. Small, Medium, Large y Stock-up quedaron presentes, sin filtro global a Large/Stock-up.
# MAGIC * **¿Los tickets sin consumer products requieren un bucket separado?** Sí. Aunque son pocos, existen y tienen impacto financiero positivo neto; por lo tanto no deben forzarse a `Small / Convenience`.
# MAGIC * **¿El bucket no clasificado es bloqueador para seguir?** No. Su peso es muy bajo en tickets y ventas, y ya quedó cuantificado y aislado para reconciliación.
# MAGIC * **¿Etapa 2 queda lista para continuar al enriquecimiento comercial?** Sí, con la salvedad de mantener explícitamente el bucket `UNCLASSIFIED_NO_CONSUMER_PRODUCT` en validaciones posteriores y de seguir usando períodos comparables cuando se contrasten 2024, 2025 y 2026.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Checkpoint Etapa 2 código
stage2_checkpoint_df = spark.sql("""
WITH mission_counts AS (
  SELECT
    COUNT(*) AS ticket_rows,
    COUNT(DISTINCT ticket_key) AS distinct_tickets,
    SUM(CASE WHEN Mission = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT' THEN 1 ELSE 0 END) AS unclassified_tickets,
    SUM(CASE WHEN Mission = 'Small / Convenience' THEN 1 ELSE 0 END) AS small_tickets,
    SUM(CASE WHEN Mission = 'Medium Basket' THEN 1 ELSE 0 END) AS medium_tickets,
    SUM(CASE WHEN Mission = 'Large Basket' THEN 1 ELSE 0 END) AS large_tickets,
    SUM(CASE WHEN Mission = 'Stock-up / Full Basket' THEN 1 ELSE 0 END) AS stockup_tickets
  FROM df_ticket_mission_stage2
), unclassified_financial AS (
  SELECT
    SUM(ticket_net_amount) AS unclassified_net_sales,
    SUM(ticket_extended_cost) AS unclassified_extended_cost,
    SUM(ticket_estimated_margin) AS unclassified_estimated_margin,
    AVG(ticket_transaction_count) AS unclassified_avg_transaction_count
  FROM df_ticket_mission_stage2
  WHERE Mission = 'UNCLASSIFIED_NO_CONSUMER_PRODUCT'
)
SELECT 'ticket_rows_equal_distinct_tickets' AS check_name,
       CASE WHEN ticket_rows = distinct_tickets THEN 'PASS' ELSE 'FAIL' END AS status,
       CONCAT(CAST(ticket_rows AS STRING), ' rows vs ', CAST(distinct_tickets AS STRING), ' distinct tickets') AS detail
FROM mission_counts
UNION ALL
SELECT 'all_four_missions_present',
       CASE WHEN small_tickets > 0 AND medium_tickets > 0 AND large_tickets > 0 AND stockup_tickets > 0 THEN 'PASS' ELSE 'FAIL' END,
       CONCAT('small=', CAST(small_tickets AS STRING), ', medium=', CAST(medium_tickets AS STRING), ', large=', CAST(large_tickets AS STRING), ', stockup=', CAST(stockup_tickets AS STRING))
FROM mission_counts
UNION ALL
SELECT 'unclassified_bucket_present',
       CASE WHEN unclassified_tickets > 0 THEN 'PASS' ELSE 'WARN' END,
       CONCAT(CAST(unclassified_tickets AS STRING), ' tickets')
FROM mission_counts
UNION ALL
SELECT 'unclassified_financial_quantified',
       'PASS',
       CONCAT(
         'net_sales=', CAST(ROUND(unclassified_net_sales, 2) AS STRING),
         ', extended_cost=', CAST(ROUND(unclassified_extended_cost, 2) AS STRING),
         ', margin=', CAST(ROUND(unclassified_estimated_margin, 2) AS STRING),
         ', avg_transaction_count=', CAST(ROUND(unclassified_avg_transaction_count, 4) AS STRING)
       )
FROM unclassified_financial
""")

print("Resumen de integridad de df_ticket_mission")
display(stage2_checkpoint_df)

print("Distribución final de Mission")
display(
    spark.sql("""
    SELECT
      Mission,
      COUNT(*) AS tickets,
      ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 6) AS ticket_share_pct,
      SUM(ticket_net_amount) AS net_sales,
      SUM(ticket_extended_cost) AS extended_cost,
      SUM(ticket_estimated_margin) AS estimated_margin,
      ROUND(AVG(ticket_transaction_count), 6) AS avg_transaction_count
    FROM df_ticket_mission_stage2
    GROUP BY Mission
    ORDER BY CASE Mission
      WHEN 'UNCLASSIFIED_NO_CONSUMER_PRODUCT' THEN 1
      WHEN 'Small / Convenience' THEN 2
      WHEN 'Medium Basket' THEN 3
      WHEN 'Large Basket' THEN 4
      WHEN 'Stock-up / Full Basket' THEN 5
      ELSE 99
    END
    """)
)

# COMMAND ----------

# DBTITLE 1,Sample etapa 2 markdown
# MAGIC %md
# MAGIC ## Sample de `df_ticket_mission`
# MAGIC
# MAGIC Después del checkpoint de la Etapa 2, esta muestra permite inspeccionar visualmente la estructura final a nivel ticket antes de continuar con el enriquecimiento comercial. Se incluye un sample ordenado por fecha, tienda y ticket para revisar consistencia de campos, clasificación de Mission y métricas financieras del ticket.
# MAGIC
# MAGIC En esta versión también se exponen `ticket_extended_cost` y `ticket_transaction_count` para dejar visible la estructura ampliada del output ticket-level.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Sample etapa 2 código
df_ticket_mission_sample_df = spark.sql("""
SELECT
  ticket_key,
  Date,
  Year,
  YearMonth,
  Store,
  distinct_consumer_items,
  Mission,
  ticket_net_amount,
  ticket_extended_cost,
  ticket_estimated_margin,
  ticket_consumer_quantity,
  ticket_transaction_count
FROM df_ticket_mission_stage2
ORDER BY Date, Store, ticket_key
LIMIT 50
""")

print("Sample de df_ticket_mission (50 filas)")
display(df_ticket_mission_sample_df)

# COMMAND ----------

# DBTITLE 1,Sanity check estructura markdown
# MAGIC %md
# MAGIC ## Sanity check rápido de la estructura ampliada
# MAGIC
# MAGIC Esta verificación ligera permite inspeccionar `df_ticket_mission_stage2` completo después de incorporar `ticket_extended_cost` y `ticket_transaction_count`, sin cambiar la lógica de Mission previamente validada.
# MAGIC

# COMMAND ----------

df_ticket_mission_test = spark.sql("""
SELECT *
FROM df_ticket_mission_stage2
LIMIT(10)
""")

print("df_ticket_mission")
display(df_ticket_mission_test)

# COMMAND ----------

# DBTITLE 1,Etapa 3 header markdown
# MAGIC %md
# MAGIC # Etapa 3 — Enriquecimiento con jerarquía comercial
# MAGIC
# MAGIC ## Objetivo de esta etapa
# MAGIC
# MAGIC A partir del checkpoint validado en la Etapa 2, esta sección construye el output analítico final orientado a Power BI. El enriquecimiento une la capa de líneas consumer con la jerarquía comercial (`itemmaster` → `subcategory` → `category`) y agrega los resultados a nivel `YearMonth × Store × Mission × aggregation_level × Category/Subcategory`.
# MAGIC
# MAGIC ## Cadena de join confirmada
# MAGIC
# MAGIC * `df_line_base_stage2.ItemCode` → `itemmaster.ItemCode` (LONG → LONG)
# MAGIC * `itemmaster.SubCategory` → `subcategory.SubcategoryCode` (STRING → STRING, TRIM en ambos lados)
# MAGIC * `subcategory.CategoryCode` → `category.CategoryCode` (STRING → STRING)
# MAGIC
# MAGIC ## Reglas fijas de esta etapa
# MAGIC
# MAGIC * Solo líneas `IsConsumerProduct = True` participan en el enriquecimiento y en todas las métricas
# MAGIC * `itemmaster` se deduplica por `ItemCode` tomando el snapshot más reciente para maximizar cobertura histórica
# MAGIC * `aggregation_level = CATEGORY`: `SubCategoryCode = NULL`, `SubCategoryName = 'ALL'`
# MAGIC * `aggregation_level = SUBCATEGORY`: jerarquía completa resuelta
# MAGIC * `CategoryName` y `SubCategoryName` con `TRIM()` para eliminar espacios trailing de la fuente
# MAGIC
# MAGIC ## Grain del output
# MAGIC
# MAGIC `Year × YearMonth × Store × Mission × aggregation_level × CategoryCode × SubCategoryCode`
# MAGIC

# COMMAND ----------

# DBTITLE 1,Etapa 3 auditoría jerarquía markdown
# MAGIC %md
# MAGIC ## Auditoría de tablas de jerarquía
# MAGIC
# MAGIC Antes de construir el enriquecimiento, se auditan las tres tablas de dimensión para confirmar tamaño, duplicados en ItemCode y cobertura de la cadena de join.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Etapa 3 auditoría jerarquía código
hierarchy_audit_df = spark.sql(f"""
WITH im_counts AS (
  SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT ItemCode) AS distinct_itemcodes,
    SUM(CASE WHEN SubCategory IS NULL THEN 1 ELSE 0 END) AS null_subcategory
  FROM {ITEMMASTER_TABLE}
), sc_counts AS (
  SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT SubcategoryCode) AS distinct_subcategories
  FROM {SUBCATEGORY_TABLE}
), cat_counts AS (
  SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT CategoryCode) AS distinct_categories
  FROM {CATEGORY_TABLE}
), item_dedup_check AS (
  SELECT
    SUM(CASE WHEN cnt > 1 THEN 1 ELSE 0 END) AS duplicated_itemcodes
  FROM (
    SELECT ItemCode, COUNT(*) AS cnt
    FROM {ITEMMASTER_TABLE}
    GROUP BY ItemCode
    HAVING COUNT(*) > 1
  )
)
SELECT
  'itemmaster'       AS tabla,
  im.total_rows,
  im.distinct_itemcodes,
  d.duplicated_itemcodes,
  im.null_subcategory AS nulls_join_key
FROM im_counts im CROSS JOIN item_dedup_check d
UNION ALL
SELECT 'subcategory', sc.total_rows, sc.distinct_subcategories, 0, 0
FROM sc_counts sc
UNION ALL
SELECT 'category', cat.total_rows, cat.distinct_categories, 0, 0
FROM cat_counts cat
""")

print("Auditoría de tablas de jerarquía")
display(hierarchy_audit_df)

# Verificar cobertura: cuántos ItemCodes distintos de transacciones tienen match en itemmaster
coverage_check_df = spark.sql(f"""
WITH trans_items AS (
  SELECT DISTINCT ItemCode FROM df_line_base_stage2 WHERE IsConsumerProduct IS TRUE
), im_deduped AS (
  SELECT ItemCode
  FROM (
    SELECT ItemCode, ROW_NUMBER() OVER (PARTITION BY ItemCode ORDER BY _snapshot_date DESC) AS rn
    FROM {ITEMMASTER_TABLE}
  ) WHERE rn = 1
)
SELECT
  COUNT(*) AS distinct_consumer_itemcodes_in_trans,
  SUM(CASE WHEN im.ItemCode IS NOT NULL THEN 1 ELSE 0 END) AS matched_in_itemmaster,
  SUM(CASE WHEN im.ItemCode IS NULL THEN 1 ELSE 0 END) AS unmatched_in_itemmaster,
  ROUND(100.0 * SUM(CASE WHEN im.ItemCode IS NOT NULL THEN 1 ELSE 0 END) / COUNT(*), 4) AS match_pct
FROM trans_items t
LEFT JOIN im_deduped im ON t.ItemCode = im.ItemCode
""")

print("Cobertura de ItemCode en itemmaster (líneas IsConsumerProduct = True)")
display(coverage_check_df)


# COMMAND ----------

# DBTITLE 1,Etapa 3 base enriquecida markdown
# MAGIC %md
# MAGIC ## Construcción de `df_line_consumer_enriched`
# MAGIC
# MAGIC Esta vista une las líneas consumer con la jerarquía completa y la clasificación de Mission del ticket. Es la base de la que se derivarán los agregados finales. El itemmaster se deduplica por snapshot más reciente para maximizar cobertura sin duplicar líneas.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Etapa 3 base enriquecida código
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW df_line_consumer_enriched AS
WITH im_deduped AS (
  SELECT *
  FROM (
    SELECT
      ItemCode,
      TRIM(SubCategory) AS SubCategoryKey,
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
  sc.SubcategoryCode,
  TRIM(sc.SubCategoryName)   AS SubCategoryName,
  cat.CategoryCode,
  TRIM(cat.CategoryName)     AS CategoryName,
  l.NetAmount,
  l.ExtendedCost,
  l.estimated_margin,
  l.Quantity
FROM df_line_base_stage2 l
INNER JOIN df_ticket_mission_stage2 t
  ON l.ticket_key = t.ticket_key
LEFT JOIN im_deduped im
  ON l.ItemCode = im.ItemCode
LEFT JOIN {SUBCATEGORY_TABLE} sc
  ON im.SubCategoryKey = TRIM(sc.SubcategoryCode)
LEFT JOIN {CATEGORY_TABLE} cat
  ON sc.CategoryCode = TRIM(cat.CategoryCode)
WHERE l.IsConsumerProduct IS TRUE
""")

print("Vista df_line_consumer_enriched creada.")

# Validar cobertura de jerarquía en la vista
enrich_coverage_df = spark.sql("""
SELECT
  COUNT(*) AS total_consumer_lines,
  COUNT(DISTINCT ticket_key) AS distinct_tickets,
  SUM(CASE WHEN CategoryCode IS NULL THEN 1 ELSE 0 END) AS lines_no_category,
  SUM(CASE WHEN SubcategoryCode IS NULL THEN 1 ELSE 0 END) AS lines_no_subcategory,
  ROUND(100.0 * SUM(CASE WHEN CategoryCode IS NULL THEN 1 ELSE 0 END) / COUNT(*), 4) AS pct_no_category,
  SUM(NetAmount) AS net_sales,
  SUM(ExtendedCost) AS extended_cost,
  SUM(estimated_margin) AS estimated_margin,
  SUM(Quantity) AS consumer_quantity
FROM df_line_consumer_enriched
""")

print("Cobertura de jerarquía en df_line_consumer_enriched")
display(enrich_coverage_df)

# Distribución de líneas sin jerarquía por misión
missing_hierarchy_df = spark.sql("""
SELECT
  Mission,
  COUNT(*) AS lines_no_category,
  ROUND(SUM(NetAmount), 2) AS net_sales_no_category
FROM df_line_consumer_enriched
WHERE CategoryCode IS NULL
GROUP BY Mission
ORDER BY lines_no_category DESC
""")

print("Líneas sin Category por Mission")
display(missing_hierarchy_df)


# COMMAND ----------

# DBTITLE 1,Etapa 3 df_category_mission_summary markdown
# MAGIC %md
# MAGIC ## Construcción de `df_category_mission_summary`
# MAGIC
# MAGIC Agregado final con dos filas por cada combinación de `Mission × Store × YearMonth × Category`: una fila `CATEGORY` (total de la categoría) y N filas `SUBCATEGORY` (una por subcategoría dentro de esa categoría). Las líneas sin jerarquía quedan excluidas de este agregado y se documentan en el checkpoint.
# MAGIC
# MAGIC Reglas aplicadas:
# MAGIC * Solo líneas `IsConsumerProduct = True` (ya filtradas en `df_line_consumer_enriched`)
# MAGIC * `aggregation_level = CATEGORY`: `SubCategoryCode = NULL`, `SubCategoryName = 'ALL'`
# MAGIC * `aggregation_level = SUBCATEGORY`: jerarquía completa
# MAGIC * Líneas con `CategoryCode IS NULL` excluidas explícitamente
# MAGIC

# COMMAND ----------

# DBTITLE 1,Etapa 3 df_category_mission_summary código
df_category_mission_summary = spark.sql("""
WITH base AS (
  SELECT *
  FROM df_line_consumer_enriched
  WHERE CategoryCode IS NOT NULL
),
category_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'CATEGORY'      AS aggregation_level,
    CategoryCode,
    CategoryName,
    NULL            AS SubCategoryCode,
    'ALL'           AS SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*)                   AS transaction_lines,
    SUM(NetAmount)             AS net_sales,
    SUM(ExtendedCost)          AS extended_cost,
    SUM(estimated_margin)      AS estimated_margin,
    SUM(Quantity)              AS consumer_quantity
  FROM base
  GROUP BY Year, YearMonth, Store, Mission, CategoryCode, CategoryName
),
subcategory_level AS (
  SELECT
    Year,
    YearMonth,
    Store,
    Mission,
    'SUBCATEGORY'   AS aggregation_level,
    CategoryCode,
    CategoryName,
    SubcategoryCode AS SubCategoryCode,
    SubCategoryName,
    COUNT(DISTINCT ticket_key) AS tickets_containing,
    COUNT(*)                   AS transaction_lines,
    SUM(NetAmount)             AS net_sales,
    SUM(ExtendedCost)          AS extended_cost,
    SUM(estimated_margin)      AS estimated_margin,
    SUM(Quantity)              AS consumer_quantity
  FROM base
  WHERE SubcategoryCode IS NOT NULL
  GROUP BY Year, YearMonth, Store, Mission, CategoryCode, CategoryName, SubcategoryCode, SubCategoryName
)
SELECT * FROM category_level
UNION ALL
SELECT * FROM subcategory_level
ORDER BY YearMonth, Store, Mission, aggregation_level, CategoryName, SubCategoryName
""")

df_category_mission_summary.createOrReplaceTempView("df_category_mission_summary_stage3")

print("Schema de df_category_mission_summary")
df_category_mission_summary.printSchema()

print("Conteo de filas por aggregation_level")
display(
    spark.sql("""
    SELECT
      aggregation_level,
      COUNT(*) AS rows,
      COUNT(DISTINCT CategoryCode) AS distinct_categories,
      COUNT(DISTINCT SubCategoryCode) AS distinct_subcategories
    FROM df_category_mission_summary_stage3
    GROUP BY aggregation_level
    ORDER BY aggregation_level
    """)
)


# COMMAND ----------

# DBTITLE 1,Etapa 3 validación paridad markdown
# MAGIC %md
# MAGIC ## Validación de paridad financiera
# MAGIC
# MAGIC Verificación de que las métricas del agregado de Etapa 3 son coherentes con la capa ticket de Etapa 2. La comparación se hace solo sobre las líneas con jerarquía resuelta (`CategoryCode IS NOT NULL`) para que la diferencia refleje únicamente las líneas excluidas por falta de match, no errores de lógica.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Etapa 3 validación paridad código
# Paridad: consumer lines con jerarquía vs agregado CATEGORY (no debe haber diferencia)
parity_df = spark.sql("""
WITH source_category AS (
  SELECT
    SUM(net_sales)        AS net_sales,
    SUM(extended_cost)    AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(consumer_quantity) AS consumer_quantity,
    SUM(tickets_containing) AS ticket_sum_raw
  FROM df_category_mission_summary_stage3
  WHERE aggregation_level = 'CATEGORY'
), source_lines AS (
  SELECT
    SUM(NetAmount)        AS net_sales,
    SUM(ExtendedCost)     AS extended_cost,
    SUM(estimated_margin) AS estimated_margin,
    SUM(Quantity)         AS consumer_quantity
  FROM df_line_consumer_enriched
  WHERE CategoryCode IS NOT NULL
)
SELECT
  'CATEGORY_aggregado'   AS source,
  c.net_sales, c.extended_cost, c.estimated_margin, c.consumer_quantity
FROM source_category c
UNION ALL
SELECT
  'consumer_lines_con_jerarquia',
  l.net_sales, l.extended_cost, l.estimated_margin, l.consumer_quantity
FROM source_lines l
""")

print("Paridad financiera: CATEGORY vs líneas con jerarquía")
display(parity_df)

# Distribución de Year x Mission en el output final
mission_year_stage3_df = spark.sql("""
SELECT
  Year,
  Mission,
  SUM(CASE WHEN aggregation_level = 'CATEGORY' THEN tickets_containing ELSE 0 END) AS total_tickets_cat,
  SUM(CASE WHEN aggregation_level = 'CATEGORY' THEN net_sales ELSE 0 END) AS net_sales_cat,
  SUM(CASE WHEN aggregation_level = 'CATEGORY' THEN extended_cost ELSE 0 END) AS extended_cost_cat,
  SUM(CASE WHEN aggregation_level = 'CATEGORY' THEN estimated_margin ELSE 0 END) AS margin_cat
FROM df_category_mission_summary_stage3
GROUP BY Year, Mission
ORDER BY
  Year,
  CASE Mission
    WHEN 'Small / Convenience' THEN 1
    WHEN 'Medium Basket' THEN 2
    WHEN 'Large Basket' THEN 3
    WHEN 'Stock-up / Full Basket' THEN 4
    ELSE 99
  END
""")

print("Distribución Year x Mission en output Etapa 3")
display(mission_year_stage3_df)

# Sample del output final
print("Sample de df_category_mission_summary (20 filas, Stock-up / Full Basket, CATEGORY)")
display(
    spark.sql("""
    SELECT *
    FROM df_category_mission_summary_stage3
    WHERE Mission = 'Stock-up / Full Basket'
      AND aggregation_level = 'CATEGORY'
    ORDER BY YearMonth, Store, net_sales DESC
    LIMIT 20
    """)
)


# COMMAND ----------

# DBTITLE 1,Checkpoint Etapa 3 markdown
# MAGIC %md
# MAGIC ## Checkpoint — Etapa 3
# MAGIC
# MAGIC ### Cadena de join aplicada
# MAGIC * `df_line_base_stage2 (IsConsumerProduct = True)` → `itemmaster` (deduplicado por `_snapshot_date DESC`) → `subcategory` → `category`
# MAGIC * `Mission` heredada de `df_ticket_mission_stage2`
# MAGIC
# MAGIC ### Output producido
# MAGIC * `df_category_mission_summary_stage3`: grain `Year × YearMonth × Store × Mission × aggregation_level × CategoryCode × SubCategoryCode`
# MAGIC * Dos filas por combinación: `CATEGORY` (SubCategoryCode = NULL, SubCategoryName = 'ALL') y `SUBCATEGORY` (jerarquía completa)
# MAGIC * Métricas: `tickets_containing`, `transaction_lines`, `net_sales`, `extended_cost`, `estimated_margin`, `consumer_quantity`
# MAGIC * Líneas `IsConsumerProduct = True` sin `CategoryCode` resuelto: excluidas del agregado, cuantificadas en la validación de cobertura
# MAGIC
# MAGIC ### Uso esperado en Power BI
# MAGIC * Filtrar por `aggregation_level` para alternar entre vistas Category y Subcategory
# MAGIC * `tickets_containing` / total tickets de `Mission × Store × YearMonth` = penetración
# MAGIC * `net_sales`, `extended_cost`, `estimated_margin` directamente sumables
# MAGIC * Joins posibles con `df_mission_summary` (Etapa 2) por `Year × YearMonth × Store × Mission` para KPIs de ticket como contexto
# MAGIC

# COMMAND ----------

# DBTITLE 1,Checkpoint Etapa 3 código
stage3_checkpoint_df = spark.sql("""
WITH summary_counts AS (
  SELECT
    COUNT(*) AS total_rows,
    SUM(CASE WHEN aggregation_level = 'CATEGORY' THEN 1 ELSE 0 END) AS category_rows,
    SUM(CASE WHEN aggregation_level = 'SUBCATEGORY' THEN 1 ELSE 0 END) AS subcategory_rows,
    COUNT(DISTINCT CategoryCode) AS distinct_categories,
    COUNT(DISTINCT CASE WHEN aggregation_level = 'SUBCATEGORY' THEN SubCategoryCode END) AS distinct_subcategories,
    COUNT(DISTINCT Mission) AS distinct_missions,
    COUNT(DISTINCT Store) AS distinct_stores,
    COUNT(DISTINCT YearMonth) AS distinct_yearmonths,
    SUM(CASE WHEN aggregation_level = 'CATEGORY' AND SubCategoryCode IS NOT NULL THEN 1 ELSE 0 END) AS category_with_non_null_subcode,
    SUM(CASE WHEN aggregation_level = 'SUBCATEGORY' AND SubCategoryCode IS NULL THEN 1 ELSE 0 END) AS subcategory_with_null_subcode
  FROM df_category_mission_summary_stage3
),
exclusion_stats AS (
  SELECT
    COUNT(*) AS excluded_lines,
    SUM(NetAmount) AS excluded_net_sales
  FROM df_line_consumer_enriched
  WHERE CategoryCode IS NULL
)
SELECT 'total_rows_in_output' AS check_name,
       'INFO' AS status,
       CAST(total_rows AS STRING) AS detail
FROM summary_counts
UNION ALL
SELECT 'category_rows', 'INFO', CAST(category_rows AS STRING) FROM summary_counts
UNION ALL
SELECT 'subcategory_rows', 'INFO', CAST(subcategory_rows AS STRING) FROM summary_counts
UNION ALL
SELECT 'distinct_categories', 'INFO', CAST(distinct_categories AS STRING) FROM summary_counts
UNION ALL
SELECT 'distinct_subcategories', 'INFO', CAST(distinct_subcategories AS STRING) FROM summary_counts
UNION ALL
SELECT 'distinct_missions_present', 'INFO', CAST(distinct_missions AS STRING) FROM summary_counts
UNION ALL
SELECT 'distinct_stores', 'INFO', CAST(distinct_stores AS STRING) FROM summary_counts
UNION ALL
SELECT 'distinct_yearmonths', 'INFO', CAST(distinct_yearmonths AS STRING) FROM summary_counts
UNION ALL
SELECT 'category_subcode_null_rule',
       CASE WHEN category_with_non_null_subcode = 0 THEN 'PASS' ELSE 'FAIL' END,
       CONCAT(CAST(category_with_non_null_subcode AS STRING), ' filas CATEGORY con SubCategoryCode no nulo')
FROM summary_counts
UNION ALL
SELECT 'subcategory_subcode_not_null_rule',
       CASE WHEN subcategory_with_null_subcode = 0 THEN 'PASS' ELSE 'FAIL' END,
       CONCAT(CAST(subcategory_with_null_subcode AS STRING), ' filas SUBCATEGORY con SubCategoryCode nulo')
FROM summary_counts
UNION ALL
SELECT 'excluded_lines_no_hierarchy',
       'INFO',
       CONCAT(CAST(excluded_lines AS STRING), ' líneas excluidas, net_sales=', CAST(ROUND(excluded_net_sales, 2) AS STRING))
FROM exclusion_stats
""")

print("Resumen de integridad de df_category_mission_summary")
display(stage3_checkpoint_df)


# COMMAND ----------

# DBTITLE 1,Power BI mission summary markdown
# MAGIC %md
# MAGIC ## Output Power BI — Tabla 1: Mission Summary
# MAGIC
# MAGIC Grain: `Year × YearMonth × Store × Mission`
# MAGIC
# MAGIC Contiene los KPIs de ticket por misión: volumen, ventas, costo, margen, cantidad y promedios operativos. El bucket `UNCLASSIFIED_NO_CONSUMER_PRODUCT` se excluye aquí ya que no forma parte del modelo comercial de Mission; está documentado en el checkpoint de Etapa 2 para reconciliación.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Power BI mission summary código
df_mission_summary_powerbi = spark.sql("""
SELECT
  Year,
  YearMonth,
  Store,
  Mission,
  COUNT(*) AS tickets,
  SUM(ticket_net_amount)             AS net_sales,
  SUM(ticket_extended_cost)          AS extended_cost,
  SUM(ticket_estimated_margin)       AS estimated_margin,
  SUM(ticket_consumer_quantity)      AS consumer_quantity,
  SUM(ticket_transaction_count)      AS total_transaction_count,
  ROUND(AVG(ticket_net_amount), 6)   AS avg_ticket,
  ROUND(AVG(ticket_transaction_count), 6) AS avg_transaction_count,
  ROUND(AVG(distinct_consumer_items), 6)  AS avg_distinct_consumer_items
FROM df_ticket_mission_stage2
WHERE Mission IN (
  'Small / Convenience',
  'Medium Basket',
  'Large Basket',
  'Stock-up / Full Basket'
)
GROUP BY Year, YearMonth, Store, Mission
ORDER BY YearMonth, Store,
  CASE Mission
    WHEN 'Small / Convenience' THEN 1
    WHEN 'Medium Basket'       THEN 2
    WHEN 'Large Basket'        THEN 3
    WHEN 'Stock-up / Full Basket' THEN 4
    ELSE 99
  END
""")

df_mission_summary_powerbi.createOrReplaceTempView("df_mission_summary_powerbi")

print(f"df_mission_summary_powerbi: {df_mission_summary_powerbi.count():,} filas")
print("Sample (20 filas)")
display(df_mission_summary_powerbi.limit(20))

# COMMAND ----------

# DBTITLE 1,Power BI category summary markdown
# MAGIC %md
# MAGIC ## Output Power BI — Tabla 2: Category Mission Summary
# MAGIC
# MAGIC Grain: `Year × YearMonth × Store × Mission × aggregation_level × CategoryCode × SubCategoryCode`
# MAGIC
# MAGIC Contiene las métricas comerciales por jerarquía. Usar `aggregation_level` para alternar entre `CATEGORY` y `SUBCATEGORY` en Power BI. `tickets_containing` / total tickets de la misión = penetración.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Power BI category summary código
print(f"df_category_mission_summary_stage3: {df_category_mission_summary.count():,} filas")
print("Sample CATEGORY (20 filas, Stock-up 2026-01)")
display(
    spark.sql("""
    SELECT *
    FROM df_category_mission_summary_stage3
    WHERE aggregation_level = 'CATEGORY'
      AND YearMonth = '2026-01'
      AND Mission = 'Stock-up / Full Basket'
    ORDER BY net_sales DESC
    LIMIT 20
    """)
)

print("Sample SUBCATEGORY (20 filas, Stock-up 2026-01, top categoría por net_sales)")
display(
    spark.sql("""
    WITH top_cat AS (
      SELECT CategoryCode
      FROM df_category_mission_summary_stage3
      WHERE aggregation_level = 'CATEGORY'
        AND YearMonth = '2026-01'
        AND Mission = 'Stock-up / Full Basket'
      ORDER BY net_sales DESC
      LIMIT 1
    )
    SELECT s.*
    FROM df_category_mission_summary_stage3 s
    INNER JOIN top_cat t ON s.CategoryCode = t.CategoryCode
    WHERE s.aggregation_level = 'SUBCATEGORY'
      AND s.YearMonth = '2026-01'
      AND s.Mission = 'Stock-up / Full Basket'
    ORDER BY s.net_sales DESC
    """)
)

# COMMAND ----------

# DBTITLE 1,Power BI category summary extendida markdown
# MAGIC %md
# MAGIC ## Output Power BI — Tabla 2 extendida con filas `ALL`
# MAGIC
# MAGIC A partir de `df_category_mission_summary_stage3` se construye una capa extendida para BI que conserva el detalle original `Store × Mission` y agrega tres tipos de subtotales, siempre dentro del mismo `aggregation_level` y la misma `Category/Subcategory`:
# MAGIC
# MAGIC * `Store = 'ALL'`, `Mission` original
# MAGIC * `Store` original, `Mission = 'ALL'`
# MAGIC * `Store = 'ALL'`, `Mission = 'ALL'`
# MAGIC
# MAGIC Estas filas `ALL` son válidas como subtotales por categoría/subcategoría. No deben sumarse encima del detalle ni mezclarse entre `CATEGORY` y `SUBCATEGORY`.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Power BI category summary extendida código
df_category_mission_summary_powerbi_all = spark.sql("""
WITH detail AS (
  SELECT *
  FROM df_category_mission_summary_stage3
),
store_all AS (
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
    SUM(transaction_lines)  AS transaction_lines,
    SUM(net_sales)          AS net_sales,
    SUM(extended_cost)      AS extended_cost,
    SUM(estimated_margin)   AS estimated_margin,
    SUM(consumer_quantity)  AS consumer_quantity
  FROM detail
  GROUP BY Year, YearMonth, Mission, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
),
mission_all AS (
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
    SUM(transaction_lines)  AS transaction_lines,
    SUM(net_sales)          AS net_sales,
    SUM(extended_cost)      AS extended_cost,
    SUM(estimated_margin)   AS estimated_margin,
    SUM(consumer_quantity)  AS consumer_quantity
  FROM detail
  GROUP BY Year, YearMonth, Store, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
),
store_mission_all AS (
  SELECT
    Year,
    YearMonth,
    'ALL' AS Store,
    'ALL' AS Mission,
    aggregation_level,
    CategoryCode,
    CategoryName,
    SubCategoryCode,
    SubCategoryName,
    SUM(tickets_containing) AS tickets_containing,
    SUM(transaction_lines)  AS transaction_lines,
    SUM(net_sales)          AS net_sales,
    SUM(extended_cost)      AS extended_cost,
    SUM(estimated_margin)   AS estimated_margin,
    SUM(consumer_quantity)  AS consumer_quantity
  FROM detail
  GROUP BY Year, YearMonth, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
)
SELECT * FROM detail
UNION ALL
SELECT * FROM store_all
UNION ALL
SELECT * FROM mission_all
UNION ALL
SELECT * FROM store_mission_all
""")

df_category_mission_summary_powerbi_all.createOrReplaceTempView("df_category_mission_summary_powerbi_all")

print("df_category_mission_summary_powerbi_all creada")
display(
    spark.sql("""
    SELECT
      CASE
        WHEN Store = 'ALL' AND Mission = 'ALL' THEN 'STORE_ALL_MISSION_ALL'
        WHEN Store = 'ALL' THEN 'STORE_ALL'
        WHEN Mission = 'ALL' THEN 'MISSION_ALL'
        ELSE 'DETAIL'
      END AS row_scope,
      COUNT(*) AS rows
    FROM df_category_mission_summary_powerbi_all
    GROUP BY 1
    ORDER BY 1
    """)
)

# COMMAND ----------

# DBTITLE 1,Power BI category summary extendida validación markdown
# MAGIC %md
# MAGIC ## Validaciones — filas `ALL` en Category Mission Summary
# MAGIC
# MAGIC Estas comprobaciones aseguran que los tres nuevos bloques de subtotales (`Store = 'ALL'`, `Mission = 'ALL'`, ambos `ALL`) reproducen exactamente el reagrupamiento de `df_category_mission_summary_stage3` para todas las métricas del modelo, sin mezclar `CATEGORY` y `SUBCATEGORY`.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Power BI category summary extendida validación código
category_powerbi_all_validation_df = spark.sql("""
WITH detail AS (
  SELECT * FROM df_category_mission_summary_stage3
),
actual_store_all AS (
  SELECT *
  FROM df_category_mission_summary_powerbi_all
  WHERE Store = 'ALL' AND Mission <> 'ALL'
),
expected_store_all AS (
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
    SUM(transaction_lines)  AS transaction_lines,
    SUM(net_sales)          AS net_sales,
    SUM(extended_cost)      AS extended_cost,
    SUM(estimated_margin)   AS estimated_margin,
    SUM(consumer_quantity)  AS consumer_quantity
  FROM detail
  GROUP BY Year, YearMonth, Mission, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
),
store_all_check AS (
  SELECT
    'store_all_matches_detail_regroup' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
    CONCAT(CAST(COUNT(*) AS STRING), ' mismatched rows') AS detail
  FROM (
    SELECT
      COALESCE(e.Year, a.Year) AS Year,
      COALESCE(e.YearMonth, a.YearMonth) AS YearMonth,
      COALESCE(e.Mission, a.Mission) AS Mission,
      COALESCE(e.aggregation_level, a.aggregation_level) AS aggregation_level,
      COALESCE(e.CategoryCode, a.CategoryCode) AS CategoryCode,
      COALESCE(e.SubCategoryCode, a.SubCategoryCode) AS SubCategoryCode,
      e.tickets_containing AS exp_tickets_containing,
      a.tickets_containing AS act_tickets_containing,
      e.transaction_lines AS exp_transaction_lines,
      a.transaction_lines AS act_transaction_lines,
      e.consumer_quantity AS exp_consumer_quantity,
      a.consumer_quantity AS act_consumer_quantity,
      e.net_sales AS exp_net_sales,
      a.net_sales AS act_net_sales,
      e.extended_cost AS exp_extended_cost,
      a.extended_cost AS act_extended_cost,
      e.estimated_margin AS exp_estimated_margin,
      a.estimated_margin AS act_estimated_margin
    FROM expected_store_all e
    FULL OUTER JOIN actual_store_all a
      ON e.Year = a.Year
     AND e.YearMonth = a.YearMonth
     AND e.Store = a.Store
     AND e.Mission = a.Mission
     AND e.aggregation_level = a.aggregation_level
     AND e.CategoryCode = a.CategoryCode
     AND COALESCE(e.SubCategoryCode, '__NULL__') = COALESCE(a.SubCategoryCode, '__NULL__')
    WHERE COALESCE(e.tickets_containing, -1) <> COALESCE(a.tickets_containing, -1)
       OR COALESCE(e.transaction_lines, -1) <> COALESCE(a.transaction_lines, -1)
       OR COALESCE(e.consumer_quantity, -1) <> COALESCE(a.consumer_quantity, -1)
       OR ABS(COALESCE(e.net_sales, 0.0) - COALESCE(a.net_sales, 0.0)) > 0.01
       OR ABS(COALESCE(e.extended_cost, 0.0) - COALESCE(a.extended_cost, 0.0)) > 0.01
       OR ABS(COALESCE(e.estimated_margin, 0.0) - COALESCE(a.estimated_margin, 0.0)) > 0.01
  )
),
actual_mission_all AS (
  SELECT *
  FROM df_category_mission_summary_powerbi_all
  WHERE Store <> 'ALL' AND Mission = 'ALL'
),
expected_mission_all AS (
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
    SUM(transaction_lines)  AS transaction_lines,
    SUM(net_sales)          AS net_sales,
    SUM(extended_cost)      AS extended_cost,
    SUM(estimated_margin)   AS estimated_margin,
    SUM(consumer_quantity)  AS consumer_quantity
  FROM detail
  GROUP BY Year, YearMonth, Store, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
),
mission_all_check AS (
  SELECT
    'mission_all_matches_detail_regroup' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
    CONCAT(CAST(COUNT(*) AS STRING), ' mismatched rows') AS detail
  FROM (
    SELECT
      COALESCE(e.Year, a.Year) AS Year,
      COALESCE(e.YearMonth, a.YearMonth) AS YearMonth,
      COALESCE(e.Store, a.Store) AS Store,
      COALESCE(e.aggregation_level, a.aggregation_level) AS aggregation_level,
      COALESCE(e.CategoryCode, a.CategoryCode) AS CategoryCode,
      COALESCE(e.SubCategoryCode, a.SubCategoryCode) AS SubCategoryCode
    FROM expected_mission_all e
    FULL OUTER JOIN actual_mission_all a
      ON e.Year = a.Year
     AND e.YearMonth = a.YearMonth
     AND e.Store = a.Store
     AND e.Mission = a.Mission
     AND e.aggregation_level = a.aggregation_level
     AND e.CategoryCode = a.CategoryCode
     AND COALESCE(e.SubCategoryCode, '__NULL__') = COALESCE(a.SubCategoryCode, '__NULL__')
    WHERE COALESCE(e.tickets_containing, -1) <> COALESCE(a.tickets_containing, -1)
       OR COALESCE(e.transaction_lines, -1) <> COALESCE(a.transaction_lines, -1)
       OR COALESCE(e.consumer_quantity, -1) <> COALESCE(a.consumer_quantity, -1)
       OR ABS(COALESCE(e.net_sales, 0.0) - COALESCE(a.net_sales, 0.0)) > 0.01
       OR ABS(COALESCE(e.extended_cost, 0.0) - COALESCE(a.extended_cost, 0.0)) > 0.01
       OR ABS(COALESCE(e.estimated_margin, 0.0) - COALESCE(a.estimated_margin, 0.0)) > 0.01
  )
),
actual_both_all AS (
  SELECT *
  FROM df_category_mission_summary_powerbi_all
  WHERE Store = 'ALL' AND Mission = 'ALL'
),
expected_both_all AS (
  SELECT
    Year,
    YearMonth,
    'ALL' AS Store,
    'ALL' AS Mission,
    aggregation_level,
    CategoryCode,
    CategoryName,
    SubCategoryCode,
    SubCategoryName,
    SUM(tickets_containing) AS tickets_containing,
    SUM(transaction_lines)  AS transaction_lines,
    SUM(net_sales)          AS net_sales,
    SUM(extended_cost)      AS extended_cost,
    SUM(estimated_margin)   AS estimated_margin,
    SUM(consumer_quantity)  AS consumer_quantity
  FROM detail
  GROUP BY Year, YearMonth, aggregation_level, CategoryCode, CategoryName, SubCategoryCode, SubCategoryName
),
both_all_check AS (
  SELECT
    'store_mission_all_matches_detail_regroup' AS check_name,
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
    CONCAT(CAST(COUNT(*) AS STRING), ' mismatched rows') AS detail
  FROM (
    SELECT
      COALESCE(e.Year, a.Year) AS Year,
      COALESCE(e.YearMonth, a.YearMonth) AS YearMonth,
      COALESCE(e.aggregation_level, a.aggregation_level) AS aggregation_level,
      COALESCE(e.CategoryCode, a.CategoryCode) AS CategoryCode,
      COALESCE(e.SubCategoryCode, a.SubCategoryCode) AS SubCategoryCode
    FROM expected_both_all e
    FULL OUTER JOIN actual_both_all a
      ON e.Year = a.Year
     AND e.YearMonth = a.YearMonth
     AND e.Store = a.Store
     AND e.Mission = a.Mission
     AND e.aggregation_level = a.aggregation_level
     AND e.CategoryCode = a.CategoryCode
     AND COALESCE(e.SubCategoryCode, '__NULL__') = COALESCE(a.SubCategoryCode, '__NULL__')
    WHERE COALESCE(e.tickets_containing, -1) <> COALESCE(a.tickets_containing, -1)
       OR COALESCE(e.transaction_lines, -1) <> COALESCE(a.transaction_lines, -1)
       OR COALESCE(e.consumer_quantity, -1) <> COALESCE(a.consumer_quantity, -1)
       OR ABS(COALESCE(e.net_sales, 0.0) - COALESCE(a.net_sales, 0.0)) > 0.01
       OR ABS(COALESCE(e.extended_cost, 0.0) - COALESCE(a.extended_cost, 0.0)) > 0.01
       OR ABS(COALESCE(e.estimated_margin, 0.0) - COALESCE(a.estimated_margin, 0.0)) > 0.01
  )
),
shape_check AS (
  SELECT
    'all_row_scopes_present' AS check_name,
    CASE WHEN COUNT(DISTINCT row_scope) = 4 THEN 'PASS' ELSE 'FAIL' END AS status,
    CONCAT(CAST(COUNT(DISTINCT row_scope) AS STRING), ' row scopes encontrados') AS detail
  FROM (
    SELECT CASE
      WHEN Store = 'ALL' AND Mission = 'ALL' THEN 'STORE_ALL_MISSION_ALL'
      WHEN Store = 'ALL' THEN 'STORE_ALL'
      WHEN Mission = 'ALL' THEN 'MISSION_ALL'
      ELSE 'DETAIL'
    END AS row_scope
    FROM df_category_mission_summary_powerbi_all
  )
),
null_rule_check AS (
  SELECT
    'category_subcode_null_rule_preserved' AS check_name,
    CASE WHEN SUM(CASE WHEN aggregation_level = 'CATEGORY' AND SubCategoryCode IS NOT NULL THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END AS status,
    CONCAT(CAST(SUM(CASE WHEN aggregation_level = 'CATEGORY' AND SubCategoryCode IS NOT NULL THEN 1 ELSE 0 END) AS STRING), ' filas CATEGORY con SubCategoryCode no nulo') AS detail
  FROM df_category_mission_summary_powerbi_all
)
SELECT * FROM store_all_check
UNION ALL SELECT * FROM mission_all_check
UNION ALL SELECT * FROM both_all_check
UNION ALL SELECT * FROM shape_check
UNION ALL SELECT * FROM null_rule_check
""")

print("Validación de la vista extendida con filas ALL")
display(category_powerbi_all_validation_df)

print("Conteo de filas por scope y aggregation_level")
display(
    spark.sql("""
    SELECT
      CASE
        WHEN Store = 'ALL' AND Mission = 'ALL' THEN 'STORE_ALL_MISSION_ALL'
        WHEN Store = 'ALL' THEN 'STORE_ALL'
        WHEN Mission = 'ALL' THEN 'MISSION_ALL'
        ELSE 'DETAIL'
      END AS row_scope,
      aggregation_level,
      COUNT(*) AS rows
    FROM df_category_mission_summary_powerbi_all
    GROUP BY 1, 2
    ORDER BY 1, 2
    """)
)


# COMMAND ----------

# DBTITLE 1,Power BI category summary extendida samples markdown
# MAGIC %md
# MAGIC ## Samples — vista extendida con `ALL`
# MAGIC
# MAGIC Se imprimen muestras separadas para los tres nuevos scopes:
# MAGIC
# MAGIC * `Store = 'ALL'`, `Mission` específica
# MAGIC * `Store` específica, `Mission = 'ALL'`
# MAGIC * `Store = 'ALL'`, `Mission = 'ALL'`
# MAGIC
# MAGIC Las muestras se muestran a nivel `CATEGORY` para inspección rápida del subtotal comercial.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Power BI category summary extendida samples código
print("Sample CATEGORY — Store = 'ALL', Mission = 'Stock-up / Full Basket', YearMonth = '2026-01'")
display(
    spark.sql("""
    SELECT *
    FROM df_category_mission_summary_powerbi_all
    WHERE aggregation_level = 'CATEGORY'
      AND Store = 'ALL'
      AND Mission = 'Stock-up / Full Basket'
      AND YearMonth = '2026-01'
    ORDER BY net_sales DESC
    LIMIT 20
    """)
)

print("Sample CATEGORY — Store = '1608', Mission = 'ALL', YearMonth = '2026-01'")
display(
    spark.sql("""
    SELECT *
    FROM df_category_mission_summary_powerbi_all
    WHERE aggregation_level = 'CATEGORY'
      AND Store = '1608'
      AND Mission = 'ALL'
      AND YearMonth = '2026-01'
    ORDER BY net_sales DESC
    LIMIT 20
    """)
)

print("Sample CATEGORY — Store = 'ALL', Mission = 'ALL', YearMonth = '2026-01'")
display(
    spark.sql("""
    SELECT *
    FROM df_category_mission_summary_powerbi_all
    WHERE aggregation_level = 'CATEGORY'
      AND Store = 'ALL'
      AND Mission = 'ALL'
      AND YearMonth = '2026-01'
    ORDER BY net_sales DESC
    LIMIT 20
    """)
)

# COMMAND ----------

# DBTITLE 1,Publicación tablas Power BI markdown
# MAGIC %md
# MAGIC ## Publicación en Unity Catalog — enero a julio
# MAGIC
# MAGIC Se publican dos tablas persistentes en `insightsops_sandbox.jorge_merlo`, limitadas a los meses de enero a julio de cada año disponible. La publicación parte de las capas Power BI ya validadas dentro del notebook y reemplaza intencionalmente las tablas destino para reflejar el esquema y los datos más recientes.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Publicación tablas Power BI código
mission_table_name = "insightsops_sandbox.jorge_merlo.el_rancho_mission_summary_powerbi_jan_jul_2024_2026"
category_table_name = "insightsops_sandbox.jorge_merlo.el_rancho_category_mission_summary_powerbi_all_jan_jul_2024_2026"

spark.sql(f"""
CREATE OR REPLACE TABLE {mission_table_name} AS
SELECT *
FROM df_mission_summary_powerbi
WHERE month(to_date(concat(YearMonth, '-01'))) BETWEEN 1 AND 7
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {category_table_name} AS
SELECT *
FROM df_category_mission_summary_powerbi_all
WHERE month(to_date(concat(YearMonth, '-01'))) BETWEEN 1 AND 7
""")

publication_summary_df = spark.sql(f"""
SELECT '{mission_table_name}' AS table_name, COUNT(*) AS rows FROM {mission_table_name}
UNION ALL
SELECT '{category_table_name}' AS table_name, COUNT(*) AS rows FROM {category_table_name}
""")

print("Tablas publicadas/reemplazadas en insightsops_sandbox.jorge_merlo")
display(publication_summary_df)

print("Sample mission_summary publicada")
display(
    spark.sql(f"""
    SELECT *
    FROM {mission_table_name}
    ORDER BY YearMonth, Store, Mission
    LIMIT 20
    """)
)

print("Sample category_mission_summary publicada")
display(
    spark.sql(f"""
    SELECT *
    FROM {category_table_name}
    WHERE aggregation_level = 'CATEGORY'
      AND Store = 'ALL'
      AND Mission = 'ALL'
      AND YearMonth = '2026-01'
    ORDER BY net_sales DESC
    LIMIT 20
    """)
)