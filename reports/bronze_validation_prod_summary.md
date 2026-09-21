# Bronze Validation Prod Summary

## Context

This document summarizes the findings from notebook `bronze_validation_prod` for the comparison between the baseline artifact and the current target namespace `insightsops_bronze.sales`.

* Baseline run id: `baseline_b4541a890e20_20260821T213554Z`
* Comparison run id: `prod_6b10e2427945_20260821T231819Z`
* Baseline input mode: `json`
* Baseline source namespace: `insightsops_bronze.sales`
* Target namespace: `insightsops_bronze.sales`
* Comparison date range: `2024-01-01` to `2026-07-31`
* Important scope note: for this report, only findings up to `2026-07-31` should be considered in-scope. Any quarterly metric that extends beyond July 2026 is treated as out of scope for interpretation.
* Output table: `insightsops_sandbox.jorge_merlo.bronze_validation_prod_comparisons`
* Output JSON: `/Volumes/insightsops_sandbox/jorge_merlo/market_basket_output/bronze_validation_prod_prod_6b10e2427945_20260821T231819Z.json`
* Elapsed time: `11m 50s`

## Executive summary

The notebook completed successfully and the target comparison plan was built without structural issues.

* Overall result: `DISCREPANCIES FOUND`
* Total comparison rows: `641`
* Metric differences: `145`
* Metric matches: `487`
* Plan check issues: `0`
* Plan check status: all `9` tables were `ready`

The differences are concentrated in 5 tables:

* `itemmaster`
* `pricetype`
* `salespayment`
* `salestransactions`
* `subcategory`

The following 4 tables matched completely:

* `category`
* `saleschannel`
* `store`
* `tender`

## Per-table summary

| Table | Match rows | Different rows | Baseline total rows | Target total rows | Delta rows | Delta ratio |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| category | 33 | 0 | 0 | 0 | 0 | n/a |
| itemmaster | 66 | 66 | 111,882 | 2,707,694 | 2,595,812 | 23.20x |
| pricetype | 50 | 13 | 27 | 378 | 351 | 13.00x |
| saleschannel | 26 | 0 | 0 | 0 | 0 | n/a |
| salespayment | 83 | 21 | 288,450,701 | 307,603,748 | 19,153,047 | 6.64% |
| salestransactions | 133 | 29 | 1,858,789,153 | 1,927,857,451 | 69,068,298 | 3.72% |
| store | 26 | 0 | 0 | 0 | 0 | n/a |
| subcategory | 37 | 16 | 1,613 | 22,582 | 20,969 | 13.00x |
| tender | 33 | 0 | 0 | 0 | 0 | n/a |

## Table-by-table findings

### category

* Status: full match
* Summary: all 33 compared metrics matched
* Interpretation: no differences detected within the baseline scope

### itemmaster

* Status: highest-impact discrepancy set in the run
* Total rows increased from `111,882` to `2,707,694` (`+2,595,812`, `+23.20x`)
* Distinct rows increased by the same amount, suggesting a broad data expansion rather than duplicate-only growth
* Differences are spread across the full time structure:
  * `31` monthly row-count differences
  * `11` quarterly row-count differences
* Additional changes were observed in sampled column null ratios, null counts, distinct counts, and selected numeric averages/sums
* Largest individual deltas:
  * `OrganicFlag null_count`: `111,882` -> `2,707,694`
  * `table_level distinct_rows`: `111,882` -> `2,707,694`
  * `table_level total_rows`: `111,882` -> `2,707,694`
* Interpretation: this looks like a materially larger current dataset than the one captured in the baseline artifact

### pricetype

* Status: moderate number of discrepancies, but very large relative growth
* Total rows increased from `27` to `378` (`+351`, `+13.00x`)
* Distinct rows increased from `27` to `378`
* Differences exist in:
  * table-level counts
  * monthly and quarterly row counts
  * null-count metrics
  * selected numeric sums
* Largest individual deltas:
  * `CMK_PRICE_LEVEL metric_sum`: `153` -> `2,142`
  * `CMK_PRICE_LEVEL metric_sum` for sampled month `2026-07`: `153` -> `1,989`
  * `row_count_by_quarter` for `2026-Q3`: `27` -> `864`
* Interpretation: the current target contains far more in-scope `pricetype` data than the baseline snapshot

### saleschannel

* Status: full match
* Summary: all 26 compared metrics matched
* Interpretation: no differences detected within the baseline scope

### salespayment

* Status: clear discrepancy set with moderate growth
* Total rows increased from `288,450,701` to `307,603,748` (`+19,153,047`, `+6.64%`)
* Distinct rows increased by `19,153,047`
* Differences were observed in:
  * table-level counts
  * one monthly and one quarterly row-count checkpoint
  * column-level null counts and null ratios
  * numeric averages and sums
* Largest individual deltas:
  * `CashierId metric_sum`: `581,129,525,185` -> `621,219,290,557`
  * `HGGStore metric_sum`: `405,088,943,410` -> `432,280,195,206`
  * `TerminalId metric_sum`: `11,353,216,921` -> `12,090,294,335`
* Interpretation: `salespayment` is directionally consistent with the baseline, but the current target has more in-scope records and correspondingly larger numeric aggregates

### salestransactions

* Status: important discrepancy set with the largest absolute row delta among the fact-like tables
* Total rows increased from `1,858,789,153` to `1,927,857,451` (`+69,068,298`, `+3.72%`)
* Distinct rows increased by the same `69,068,298`
* Differences were observed in:
  * table-level counts
  * `3` monthly row counts
  * `2` quarterly row counts
  * null counts and null ratios on loyalty-related fields
  * numeric averages and sums on key business columns such as `CaseCost`, `PriceType`, and `NetAmount`
* Largest individual deltas:
  * `CaseCost metric_sum`: `52,612,102,967.03` -> `54,703,036,883.15`
  * `PriceType metric_sum`: `36,807,829,011` -> `38,546,672,314`
  * `NetAmount metric_sum`: `7,492,051,738.93` -> `7,774,124,504.34`
* Time-based concentration of differences within the report scope:
  * `2026-07 row_count`: `59,354,701` -> `118,706,163`
  * `2026-05 row_count`: `59,976,197` -> `67,776,197`
  * `2026-06 row_count`: `57,464,203` -> `59,381,039`
  * `2026-Q2 row_count`: `173,203,096` -> `182,919,932`
* Null-count increases were especially notable for:
  * `EnteredLoyaltyCard`
  * `EnteredLoyaltyPhone`
  * `LoyaltyId`
* Additional validation performed on the live target table confirmed that the table-level scoped count for `salestransactions` was correctly limited to `2024-01-01` through `2026-07-31`.
* The live table currently extends to `2026-08-19`. Quarterly metrics such as `2026-Q3` can include August because the notebook computes quarter windows using full quarter boundaries. For this report, those quarter-over-quarter values are treated as out of scope whenever they extend past `2026-07-31`.
* Interpretation: for this analysis, the relevant discrepancy is not caused by an incorrect July cutoff; it comes from the current in-scope target content differing from the baseline, especially around May to July 2026

### store

* Status: full match
* Summary: all 26 compared metrics matched
* Interpretation: no differences detected within the baseline scope

### subcategory

* Status: discrepancy set with strong relative growth
* Total rows increased from `1,613` to `22,582` (`+20,969`, `+13.00x`)
* Distinct rows increased from `1,613` to `22,582`
* Differences were observed in:
  * table-level counts
  * one monthly and one quarterly row-count checkpoint
  * distinct counts and null counts
  * numeric sums overall and in sampled month `2026-07`
* Largest individual deltas:
  * `_source_file_size_bytes metric_sum`: `57,195,367` -> `800,735,138`
  * `_source_file_size_bytes metric_sum` for sampled month `2026-07`: `57,195,367` -> `743,539,771`
  * `TargetGM metric_sum`: `54,985` -> `769,790`
* Interpretation: similar to `pricetype`, the target appears materially larger than the baseline artifact inside the same scope

### tender

* Status: full match
* Summary: all 33 compared metrics matched
* Interpretation: no differences detected within the baseline scope

## Pattern summary across all tables

Several discrepancies follow the same pattern:

* The target contains more in-scope records than the baseline artifact
* When row counts increase, distinct-row counts often increase by the same amount
* Numeric aggregate deltas are generally consistent with the increased row volume
* The largest time-based drifts are concentrated toward the end of the comparison period, especially in 2026

This suggests that the notebook logic is functioning as intended, but the JSON baseline artifact likely represents an earlier or smaller snapshot of the source data than the current contents of `insightsops_bronze.sales`.

## Recommended next steps

* Regenerate the baseline artifact from the current source data if the goal is to validate future stability against today’s dataset
* For `salestransactions`, investigate May to July 2026 changes first, especially `2026-07` and `2026-05`, and review `NetAmount` alongside the row-count drift
* If this report will remain scoped through July 2026, exclude or relabel any quarter metric that extends beyond `2026-07-31`, especially `2026-Q3`
* For dimension-like tables such as `itemmaster`, `pricetype`, and `subcategory`, verify whether the baseline was generated before a historical backfill or broader ingest expansion
* Keep this report together with the persisted comparison table to support follow-up queries and dashboards
