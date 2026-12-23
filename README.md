# UK Housing and Flood Risk Pipeline in Microsoft Fabric

I built this project on Microsoft Fabric (UK South, F2 capacity) after finishing my master's degree so I could practice building a full Lakehouse pipeline from raw public data to a Power BI report. Most datasets I used during university were already cleaned and ready to model, so I wanted to work with real UK government data that had missing values, awkward formatting, and inconsistent naming across different agencies.

The pipeline combines 2024 and 2025 property sale records from HM Land Registry with flood alert and warning area data from the UK Environment Agency. Everything runs inside a single Fabric Lakehouse (`lh_uk_housing`) using PySpark, Delta Lake, a Fabric Pipeline, and a Direct Lake Semantic Model.

## What I Built at a Glance

| Item | Result |
| --- | --- |
| Raw property records loaded (`pp-2024.csv` and `pp-2025.csv`) | 1,937,337 rows |
| Clean transactions kept in the Gold fact table | 1,932,012 rows (£764,309,116,575 total sales value) |
| Rows sent to quarantine for missing postcodes | 5,325 rows (0.2749%) |
| Flood alert and warning areas pulled from the API | 4,225 rows (988 contained multiple counties in one cell) |
| County matching improvement | From 73 out of 113 exact matches up to 0 unmatched flood tokens and 90 out of 91 English counties covered |
| Reconciliation check across all 6 Gold tables | 0 row difference, £0 price difference, 0 duplicate primary keys, 0 orphan keys |
| Full pipeline run time on F2 capacity | 8m 26s from Bronze through Gold |

## Pipeline Flow

```mermaid
flowchart LR
    subgraph Sources["Public UK Data"]
        S1["HM Land Registry CSVs<br/>1.94M rows"]
        S2["Environment Agency API<br/>4,225 flood areas"]
    end

    subgraph Bronze["Bronze Layer (nb_01)"]
        B1["Raw Files in OneLake"]
        B2["bronze_ppd_transactions<br/>bronze_flood_areas"]
    end

    subgraph Silver["Silver Layer (nb_02)"]
        SV["silver_ppd_transactions<br/>silver_flood_areas"]
    end

    subgraph DQ["Quality Gate (nb_03)"]
        DQ1["silver_ppd_verified<br/>silver_flood_verified"]
        DQ2["quarantine_ppd_transactions<br/>quarantine_flood_areas"]
        DQ3["dq_validation_log<br/>and threshold stop check"]
    end

    subgraph Gold["Gold Star Schema (nb_04)"]
        G1["dim_date, dim_property<br/>dim_location, gold_regional_flood_risk"]
        G2["fact_property_transactions<br/>gold_market_risk_summary"]
    end

    subgraph Reporting["Power BI Direct Lake"]
        SM["sm_uk_housing_flood_risk"]
        RPT["rpt_uk_housing_flood_risk"]
    end

    S1 & S2 --> B1 --> B2 --> SV
    SV --> DQ1 & DQ2 & DQ3
    DQ1 --> G1 & G2
    G1 & G2 --> SM --> RPT
```

## How I Handled Data Quality

When I first started planning the notebooks, my instinct was just to filter out bad rows inside the Silver layer and move on. After reading more about how real Lakehouse pipelines work, I realized quietly dropping rows makes it very hard to explain why totals changed later. So I added a dedicated quality check notebook (`nb_03_dq_quarantine`) between Silver and Gold.

I split the checks into two groups. Any row that breaks a core field such as a missing transaction ID, zero or negative price, future date, or missing postcode gets moved into a quarantine table along with the exact rule names it failed. In my dataset, 5,325 property transactions had missing postcodes (mostly commercial or land transfers marked as Other) and went straight to `quarantine_ppd_transactions`. On the other hand, records that look unusual but are still valid for analysis stay in the verified table with a text flag in `_dq_warning_flags`. That includes 341,012 Category B transfers, 8,021 extreme prices under £10,000 or over £10,000,000, and 988 flood records that list multiple counties in one string.

Because F2 is a small Spark capacity, I cached the scored DataFrame with `persist()` inside a `try` and `finally` block and calculated all 14 rule counts in one `agg()` scan instead of running separate counts for each rule. Every run appends its rule counts and pass rates into `dq_validation_log` first, and only after logging does it check whether the quarantine rate crossed the 5% threshold. If a source ever comes back empty or breaks the threshold, the notebook raises a `RuntimeError` so bad data never reaches the Gold tables.

![DQ Validation Audit Log](docs/images/05_dq_validation_audit.jpg)

## Matching County Names Across Two Government Agencies

The most interesting problem I ran into happened when I checked how the two datasets join on `county`. Before building the Gold layer, I ran a quick exploration cell at the end of `nb_03_dq_quarantine` and found that an exact match only lined up 73 out of 113 Land Registry counties. Nearly 30% of all housing transactions were missing flood data, including Greater London, Greater Manchester, West Yorkshire, West Midlands, Merseyside, South Yorkshire, and Tyne and Wear.

Looking at the unmatched lists from both sides showed why. Almost a quarter of the flood areas (988 out of 4,225) crammed multiple counties into one comma separated string, and Bournemouth, Christchurch and Poole even has a comma inside its own official name. On top of that, HM Land Registry stores metropolitan counties in `county` and local boroughs in `district`, while the Environment Agency puts borough and council names like Leeds, Sheffield, Kirklees, Birmingham, and Dorset Council directly in its `county` field. Recent local council restructures also caused mismatches such as Cumberland versus Cumbria. Finally, Land Registry covers both England and Wales, whereas the Environment Agency only covers England because Wales has its own separate agency.

To solve this in `nb_04_gold_modeling`, I protected the comma inside Bournemouth, Christchurch and Poole before splitting and exploding the flood county strings. Then I mapped each flood token through four ordered fallback steps. First I checked for an exact county match, then a cleaned version with suffixes like Council and prefixes like City of removed, then a small alias list for renamed councils, and finally a lookup built directly from the `district` to `county` pairs already inside the verified Land Registry table. That last step automatically rolled every London and metropolitan borough up to its proper parent county without hardcoding hundreds of names.

Since a single flood zone can span two boroughs in the same metropolitan county (for example Leeds and Wakefield both rolling up to West Yorkshire), I aggregated by `countDistinct("id")` so no flood area gets counted twice. I also aggregated `gold_regional_flood_risk` down to one row per canonical county (113 rows total) before connecting it to the 1.93M row fact table. That avoids any many to many fan out. Instead of labeling Welsh counties as Low risk just because the Environment Agency has no records for them, I tagged all 22 Welsh authorities as Not Covered (Wales) and grouped the 90 covered English counties into High, Medium, and Low risk tiers using `ntile(3)`. Only Isles of Scilly (52 transactions) had no Environment Agency alert polygons in England, giving 99.997% transaction coverage across England and 0 unmatched flood tokens.

![Gold Layer Reconciliation Check](docs/images/06_gold_reconciliation_audit.jpg)

## Running Everything Through a Fabric Pipeline

Once all four notebooks passed their validation checks on their own, I connected them in a Fabric Pipeline (`pl_uk_housing_e2e`) using success dependencies in order from Bronze to Gold. I turned on retries (2 retries, 30 seconds apart) only for `nb_01_bronze_ingestion` because it downloads from external URLs, and left retries off for `nb_03_dq_quarantine` because retrying a data quality failure immediately does not fix bad source data.

To test that the stop mechanism actually protects the Gold layer, I promoted `CRITICAL_FAIL_THRESHOLD` to a Parameter cell in `nb_03_dq_quarantine` and linked it to a pipeline parameter (`p_dq_threshold`). With the normal default of `0.05`, all four notebooks finish cleanly in 8 minutes and 26 seconds.

![Pipeline Normal Run](docs/images/01_pipeline_happy_path.png)

When I ran the exact same pipeline again with `p_dq_threshold` set to `0.001` (0.10%), `nb_03_dq_quarantine` caught the 0.2749% PPD quarantine rate, logged the audit rows, raised a `RuntimeError`, and stopped the run before `nb_04_gold_modeling` could start.

![Pipeline Stopped at DQ Gate](docs/images/02_pipeline_circuit_breaker.png)

![Circuit Breaker Error Message](docs/images/03_circuit_breaker_error_detail.png)

## Semantic Model and Power BI Report

For reporting, I created a custom Direct Lake Semantic Model (`sm_uk_housing_flood_risk`) over the five Gold Star Schema tables instead of using the default semantic model. All four dimension tables filter `fact_property_transactions` through single direction one to many relationships. I marked `dim_date` as a date table so year over year DAX time intelligence works properly, added custom sort columns so flood risk tiers display from High to Low rather than alphabetically, hid technical keys from report view, and wrote 9 DAX measures (saved in [dax/measures.dax](dax/measures.dax)).

![Direct Lake Star Schema](docs/images/04_star_schema_direct_lake.png)

The Power BI report (`rpt_uk_housing_flood_risk`) has two pages. The first page gives an overview of monthly transaction volume, median and average prices across flood risk tiers, and top level KPIs with year and property slicers.

![Power BI Overview Page](docs/images/07_pbi_page1_overview.png)

The second page compares each English county by its flood alert area count, median price, and transaction volume, paired with a county ranking table showing year over year price changes.

![Power BI Regional Deep Dive](docs/images/08_pbi_page2_regional_deep_dive.jpg)

## Interesting Patterns I Found in the Data

* Looking at the monthly chart for 2025, there is a sharp jump in March 2025 (around 145K sales and a £315K median price) followed by a steep drop in April 2025 (around 45K sales and £245K median). Checking UK housing news confirmed this lines up with the 1 April 2025 Stamp Duty threshold reduction, where buyers rushed to complete transactions before the end of March.
* Across English counties covered by the Environment Agency, 63.6% of housing transactions take place in High flood risk tier counties. That makes sense once you look at the bubble chart, since major economic centers along rivers and coasts like Greater London, West Yorkshire, Greater Manchester, Hampshire, and Surrey also have high flood zone counts.
* Overall UK median prices moved up 1.8% from 2024 (£280K) to 2025 (£285K), while regional growth varied quite a bit. Northern counties like County Durham (+6.4%), Greater Manchester (+3.4%), and Merseyside (+2.8%) grew faster than Greater London (down 0.4% at a £510K median with 180 flood areas), while North Yorkshire had the most flood alert areas in England at 238.

## Files in This Repository

| Path | Description |
| --- | --- |
| `nb_01_bronze_ingestion.Notebook/` | Downloads raw CSV and JSON files into OneLake and writes Bronze Delta tables |
| `nb_02_silver_transformation.Notebook/` | Deduplicates records, casts types, decodes Land Registry flags, and cleans text fields |
| `nb_03_dq_quarantine.Notebook/` | Runs critical and warning checks, splits verified and quarantine tables, logs audit rows, and enforces the stop threshold |
| `nb_04_gold_modeling.Notebook/` | Standardizes county names across agencies and builds the Gold Star Schema and monthly summary table |
| `pl_uk_housing_e2e.DataPipeline/` | Orchestrates all four notebooks with parameter injection for the quality threshold |
| `sm_uk_housing_flood_risk.SemanticModel/` | Direct Lake Star Schema model and DAX measures |
| `rpt_uk_housing_flood_risk.Report/` | Two page Power BI report |
| `dax/measures.dax` | Plain text copy of all 9 DAX measures used in the semantic model |
| `docs/images/` | Screenshots of pipeline runs, validation checks, Star Schema, and report pages |

## Tools and Data Sources

I built everything in Microsoft Fabric using PySpark, Spark SQL, Delta Lake, Fabric Data Pipelines, Direct Lake, DAX, Power BI, and Git integration.

* [HM Land Registry Price Paid Data](https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads) (Open Government Licence v3.0)
* [UK Environment Agency Flood Monitoring API](https://environment.data.gov.uk/flood-monitoring/doc/reference) (Open Government Licence v3.0)
