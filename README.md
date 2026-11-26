# Sports Bar → Atlikon: FMCG Lakehouse Pipeline on Databricks

An end-to-end data engineering project on **Databricks Free Edition**. A parent FMCG company (**Atlikon**) acquires a sports-nutrition brand (**Sports Bar**). Sports Bar's messy daily order files are ingested, cleaned and conformed to the parent's data model, using a **Medallion architecture (Bronze → Silver → Gold)** on Delta Lake. The result is merged into the parent's monthly fact table, orchestrated as a **daily Lakeflow Job**, and reported in an **AI/BI dashboard**.

> Built by following the Codebasics *"Data Engineering Project using Databricks Free Edition"* tutorial, then **extended**: the original reads from AWS S3, and this version runs fully inside Databricks with Unity Catalog Volumes, an idempotent incremental load and job orchestration. See [What I changed](#what-i-changed-vs-the-tutorial).

---

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Source"]
        CSV["Daily order CSVs<br/>orders_YYYY_MM_DD.csv"]
        DIMSRC["Customers / Products /<br/>Gross price tables"]
    end

    subgraph VOL["Unity Catalog Volume<br/>/Volumes/fmcg/bronze/raw_data"]
        LAND["Landing/"]
        PROC["processed/"]
    end

    subgraph BRONZE["Bronze"]
        B1["bronze.orders<br/>(append, raw + file metadata)"]
        B2["bronze.staging_orders<br/>(only new files)"]
        BD["bronze.customers / products / gross_price"]
    end

    subgraph SILVER["Silver"]
        S1["silver.orders<br/>(cleaned, deduped, MERGE)"]
        SD["silver.customers / products / gross_price"]
    end

    subgraph GOLD["Gold"]
        G1["sb_fact_orders<br/>(child, daily grain)"]
        G2["fact_orders<br/>(parent, monthly grain)"]
        GD["dim_customers / dim_products /<br/>dim_gross_price / dim_date"]
    end

    DASH["AI/BI Dashboard"]

    CSV --> LAND --> B1 & B2
    LAND -. "archived after load" .-> PROC
    B2 --> S1 --> G1 -- "monthly rollup of affected months, MERGE" --> G2
    DIMSRC --> BD --> SD --> GD
    G2 --> DASH
    GD --> DASH
```

### Orchestration: `SportsBar_Daily_Pipeline` (Lakeflow Job, serverless)

```mermaid
flowchart LR
    C[Customers] --> F[Incremental_fact]
    P[Products]  --> F
    PR[Pricing]  --> F
```

The three dimension tasks run **in parallel**. The fact task runs only when all three succeed, because it joins to `silver.products`. The job runs daily on a schedule (Asia/Kolkata). See [`jobs/sportsbar_daily_pipeline.json`](jobs/sportsbar_daily_pipeline.json).

---

## Tech stack

| Area | Used |
|---|---|
| Platform | Databricks Free Edition (serverless compute) |
| Storage | Delta Lake, Unity Catalog (catalog `fmcg`, schemas `bronze` / `silver` / `gold`), UC Volumes |
| Processing | PySpark, Spark SQL, Delta `MERGE`, Change Data Feed |
| Orchestration | Lakeflow Jobs (task dependencies, parameters, schedule) |
| BI | Databricks AI/BI (Lakeview) dashboard |

---

## Repository layout

```
notebooks/
  1_setup/
    setup_catalog.py              # create catalog + bronze/silver/gold schemas
    dim_date_table_creation.py    # monthly date dimension (gold.dim_date)
  2_dimension_data_processing/
    utilities.py                  # shared schema names
    customer_data_processing.py   # customers -> sb_dim_customers -> MERGE into dim_customers
    2_products_data_processing.py # products  -> sb_dim_products  -> MERGE into dim_products
    3_pricing_data_processing.py  # prices    -> sb_dim_gross_price -> yearly price into dim_gross_price
  3_fact_data_processing/
    1_full_load_fact.py           # one-time historical load of orders
    2_incremental_load_fact.py    # daily incremental load (used by the job)
jobs/
  sportsbar_daily_pipeline.json   # job definition (tasks, dependencies, schedule)
dashboards/
  sportsbar_sales_dashboard.lvdash.json  # importable AI/BI dashboard
```

Notebooks are Databricks **source format** (`.py` with `# COMMAND ----------` cell separators). Import them through a Databricks Git folder or Workspace → Import.

---

## Pipeline walkthrough

### 1. Dimensions (customers, products, gross price)
- **Bronze:** raw copy with Change Data Feed enabled.
- **Silver:** data-quality fixes.
  - Customers: de-duplicate, trim and title-case names, standardise city spellings (`Hyd…` → Hyderabad), fill missing cities from a lookup.
  - Products: de-duplicate, title-case categories, fix the `Protien` → `Protein` typo, derive `division` and `variant`, generate a deterministic `product_code` (SHA-256 of the product name), and replace invalid IDs with a fallback.
  - Prices: parse 4 different date formats, fix negative and non-numeric prices, join to products for `product_code`.
- **Gold:** Sports Bar dimension (`sb_dim_*`), then **MERGE into the parent's dimension** (`dim_*`), so both companies share one model (`market`, `platform`, `channel`, `division`…).

### 2. Fact: full load (`1_full_load_fact`)
- Reads every CSV in `Landing/`, adds `read_timestamp`, `file_name` and `file_size` for lineage, and appends to `bronze.orders`.
- **Moves the files to `processed/`**, so later runs only see new files.
- Silver cleaning:
  - drop rows with no quantity
  - replace non-numeric customer IDs with `999999` (unknown customer)
  - strip weekday names and parse **4 date formats** into one `DATE`
  - de-duplicate
  - join to products for `product_code`
- Gold: `sb_fact_orders` at **daily** grain, plus a **monthly** rollup MERGEd into the parent's `fact_orders`.

### 3. Fact: incremental load (`2_incremental_load_fact`, run by the job)
- **Guard:** if `Landing/` has no `.csv` files, the notebook calls `dbutils.notebook.exit(...)` and the run ends **green**, not failed.
- New files go to `bronze.staging_orders` and `silver.staging_orders`. These are overwritten every run, so they hold only the latest arrivals.
- Silver and `sb_fact_orders` are updated with **Delta MERGE** (an upsert keyed on order, date, product and customer), so re-uploading a file never creates duplicates.
- Only the **months touched by the new data** are re-aggregated from `sb_fact_orders`, then MERGEd into the parent `fact_orders`.

### 4. Dashboard
The dataset denormalises `fact_orders` with `dim_date`, `dim_customers`, `dim_products` and `dim_gross_price`, using `revenue_inr = sold_quantity × price_inr`. The dashboard has four visuals:
- **Total revenue:** a counter
- **Monthly revenue:** a line chart, Jan 2024 → Dec 2025, combining parent history and integrated Sports Bar data
- **Top 10 products by revenue:** a bar chart
- **Revenue by channel:** Retailer / Direct / Acquisition

---

## What I changed vs the tutorial

| Tutorial | This project | Why |
|---|---|---|
| Raw files in **AWS S3** (`s3://…`) | **Unity Catalog Volume** `/Volumes/fmcg/bronze/raw_data/{Landing,processed}` | Runs entirely in Databricks with no cloud account or credentials, and is governed by Unity Catalog |
| Incremental notebook **crashes** with `PATH_NOT_FOUND` when no new files have arrived | **Empty-Landing guard** that exits cleanly | A scheduled daily job must not fail on days with no data |
| Notebooks run **by hand** | **Lakeflow Job**: 3 dimension tasks in parallel, then the fact task, with a daily schedule and task-level parameters (`catalog`, `data_source`) | Real orchestration with dependencies |
| Absolute `%run /Workspace/Users/<email>/…` paths | Relative `%run ./utilities` | Portable. Works in any workspace or Git folder |
| — | **Tested incremental behaviour** by holding back part of December and releasing files between runs | Proved each run loads only the new files, and that empty runs stay green |

---

## Results

- **Full load:** 152 daily files (Jul–Nov 2025) → Bronze → Silver → Gold.
- **Incremental:** Dec 1 (350 rows), then Dec 2–15 in one run, then further days released through the job. `MAX(date)` advanced as expected on each run.
- **Job:** scheduled run with no new files completed green, with the fact task exiting cleanly.
- **Dashboard:** total revenue ≈ ₹10.5K Cr across parent and child. Retailer is the dominant channel.

---

## How to run

1. **Setup:** run `notebooks/1_setup/setup_catalog.py`, then `dim_date_table_creation.py`.
2. **Source tables:** load the customers, products and gross price CSVs as tables in `fmcg.default` (`cus`, `products`, `gross_price`).
3. **Volume:** create the volume and its folders:
   ```sql
   CREATE VOLUME IF NOT EXISTS fmcg.bronze.raw_data;
   ```
   ```python
   dbutils.fs.mkdirs("/Volumes/fmcg/bronze/raw_data/Landing/")
   dbutils.fs.mkdirs("/Volumes/fmcg/bronze/raw_data/processed/")
   ```
4. **Dimensions:** run the three notebooks in `2_dimension_data_processing/`.
5. **Historical fact:** upload the historical order CSVs to `Landing/`, then run `1_full_load_fact`.
6. **Job:** create the job from `jobs/sportsbar_daily_pipeline.json` (UI or Jobs API), adjusting notebook paths to your workspace.
7. **Daily use:** drop new `orders_YYYY_MM_DD.csv` files into `Landing/`. The next job run picks them up.
8. **Dashboard:** Dashboards → Import → `dashboards/sportsbar_sales_dashboard.lvdash.json`.

---

## Known limitations and next steps

- **Archive after commit:** files are moved to `processed/` *before* Silver and Gold are written. If a later step fails, a retry finds `Landing/` empty and the batch is skipped. Next step: move the archive cell to the end of the notebook, or switch to **Auto Loader** with checkpoints.
- **`dim_date`** has a hard-coded end date (`2025-12-01`). It should be generated up to the latest order date.
- **Price dimension merge** is keyed on `product_code` only. Keying on `(product_code, year)` would keep a price per year.
- Possible upgrades:
  - Lakeflow Declarative Pipelines with data-quality expectations
  - Declarative Automation Bundles (DABs) for CI/CD
  - a file-arrival trigger in place of the time-based schedule

---

## Credits

Project idea and base dataset: [Codebasics: Data Engineering Project using Databricks Free Edition](https://codebasics.io/resources/data-engineering-project-using-databricks-free-edition). The extensions listed above are my own.
